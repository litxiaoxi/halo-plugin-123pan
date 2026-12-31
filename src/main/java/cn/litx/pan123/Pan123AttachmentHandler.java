package cn.litx.pan123;

import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import org.pf4j.Extension;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.data.domain.Sort;
import org.springframework.http.MediaType;
import org.springframework.http.MediaTypeFactory;
import org.springframework.util.StringUtils;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import run.halo.app.core.attachment.ThumbnailSize;
import run.halo.app.core.extension.attachment.Attachment;
import run.halo.app.core.extension.attachment.Constant;
import run.halo.app.core.extension.attachment.Policy;
import run.halo.app.core.extension.attachment.endpoint.AttachmentHandler;
import run.halo.app.extension.ConfigMap;
import run.halo.app.extension.ListOptions;
import run.halo.app.extension.Metadata;
import run.halo.app.extension.ReactiveExtensionClient;

/**
 * 123 云盘存储策略附件处理器。
 */
@Extension
public class Pan123AttachmentHandler implements AttachmentHandler {

    private static final Logger log = LoggerFactory.getLogger(Pan123AttachmentHandler.class);

    public static final String TEMPLATE_NAME = "pan123";
    public static final String ANNO_FILE_ID = "pan123.litx.cn/file-id";
    public static final String ANNO_OBJECT_NAME = "pan123.litx.cn/object-name";
    public static final String ANNO_DIRECT_URL = "pan123.litx.cn/direct-url";
    public static final String ANNO_SKIP_REMOTE_DELETION = "pan123.litx.cn/skip-remote-deletion";
    /**
     * 标记本次上传复用了上传前已存在的 fileID（覆盖模式原地更新），可能存在旧版本上传的
     * 未加索引标签的附件引用同一文件，删除时需要回退全量扫描确认引用。
     */
    public static final String ANNO_PRE_EXISTING_FILE = "pan123.litx.cn/pre-existing-file";
    /**
     * 用于按 fileID 索引查询共享引用附件的标签（值为 fileId），避免删除时全量扫描附件。
     */
    public static final String LABEL_FILE_ID = "pan123.litx.cn/file-id";

    private final Pan123Service service;
    private final Pan123CredentialResolver credentialResolver;
    private final ReactiveExtensionClient extensionClient;

    /**
     * 同一「根目录 + 逻辑路径」的上传互斥锁。
     */
    private final Map<String, Object> uploadingFile = new ConcurrentHashMap<>();

    public Pan123AttachmentHandler(Pan123Service service,
                                   Pan123CredentialResolver credentialResolver,
                                   ReactiveExtensionClient extensionClient) {
        this.service = service;
        this.credentialResolver = credentialResolver;
        this.extensionClient = extensionClient;
    }

    @Override
    public Mono<Attachment> upload(UploadContext uploadContext) {
        return Mono.just(uploadContext)
            .filter(context -> this.shouldHandle(context.policy()))
            .flatMap(context -> {
                var properties = Pan123Properties.fromConfigMap(context.configMap());
                return credentialResolver.resolve(properties.getCredentialSecret())
                    .flatMap(credential -> doUpload(context, properties, credential));
            })
            .onErrorMap(Pan123ExceptionHandler::map);
    }

    private Mono<Attachment> doUpload(UploadContext context, Pan123Properties properties,
                                      Pan123Credential credential) {
        return Mono.usingWhen(
            Mono.fromCallable(() -> new TempUploadFile(properties.maxFileSizeBytes(),
                    properties.getMaxFileSizeMb()))
                .subscribeOn(Schedulers.boundedElastic()),
            tempFile -> Flux.from(context.file().content())
                .publishOn(Schedulers.boundedElastic())
                .doOnDiscard(DataBuffer.class, DataBufferUtils::release)
                .doOnNext(tempFile::append)
                .then(Mono.fromCallable(tempFile::finish)
                    .subscribeOn(Schedulers.boundedElastic()))
                .flatMap(fileInfo -> {
                    if (fileInfo.size() <= 0) {
                        return Mono.error(new IllegalArgumentException("不支持上传空文件"));
                    }
                    return uploadToPan123(context, properties, credential, fileInfo);
                }),
            TempUploadFile::cleanup,
            (tempFile, error) -> tempFile.cleanup(),
            TempUploadFile::cleanup
        );
    }

    private Mono<Attachment> uploadToPan123(UploadContext context, Pan123Properties properties,
                                            Pan123Credential credential, FileAnalyze fileInfo) {
        var originalFilename = FileNameUtils.stripPath(context.file().filename());
        if (!StringUtils.hasText(originalFilename)) {
            originalFilename = "file";
        }
        var originBase = FileNameUtils.baseName(originalFilename);
        var baseFileName = FileNameUtils.generateFileName(originalFilename,
            properties.getRandomFilenameMode(), properties.getRandomStringLength(),
            properties.getCustomTemplate());

        var locationSegments = FileNameUtils.renderLocationSegments(properties.getLocation(),
            originBase);
        var baseLogicalPath = locationSegments.isEmpty()
            ? baseFileName
            : String.join("/", locationSegments) + "/" + baseFileName;
        var containDir = !locationSegments.isEmpty();
        var rootFolderId = properties.resolvedRootFolderId();
        if (rootFolderId <= 0) {
            return Mono.error(new IllegalArgumentException(
                "根目录文件夹 ID 不能为 0：123 云盘根目录不支持启用直链空间，"
                    + "请在存储策略中填写已启用直链空间的文件夹 ID"));
        }
        var duplicate = resolveDuplicateParameter(properties);

        var lockKey = rootFolderId + "/" + baseLogicalPath;
        var lock = uploadingFile.putIfAbsent(lockKey, Boolean.TRUE);
        if (lock != null) {
            return Mono.error(new IllegalArgumentException(
                "文件 " + baseLogicalPath + " 正在上传中，请稍后重试"));
        }

        return Mono.defer(() -> resolveFinalFileName(credential, rootFolderId, locationSegments,
                baseFileName, properties)
                .flatMap(finalFileName -> {
                    var logicalPath = locationSegments.isEmpty()
                        ? finalFileName
                        : String.join("/", locationSegments) + "/" + finalFileName;
                    var apiFilename = FileNameUtils.toApiFilename(logicalPath, containDir);
                    var target = new Pan123UploadPipeline.Target(rootFolderId, apiFilename,
                        containDir, duplicate, properties.spaceTypeValue(), finalFileName);
                    // 非覆盖模式下 finalFileName 由 resolveFinalFileName 确认无同名文件（或追加了
                    // 新后缀），快照已知为空，无需再次全量列举目录；覆盖模式需记录已有同名文件 ID
                    Mono<Optional<Set<Long>>> existingFilesMono =
                        properties.getDuplicateFilenameHandling()
                            == Pan123Properties.DuplicateFilenameHandling.overwrite
                            ? Pan123UploadPipeline.snapshotExistingFiles(service, credential,
                                target)
                            : Mono.just(Optional.of(Set.of()));
                    return existingFilesMono
                        .flatMap(existingFiles -> uploadFile(credential, properties, fileInfo,
                            target, existingFiles)
                            .flatMap(uploaded -> {
                                var fileId = uploaded.fileId();
                                // 上传流水线已统一判定归属（显式标记、命中上传前快照，或覆盖
                                // 模式下快照不可用）：preExisting 表示 fileID 可能属于上传前
                                // 已存在的文件（覆盖原地更新保留原 fileID 或多附件共享），
                                // 直链失败时不得回收该文件
                                var preExisting = uploaded.preExisting();
                                var directLink = preExisting
                                    ? service.getDirectLinkUrl(credential, fileId,
                                        properties.getDirectLinkMode())
                                    : service.getDirectLinkUrlOrTrash(credential, fileId,
                                        properties.getDirectLinkMode());
                                return directLink.map(directUrl ->
                                    buildAttachment(finalFileName, logicalPath, fileInfo.size(),
                                        fileId, directUrl, preExisting));
                            }));
                }))
            .doFinally(signal -> uploadingFile.remove(lockKey, Boolean.TRUE));
    }

    private static Long resolveDuplicateParameter(Pan123Properties properties) {
        return switch (properties.getDuplicateFilenameHandling()) {
            case overwrite -> Pan123Service.DUPLICATE_OVERWRITE;
            case exception -> null;
            case randomAlphanumeric, randomAlphabetic -> 1L;
        };
    }

    /**
     * 处理重复文件名：仅当目标目录已存在同名文件时才追加随机后缀或报错，不存在时保持生成的文件名。
     */
    Mono<String> resolveFinalFileName(Pan123Credential credential, long rootFolderId,
                                      List<String> locationSegments, String baseFileName,
                                      Pan123Properties properties) {
        var handling = properties.getDuplicateFilenameHandling();
        if (handling == Pan123Properties.DuplicateFilenameHandling.overwrite) {
            return Mono.just(baseFileName);
        }
        var spaceType = properties.spaceTypeValue();
        return service.findFolderIdByPath(credential, rootFolderId, locationSegments, spaceType)
            .flatMap(folderId -> service.findFileInFolder(credential, folderId, baseFileName,
                    spaceType)
                .hasElement())
            .defaultIfEmpty(false)
            .flatMap(exists -> {
                if (!exists) {
                    return Mono.just(baseFileName);
                }
                if (handling == Pan123Properties.DuplicateFilenameHandling.exception) {
                    return Mono.error(
                        new IllegalArgumentException("Duplicate filename: " + baseFileName));
                }
                return Mono.just(FileNameUtils.appendDuplicateSuffix(baseFileName, handling));
            });
    }

    /**
     * 统一通过创建上传任务接口上传：由服务端按 MD5 判断秒传，命中时直接得到目标目录下
     * 新建的独立 fileID；未命中时沿用该任务上传分片。小文件在创建任务被拒绝、请求未发出
     * 或响应缺少可用任务信息时回退单步上传；具体容错由 {@link Pan123UploadPipeline} 统一处理。
     */
    private Mono<Pan123Service.UploadedFile> uploadFile(Pan123Credential credential,
                                                        Pan123Properties properties,
                                                        FileAnalyze fileInfo,
                                                        Pan123UploadPipeline.Target target,
                                                        Optional<Set<Long>> existingFiles) {
        boolean smallFile = fileInfo.size() <= properties.singleUploadThresholdBytes();
        return Pan123UploadPipeline.upload(service, credential, target,
            Pan123UploadPipeline.fileContent(fileInfo.path()), fileInfo.md5(), fileInfo.size(),
            smallFile, existingFiles);
    }

    private Attachment buildAttachment(String finalFileName, String logicalPath, long size,
                                       long fileId, String directUrl, boolean preExisting) {
        var metadata = new Metadata();
        metadata.setName(UUID.randomUUID().toString());
        var annotations = new HashMap<String, String>();
        annotations.put(ANNO_FILE_ID, String.valueOf(fileId));
        annotations.put(ANNO_OBJECT_NAME, logicalPath);
        annotations.put(ANNO_DIRECT_URL, directUrl);
        annotations.put(Constant.EXTERNAL_LINK_ANNO_KEY, directUrl);
        if (preExisting) {
            annotations.put(ANNO_PRE_EXISTING_FILE, "true");
        }
        metadata.setAnnotations(annotations);
        metadata.setLabels(new HashMap<>(Map.of(LABEL_FILE_ID, String.valueOf(fileId))));

        var spec = new Attachment.AttachmentSpec();
        spec.setSize(size);
        spec.setDisplayName(finalFileName);
        spec.setMediaType(MediaTypeFactory.getMediaType(finalFileName)
            .orElse(MediaType.APPLICATION_OCTET_STREAM).toString());

        var status = new Attachment.AttachmentStatus();
        status.setPermalink(directUrl);

        var attachment = new Attachment();
        attachment.setMetadata(metadata);
        attachment.setSpec(spec);
        attachment.setStatus(status);
        log.info("Uploaded attachment to 123pan successfully, fileId={}, name={}, size={}",
            fileId, finalFileName, size);
        return attachment;
    }

    @Override
    public Mono<Attachment> delete(DeleteContext deleteContext) {
        return Mono.just(deleteContext)
            .filter(context -> this.shouldHandle(context.policy()))
            .flatMap(context -> {
                var attachment = context.attachment();
                var fileId = getAnnotation(attachment, ANNO_FILE_ID);
                if (!StringUtils.hasText(fileId)) {
                    log.warn("Cannot obtain 123pan fileId from attachment {}, skip remote deletion.",
                        attachment.getMetadata().getName());
                    return Mono.just(attachment);
                }
                if (getAnnotation(attachment, ANNO_SKIP_REMOTE_DELETION) != null) {
                    log.info("Skip deleting 123pan file {} for attachment {}", fileId,
                        attachment.getMetadata().getName());
                    return Mono.just(attachment);
                }
                long parsedFileId;
                try {
                    parsedFileId = Long.parseLong(fileId.trim());
                } catch (NumberFormatException e) {
                    return Mono.error(new IllegalArgumentException(
                        "附件中的 123 云盘文件 ID 不合法: " + fileId));
                }
                var properties = Pan123Properties.fromConfigMap(context.configMap());
                var policyName = resolvePolicyName(context.policy(), attachment);
                // 覆盖模式原地更新会保留旧 fileID，新旧附件可能引用同一 123 云盘文件；
                // 只要仍有同一存储策略下的其他附件引用该 fileID，就不能移入回收站
                return isFileIdReferencedByOtherAttachment(attachment, parsedFileId, policyName)
                    .doOnError(error -> log.warn(
                        "检查 123 云盘文件 {} 是否被其他附件引用失败，中止删除: {}",
                        parsedFileId, Pan123Service.describeError(error)))
                    .flatMap(shared -> {
                        if (shared) {
                            log.info("Skip deleting 123pan file {} for attachment {}: "
                                    + "referenced by another attachment", parsedFileId,
                                attachment.getMetadata().getName());
                            return Mono.just(attachment);
                        }
                        return credentialResolver.resolve(properties.getCredentialSecret())
                            .flatMap(credential -> service.trash(credential,
                                List.of(parsedFileId)))
                            .thenReturn(attachment);
                    });
            })
            .onErrorMap(Pan123ExceptionHandler::map);
    }

    private static String resolvePolicyName(Policy policy, Attachment attachment) {
        if (policy != null && policy.getMetadata() != null
            && StringUtils.hasText(policy.getMetadata().getName())) {
            return policy.getMetadata().getName();
        }
        var spec = attachment == null ? null : attachment.getSpec();
        return spec == null ? null : spec.getPolicyName();
    }

    private Mono<Boolean> isFileIdReferencedByOtherAttachment(Attachment attachment,
                                                              long fileId,
                                                              String policyName) {
        var metadata = attachment.getMetadata();
        var selfName = metadata == null ? null : metadata.getName();
        var annotations = metadata == null ? null : metadata.getAnnotations();
        var labels = metadata == null ? null : metadata.getLabels();
        var expectedFileId = String.valueOf(fileId);
        boolean indexed = labels != null && expectedFileId.equals(labels.get(LABEL_FILE_ID))
            && (annotations == null || annotations.get(ANNO_PRE_EXISTING_FILE) == null);
        if (indexed) {
            // 新版本上传且 fileID 为本次新建的附件可通过标签索引精确查询同 fileID 附件
            var options = ListOptions.builder()
                .labelSelector()
                    .eq(LABEL_FILE_ID, expectedFileId)
                .end()
                .build();
            return extensionClient.listAll(Attachment.class, options, Sort.unsorted())
                .filter(other -> isOtherReference(other, selfName, expectedFileId, policyName))
                .hasElements();
        }
        // 旧版本上传的附件没有索引标签，或本次上传复用了上传前已存在的 fileID（可能存在
        // 未加标签的旧附件引用同一文件），退回全量扫描以确保不会误回收仍被引用的文件
        return extensionClient.list(Attachment.class,
                other -> isOtherReference(other, selfName, expectedFileId, policyName),
                Comparator.comparing(other -> other.getMetadata().getName()))
            .hasElements();
    }

    private static boolean isOtherReference(Attachment other, String selfName,
                                            String expectedFileId, String policyName) {
        var otherMetadata = other.getMetadata();
        if (otherMetadata == null || Objects.equals(selfName, otherMetadata.getName())) {
            return false;
        }
        var otherFileId = getAnnotation(other, ANNO_FILE_ID);
        if (otherFileId == null || !expectedFileId.equals(otherFileId.trim())) {
            return false;
        }
        var otherSpec = other.getSpec();
        var otherPolicyName = otherSpec == null ? null : otherSpec.getPolicyName();
        // 不同存储策略可能绑定不同 123 云盘账号，相同 fileID 数值不代表同一文件
        return Objects.equals(policyName, otherPolicyName);
    }

    @Override
    public Mono<URI> getSharedURL(Attachment attachment, Policy policy, ConfigMap configMap,
                                  Duration ttl) {
        // 123 云盘直链不支持调用方指定 TTL，直接复用永久链接。
        return getPermalink(attachment, policy, configMap);
    }

    @Override
    public Mono<URI> getPermalink(Attachment attachment, Policy policy, ConfigMap configMap) {
        if (!this.shouldHandle(policy)) {
            return Mono.empty();
        }
        var fileId = getAnnotation(attachment, ANNO_FILE_ID);
        if (!StringUtils.hasText(fileId)) {
            return Mono.empty();
        }
        var cachedUrl = getAnnotation(attachment, ANNO_DIRECT_URL);
        if (StringUtils.hasText(cachedUrl)) {
            return Mono.just(URI.create(cachedUrl));
        }
        long parsedFileId;
        try {
            parsedFileId = Long.parseLong(fileId.trim());
        } catch (NumberFormatException e) {
            return Mono.error(new IllegalArgumentException(
                "附件中的 123 云盘文件 ID 不合法: " + fileId));
        }
        var properties = Pan123Properties.fromConfigMap(configMap);
        return credentialResolver.resolve(properties.getCredentialSecret())
            .flatMap(credential -> service.getDirectLinkUrl(credential, parsedFileId,
                properties.getDirectLinkMode()))
            .map(URI::create)
            .onErrorMap(Pan123ExceptionHandler::map);
    }

    @Override
    public Mono<Map<ThumbnailSize, URI>> getThumbnailLinks(Attachment attachment, Policy policy,
                                                           ConfigMap configMap) {
        if (!this.shouldHandle(policy)) {
            return Mono.empty();
        }
        return Mono.just(Map.of());
    }

    private static String getAnnotation(Attachment attachment, String key) {
        if (attachment == null || attachment.getMetadata() == null
            || attachment.getMetadata().getAnnotations() == null) {
            return null;
        }
        return attachment.getMetadata().getAnnotations().get(key);
    }

    boolean shouldHandle(Policy policy) {
        if (policy == null || policy.getSpec() == null
            || policy.getSpec().getTemplateName() == null) {
            return false;
        }
        return TEMPLATE_NAME.equals(policy.getSpec().getTemplateName());
    }

    private record FileAnalyze(Path path, long size, String md5) {
    }

    /**
     * 上传流落地临时文件：同一遍流中计数、限制大小并计算 MD5。
     */
    private static final class TempUploadFile {

        private final Path path;
        private final OutputStream out;
        private final MessageDigest md5Digest;
        private final byte[] buffer = new byte[8192];
        private final long maxBytes;
        private final long maxSizeMb;
        private long size;
        private boolean closed;

        TempUploadFile(long maxBytes, long maxSizeMb) throws IOException {
            this.path = Files.createTempFile("halo-pan123-", ".upload");
            this.out = new BufferedOutputStream(Files.newOutputStream(path));
            this.md5Digest = createDigest("MD5");
            this.maxBytes = maxBytes;
            this.maxSizeMb = maxSizeMb;
        }

        private static MessageDigest createDigest(String algorithm) {
            try {
                return MessageDigest.getInstance(algorithm);
            } catch (NoSuchAlgorithmException e) {
                throw new IllegalStateException(algorithm + " algorithm unavailable", e);
            }
        }

        void append(DataBuffer dataBuffer) {
            try {
                int readable = dataBuffer.readableByteCount();
                if (size + readable > maxBytes) {
                    throw new IllegalArgumentException(
                        "文件大小超过配置上限 " + maxSizeMb + "MB");
                }
                int remaining = readable;
                while (remaining > 0) {
                    int chunk = Math.min(remaining, buffer.length);
                    dataBuffer.read(buffer, 0, chunk);
                    md5Digest.update(buffer, 0, chunk);
                    out.write(buffer, 0, chunk);
                    remaining -= chunk;
                }
                size += readable;
            } catch (IOException e) {
                throw new UncheckedIOException("写入临时上传文件失败", e);
            } finally {
                DataBufferUtils.release(dataBuffer);
            }
        }

        FileAnalyze finish() {
            try {
                out.flush();
            } catch (IOException e) {
                throw new UncheckedIOException("写入临时上传文件失败", e);
            }
            closeQuietly();
            return new FileAnalyze(path, size,
                HexFormat.of().formatHex(md5Digest.digest()));
        }

        Mono<Void> cleanup() {
            return Mono.fromRunnable(() -> {
                closeQuietly();
                try {
                    Files.deleteIfExists(path);
                } catch (IOException e) {
                    log.warn("Failed to delete temporary upload file {}", path, e);
                }
            }).subscribeOn(Schedulers.boundedElastic()).then();
        }

        private void closeQuietly() {
            if (closed) {
                return;
            }
            closed = true;
            try {
                out.close();
            } catch (IOException ignored) {
                // ignore close failure
            }
        }
    }
}