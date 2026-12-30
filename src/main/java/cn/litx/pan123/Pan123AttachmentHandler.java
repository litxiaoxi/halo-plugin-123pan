package cn.litx.pan123;

import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.RandomAccessFile;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import org.pf4j.Extension;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.http.MediaType;
import org.springframework.http.MediaTypeFactory;
import org.springframework.util.StringUtils;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import reactor.util.retry.Retry;
import run.halo.app.core.attachment.ThumbnailSize;
import run.halo.app.core.extension.attachment.Attachment;
import run.halo.app.core.extension.attachment.Constant;
import run.halo.app.core.extension.attachment.Policy;
import run.halo.app.core.extension.attachment.endpoint.AttachmentHandler;
import run.halo.app.extension.ConfigMap;
import run.halo.app.extension.Metadata;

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

    private static final long SINGLE_UPLOAD_HARD_LIMIT = 1024L * 1024L * 1024L;
    private static final int MAX_SLICE_RETRIES = 3;
    private static final Duration SLICE_RETRY_MIN_BACKOFF = Duration.ofMillis(500);

    private final Pan123Service service;
    private final Pan123CredentialResolver credentialResolver;

    /**
     * 同一「根目录 + 逻辑路径」的上传互斥锁。
     */
    private final Map<String, Object> uploadingFile = new ConcurrentHashMap<>();

    public Pan123AttachmentHandler(Pan123Service service,
                                   Pan123CredentialResolver credentialResolver) {
        this.service = service;
        this.credentialResolver = credentialResolver;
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
                    return uploadFile(credential, properties, fileInfo, rootFolderId,
                            apiFilename, containDir, duplicate, finalFileName)
                        .flatMap(outcome -> {
                            var directUrlMono = outcome.directUrl() != null
                                ? Mono.just(outcome.directUrl())
                                : service.getDirectLinkUrl(credential, outcome.fileId(),
                                    properties.getDirectLinkMode());
                            return directUrlMono
                                .onErrorResume(error -> service.trash(credential,
                                        List.of(outcome.fileId()))
                                    .onErrorResume(ignored -> Mono.empty())
                                    .then(Mono.error(error)))
                                .map(directUrl -> buildAttachment(finalFileName, logicalPath,
                                    fileInfo.size(), outcome.fileId(), directUrl));
                        });
                }))
            .doFinally(signal -> uploadingFile.remove(lockKey, Boolean.TRUE));
    }

    private static Long resolveDuplicateParameter(Pan123Properties properties) {
        return switch (properties.getDuplicateFilenameHandling()) {
            case overwrite -> 2L;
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

    private Mono<UploadOutcome> uploadFile(Pan123Credential credential,
                                            Pan123Properties properties,
                                            FileAnalyze fileInfo, long rootFolderId,
                                            String apiFilename, boolean containDir,
                                            Long duplicate, String finalFileName) {
        var spaceType = properties.spaceTypeValue();
        if (fileInfo.size() <= properties.singleUploadThresholdBytes()
            && fileInfo.size() <= SINGLE_UPLOAD_HARD_LIMIT) {
            return tryCreateReuse(credential, properties, fileInfo, rootFolderId, apiFilename,
                    containDir, duplicate, spaceType)
                .switchIfEmpty(Mono.defer(() -> uploadSingle(credential, fileInfo, rootFolderId,
                    apiFilename, containDir, duplicate, spaceType, finalFileName)));
        }
        return service.createUpload(credential, rootFolderId, apiFilename, containDir, duplicate,
                spaceType, fileInfo.md5(), fileInfo.size())
            .flatMap(created -> {
                if (created.reuse()) {
                    if (created.fileId() <= 0) {
                        return Mono.error(new IllegalStateException("123 云盘秒传响应缺少 fileID"));
                    }
                    // 秒传返回的是本次新建的独立 fileID，直链失败时可安全回收。
                    return Mono.just(new UploadOutcome(created.fileId(), null));
                }
                if (!StringUtils.hasText(created.preuploadId()) || created.sliceSize() <= 0) {
                    return Mono.error(new IllegalStateException("123 云盘上传任务响应缺少分片信息"));
                }
                var server = Pan123Client.pickAllowedUploadBase(created.servers())
                    .orElseThrow(() -> new IllegalArgumentException(
                        "123 云盘未返回可用的 HTTPS 上传域名"));
                int totalSlices = (int) ((fileInfo.size() + created.sliceSize() - 1)
                    / created.sliceSize());
                return Flux.range(1, totalSlices)
                    .concatMap(sliceNo -> Mono.fromCallable(
                            () -> readSlice(fileInfo.path(), created.sliceSize(), sliceNo - 1))
                        .subscribeOn(Schedulers.boundedElastic())
                        .flatMap(bytes -> service.uploadSlice(credential, server,
                            created.preuploadId(), sliceNo, bytes))
                        .retryWhen(Retry.backoff(MAX_SLICE_RETRIES, SLICE_RETRY_MIN_BACKOFF)
                            .filter(Pan123AttachmentHandler::isRetryableSliceError)
                            .doBeforeRetry(signal -> log.warn(
                                "Retrying slice {} of preupload {} (retry {}): {}", sliceNo,
                                created.preuploadId(), signal.totalRetries() + 1,
                                signal.failure().getMessage()))))
                    .then(service.completeUpload(credential, created.preuploadId()))
                    .map(result -> new UploadOutcome(result.fileId(), null));
            });
    }

    /**
     * 通过分片创建接口探测秒传：命中时返回目标目录下新建的独立 fileID，可正常获取直链；
     * 未命中或失败返回空，由调用方回退单步上传。
     */
    private Mono<UploadOutcome> tryCreateReuse(Pan123Credential credential,
                                               Pan123Properties properties,
                                               FileAnalyze fileInfo, long rootFolderId,
                                               String apiFilename, boolean containDir,
                                               Long duplicate, Integer spaceType) {
        return service.createUpload(credential, rootFolderId, apiFilename, containDir, duplicate,
                spaceType, fileInfo.md5(), fileInfo.size())
            .flatMap(created -> {
                if (!created.reuse() || created.fileId() <= 0) {
                    return Mono.empty();
                }
                return service.getDirectLinkUrl(credential, created.fileId(),
                        properties.getDirectLinkMode())
                    .map(directUrl -> new UploadOutcome(created.fileId(), directUrl))
                    .onErrorResume(error -> {
                        log.warn("123 云盘秒传创建的文件无法获取直链，回收后回退正常上传，"
                            + "fileId={}, reason={}", created.fileId(), error.getMessage());
                        return service.trash(credential, List.of(created.fileId()))
                            .onErrorResume(ignored -> Mono.empty())
                            .then(Mono.<UploadOutcome>empty());
                    });
            })
            .onErrorResume(error -> {
                log.warn("123 云盘秒传探测失败，回退正常上传: {}", error.getMessage());
                return Mono.empty();
            });
    }

    private Mono<UploadOutcome> uploadSingle(Pan123Credential credential, FileAnalyze fileInfo,
                                             long rootFolderId, String apiFilename,
                                             boolean containDir, Long duplicate,
                                             Integer spaceType, String finalFileName) {
        return service.getUploadDomain(credential)
            .flatMap(domain -> service.singleUpload(credential, domain, rootFolderId,
                apiFilename, containDir, duplicate, spaceType, fileInfo.path(),
                finalFileName, fileInfo.md5(), fileInfo.size()))
            .map(result -> new UploadOutcome(result.fileId(), null));
    }

    static boolean isRetryableSliceError(Throwable throwable) {
        if (throwable instanceof IllegalStateException) {
            return true;
        }
        return throwable instanceof Pan123ApiException e && e.getCode() == -1;
    }

    private static byte[] readSlice(Path file, long sliceSize, int index) throws IOException {
        try (var raf = new RandomAccessFile(file.toFile(), "r")) {
            long offset = index * sliceSize;
            long remaining = raf.length() - offset;
            int length = (int) Math.min(sliceSize, remaining);
            var buffer = new byte[length];
            raf.seek(offset);
            raf.readFully(buffer);
            return buffer;
        }
    }

    private Attachment buildAttachment(String finalFileName, String logicalPath, long size,
                                       long fileId, String directUrl) {
        var metadata = new Metadata();
        metadata.setName(UUID.randomUUID().toString());
        var annotations = new HashMap<String, String>();
        annotations.put(ANNO_FILE_ID, String.valueOf(fileId));
        annotations.put(ANNO_OBJECT_NAME, logicalPath);
        annotations.put(ANNO_DIRECT_URL, directUrl);
        annotations.put(Constant.EXTERNAL_LINK_ANNO_KEY, directUrl);
        metadata.setAnnotations(annotations);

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
                return credentialResolver.resolve(properties.getCredentialSecret())
                    .flatMap(credential -> service.trash(credential, List.of(parsedFileId)))
                    .thenReturn(attachment);
            })
            .onErrorMap(Pan123ExceptionHandler::map);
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

    private record UploadOutcome(long fileId, String directUrl) {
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