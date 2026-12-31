package cn.litx.pan123;

import com.fasterxml.jackson.databind.JsonNode;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.io.ByteArrayResource;
import org.springframework.core.io.FileSystemResource;
import org.springframework.core.io.Resource;
import org.springframework.http.MediaType;
import org.springframework.http.client.MultipartBodyBuilder;
import org.springframework.stereotype.Service;
import org.springframework.util.DigestUtils;
import org.springframework.util.StringUtils;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * 123 云盘业务 API 封装：带 token 管理、401 刷新重试、429 退避重试。
 */
@Service
public class Pan123Service {

    private static final Logger log = LoggerFactory.getLogger(Pan123Service.class);

    private static final int MAX_COMPLETE_POLLS = 60;
    private static final int MAX_RECOVERY_ATTEMPTS = 4;
    private static final long RECOVERY_RETRY_DELAY_MS = 300L;
    private static final int MAX_RATE_LIMIT_RETRIES = 2;
    private static final Duration RATE_LIMIT_BACKOFF = Duration.ofSeconds(1);
    private static final Duration UPLOAD_DOMAIN_TTL = Duration.ofMinutes(10);
    public static final long DUPLICATE_OVERWRITE = 2L;

    private final Pan123Client client;
    private final Pan123TokenManager tokenManager;
    private final AtomicReference<CachedUploadDomain> uploadDomainCache = new AtomicReference<>();

    public Pan123Service(Pan123Client client, Pan123TokenManager tokenManager) {
        this.client = client;
        this.tokenManager = tokenManager;
    }

    // ---------------------------------------------------------------- core

    private Mono<Pan123Response> execute(Pan123Credential credential,
                                         Function<String, Mono<Pan123Response>> request) {
        return send(credential, request, false, 0)
            .onErrorMap(Pan123Client::mapNetworkError);
    }

    private Mono<Pan123Response> send(Pan123Credential credential,
                                      Function<String, Mono<Pan123Response>> request,
                                      boolean refreshed, int rateRetries) {
        return tokenManager.getToken(credential)
            .onErrorMap(Pan123Service::mapTokenFailure)
            .flatMap(token -> request.apply(token)
                .flatMap(response -> handle(credential, request, response, token, refreshed,
                    rateRetries)));
    }

    /**
     * 获取 token 失败说明业务请求未发出，但这不是“上传请求未发出”的证据，也不能当作
     * “结果未知”：统一映射为普通 {@link IllegalStateException}，避免触发单步上传回退、
     * 重复重试或文件列表恢复。token 接口自身的业务异常/网关异常（含 outcomeUnknown=true
     * 的 {@link Pan123ApiException}）同样必须包装，否则会被误判为上传结果未知或可回退错误。
     */
    private static Throwable mapTokenFailure(Throwable error) {
        var mapped = Pan123Client.mapNetworkError(error);
        if (mapped instanceof IllegalStateException
            && !(mapped instanceof Pan123RequestNotSentException)
            && !(mapped instanceof Pan123OutcomeUnknownException)) {
            return mapped;
        }
        return new IllegalStateException(mapped.getMessage(), mapped);
    }

    private Mono<Pan123Response> handle(Pan123Credential credential,
                                        Function<String, Mono<Pan123Response>> request,
                                        Pan123Response response, String usedToken,
                                        boolean refreshed, int rateRetries) {
        if (response.tokenInvalid() && !refreshed) {
            return tokenManager.refreshToken(credential, usedToken)
                .onErrorMap(Pan123Service::mapTokenFailure)
                .flatMap(newToken -> request.apply(newToken)
                    .flatMap(retried -> handle(credential, request, retried, newToken, true,
                        rateRetries)));
        }
        if (response.rateLimited() && rateRetries < MAX_RATE_LIMIT_RETRIES) {
            return Mono.delay(RATE_LIMIT_BACKOFF)
                .then(send(credential, request, refreshed, rateRetries + 1));
        }
        return Mono.just(response);
    }

    private static Pan123Response requireSuccess(Pan123Response response, String operation) {
        if (!response.success()) {
            throw new Pan123ApiException(response.code(),
                operation + "失败: " + response.message(), response.traceId(),
                response.outcomeUnknown());
        }
        return response;
    }

    // ---------------------------------------------------------------- token / upload domain

    public Mono<String> getUploadDomain(Pan123Credential credential) {
        var cached = uploadDomainCache.get();
        if (cached != null && cached.isValid()) {
            return Mono.just(cached.domain());
        }
        return execute(credential, token -> client.get("/upload/v2/file/domain", token, null))
            .map(response -> {
                requireSuccess(response, "获取上传域名");
                var servers = new ArrayList<String>();
                var data = response.data();
                if (data != null && data.isArray()) {
                    data.forEach(node -> servers.add(node.asText()));
                }
                var domain = Pan123Client.pickAllowedUploadBase(servers)
                    .orElseThrow(() -> new Pan123ApiException(-1,
                        "123 云盘未返回可用的 HTTPS 上传域名", response.traceId()));
                uploadDomainCache.set(new CachedUploadDomain(domain,
                    Instant.now().plus(UPLOAD_DOMAIN_TTL)));
                return domain;
            })
            .onErrorResume(error -> {
                if (error instanceof Pan123ApiException apiError) {
                    log.warn("获取 123 云盘上传域名失败，回退使用 {}，code={}, traceId={}",
                        Pan123Client.BASE_URL, apiError.getCode(), apiError.getTraceId());
                } else {
                    log.warn("获取 123 云盘上传域名失败，回退使用 {}: {}",
                        Pan123Client.BASE_URL, error.getClass().getSimpleName());
                }
                return Mono.just(Pan123Client.BASE_URL);
            });
    }

    // ---------------------------------------------------------------- upload

    public Mono<SingleUploadResult> singleUpload(Pan123Credential credential, String uploadBase,
                                                 long parentFileId, String apiFilename,
                                                 boolean containDir, Long duplicate,
                                                 Integer spaceType, Path file,
                                                 String filePartName, String etag, long size) {
        return singleUpload(credential, uploadBase, parentFileId, apiFilename, containDir,
            duplicate, spaceType, file, filePartName, etag, size, Optional.empty());
    }

    /**
     * 带上传前快照的单步上传：{@code existingFileIds} 为上传前目标目录中已存在的同名文件 ID，
     * 结果未知或响应未完成时恢复查询会排除这些 ID；为空表示快照不可用，此时放弃恢复。
     */
    public Mono<SingleUploadResult> singleUpload(Pan123Credential credential, String uploadBase,
                                                 long parentFileId, String apiFilename,
                                                 boolean containDir, Long duplicate,
                                                 Integer spaceType, Path file,
                                                 String filePartName, String etag, long size,
                                                 Optional<Set<Long>> existingFileIds) {
        return singleUploadWithResource(credential, uploadBase, parentFileId, apiFilename,
            containDir, duplicate, spaceType, () -> new FileSystemResource(file), filePartName,
            etag, size, existingFileIds);
    }

    /**
     * 单步上传内存中的字节内容（策略校验等无需落盘的小文件）。
     */
    public Mono<SingleUploadResult> singleUploadBytes(Pan123Credential credential,
                                                      String uploadBase, long parentFileId,
                                                      String apiFilename, boolean containDir,
                                                      Long duplicate, Integer spaceType,
                                                      byte[] content, String filePartName,
                                                      String etag, long size) {
        return singleUploadBytes(credential, uploadBase, parentFileId, apiFilename, containDir,
            duplicate, spaceType, content, filePartName, etag, size, Optional.empty());
    }

    public Mono<SingleUploadResult> singleUploadBytes(Pan123Credential credential,
                                                      String uploadBase, long parentFileId,
                                                      String apiFilename, boolean containDir,
                                                      Long duplicate, Integer spaceType,
                                                      byte[] content, String filePartName,
                                                      String etag, long size,
                                                      Optional<Set<Long>> existingFileIds) {
        return singleUploadWithResource(credential, uploadBase, parentFileId, apiFilename,
            containDir, duplicate, spaceType, () -> new ByteArrayResource(content), filePartName,
            etag, size, existingFileIds);
    }

    private Mono<SingleUploadResult> singleUploadWithResource(Pan123Credential credential,
                                                              String uploadBase,
                                                              long parentFileId,
                                                              String apiFilename,
                                                              boolean containDir,
                                                              Long duplicate,
                                                              Integer spaceType,
                                                              Supplier<Resource> fileSupplier,
                                                              String filePartName,
                                                              String etag, long size,
                                                              Optional<Set<Long>> existingFileIds) {
        return singleUploadAttempt(credential, uploadBase, parentFileId, apiFilename, containDir,
            duplicate, spaceType, fileSupplier, filePartName, etag, size, existingFileIds, true);
    }

    private Mono<SingleUploadResult> singleUploadAttempt(Pan123Credential credential,
                                                         String uploadBase, long parentFileId,
                                                         String apiFilename, boolean containDir,
                                                         Long duplicate, Integer spaceType,
                                                         Supplier<Resource> fileSupplier,
                                                         String filePartName, String etag,
                                                         long size,
                                                         Optional<Set<Long>> existingFileIds,
                                                         boolean allowAnotherAttempt) {
        var base = Pan123Client.requireAllowedUploadBase(uploadBase);
        var url = base + "/upload/v2/file/single/create";
        return execute(credential, token -> {
                var builder = new MultipartBodyBuilder();
                builder.part("file", fileSupplier.get())
                    .filename(filePartName)
                    .contentType(MediaType.APPLICATION_OCTET_STREAM);
                builder.part("parentFileID", String.valueOf(parentFileId));
                builder.part("filename", apiFilename);
                builder.part("etag", etag);
                builder.part("size", String.valueOf(size));
                if (duplicate != null) {
                    builder.part("duplicate", String.valueOf(duplicate));
                }
                if (containDir) {
                    builder.part("containDir", "true");
                }
                if (spaceType != null) {
                    builder.part("spaceType", String.valueOf(spaceType));
                }
                return client.postMultipart(url, token, builder);
            })
            .flatMap(response -> handleSingleUploadResponse(credential, parentFileId, apiFilename,
                containDir, duplicate, spaceType, etag, size, existingFileIds, response))
            .onErrorResume(error -> {
                if (error instanceof Pan123RequestNotSentException) {
                    if (!allowAnotherAttempt) {
                        return Mono.error(error);
                    }
                    // 请求确定未发出，远端没有创建任何文件：无需恢复查询，保留原始
                    // duplicate 参数重试，避免误覆盖目标目录中已有的同名文件
                    log.warn("123 云盘单步上传请求未发出，重试: {}", error.getMessage());
                    return Mono.delay(Duration.ofMillis(300))
                        .then(Mono.defer(() -> singleUploadAttempt(credential, uploadBase,
                            parentFileId, apiFilename, containDir, duplicate, spaceType,
                            fileSupplier, filePartName, etag, size, existingFileIds, false)));
                }
                if (!Pan123Client.isUnknownOutcome(error)) {
                    return Mono.error(error);
                }
                log.warn("123 云盘单步上传结果未知，尝试通过文件列表恢复或重试: {}",
                    error.getMessage());
                if (existingFileIds.isEmpty()) {
                    log.warn("无法确认上传前目标目录状态，放弃恢复以避免误用已有文件");
                    return Mono.error(error);
                }
                return recoverSingleUploadResult(credential, parentFileId, apiFilename,
                        containDir, duplicate, spaceType, etag, size, existingFileIds.get())
                    .onErrorResume(recoverError -> {
                        log.warn("单步上传后恢复查询文件失败: {}", recoverError.getMessage());
                        return Mono.empty();
                    })
                    .switchIfEmpty(Mono.defer(() -> {
                        if (!allowAnotherAttempt) {
                            return Mono.<SingleUploadResult>error(error);
                        }
                        return Mono.delay(Duration.ofMillis(300))
                            // 首次请求可能已在远端创建同名文件，仅响应丢失；重试必须用覆盖，
                            // 沿用 duplicate=1 或省略参数会被服务端改名为 name(1).ext 造成重复文件
                            .then(Mono.defer(() -> singleUploadAttempt(credential, uploadBase,
                                parentFileId, apiFilename, containDir, DUPLICATE_OVERWRITE,
                                spaceType, fileSupplier, filePartName, etag, size,
                                existingFileIds, false)));
                    }));
            });
    }

    private Mono<SingleUploadResult> handleSingleUploadResponse(Pan123Credential credential,
                                                               long parentFileId,
                                                               String apiFilename,
                                                               boolean containDir,
                                                               Long duplicate,
                                                               Integer spaceType, String etag,
                                                               long size,
                                                               Optional<Set<Long>> existingFileIds,
                                                               Pan123Response response) {
        requireSuccess(response, "上传文件");
        var data = response.data();
        var fileId = data == null ? 0L : data.path("fileID").asLong(0L);
        var completed = data != null && data.path("completed").asBoolean(false);
        if (completed && fileId > 0) {
            return Mono.just(new SingleUploadResult(fileId, true));
        }
        // 实测偶发返回 completed=false / fileID=0 但远端文件已创建，通过列表按文件名与大小/MD5 恢复
        log.warn("123 云盘单步上传返回未完成，尝试通过文件列表恢复，filename={}, fileId={}, traceId={}",
            apiFilename, fileId, response.traceId());
        if (existingFileIds.isEmpty()) {
            log.warn("无法确认上传前目标目录状态，放弃恢复以避免误用已有文件");
            return incompleteSingleUploadError(credential, fileId, existingFileIds, duplicate,
                response);
        }
        return recoverSingleUploadResult(credential, parentFileId, apiFilename, containDir,
                duplicate, spaceType, etag, size, existingFileIds.get())
            .onErrorResume(recoverError -> {
                log.warn("单步上传后恢复查询文件失败: {}", recoverError.getMessage());
                return Mono.empty();
            })
            .switchIfEmpty(Mono.defer(() -> incompleteSingleUploadError(credential, fileId,
                existingFileIds, duplicate, response)));
    }

    private Mono<SingleUploadResult> incompleteSingleUploadError(Pan123Credential credential,
                                                                 long fileId,
                                                                 Optional<Set<Long>> existingFileIds,
                                                                 Long duplicate,
                                                                 Pan123Response response) {
        if (fileId > 0) {
            // 覆盖模式原地更新可能保留上传前已存在的 fileID：命中快照或快照不可用时不得回收，
            // 否则会删除用户上传前就存在的文件并使其已有附件失效
            var mayBePreExisting = existingFileIds
                .map(ids -> ids.contains(fileId))
                .orElse(duplicate != null && duplicate == DUPLICATE_OVERWRITE);
            if (mayBePreExisting) {
                log.warn("未能恢复单步上传文件，但 fileId 可能为上传前已存在文件，跳过回收，"
                    + "fileId={}, traceId={}", fileId, response.traceId());
                return Mono.error(new Pan123ApiException(-1, "123 云盘单步上传未完成",
                    response.traceId()));
            }
            log.warn("未能恢复单步上传文件，回收响应中的 fileId={}", fileId);
            return trash(credential, List.of(fileId))
                .onErrorResume(error -> {
                    log.warn("回收未完成的单步上传文件失败，fileId={}: {}", fileId,
                        error.getMessage());
                    return Mono.empty();
                })
                .then(Mono.<SingleUploadResult>error(new Pan123ApiException(-1,
                    "123 云盘单步上传未完成", response.traceId())));
        }
        return Mono.error(new Pan123ApiException(-1, "123 云盘单步上传未完成",
            response.traceId()));
    }

    private Mono<SingleUploadResult> recoverSingleUploadResult(Pan123Credential credential,
                                                               long parentFileId,
                                                               String apiFilename,
                                                               boolean containDir,
                                                               Long duplicate, Integer spaceType,
                                                               String etag, long size,
                                                               Set<Long> excludedFileIds) {
        return recoverSingleUpload(credential, parentFileId, apiFilename, containDir, spaceType,
            etag, size, excludedFileIds, duplicate, 0)
            .map(recovered -> new SingleUploadResult(recovered.fileId(), true,
                recovered.preExisting()));
    }

    /**
     * 上传请求结果未知时（如创建任务响应丢失），按目标目录 + 文件名 + 大小 + etag 分页查找
     * 本次上传创建的文件，找到返回 fileId，找不到返回空。用于避免重复上传产生孤儿文件。
     *
     * <p>{@code excludedFileIds} 为上传前目标目录中已存在的同名文件 ID，不会被当作本次上传
     * 新建的文件；覆盖模式（duplicate=2）下 123 云盘可能原地更新并保留原 fileID，因此在
     * 重试周期耗尽仍找不到本次新建文件时，回退命中 excluded 的匹配项并标记
     * {@code preExisting=true}，提示调用方后续失败时不得回收该已有文件。等待重试周期是为了
     * 避免服务端采用“新建独立 fileID、随后移除旧文件”方式覆盖时绑定到即将失效的旧 fileID。
     */
    public Mono<UploadedFile> recoverUploadedFile(Pan123Credential credential, long parentFileId,
                                                  String apiFilename, boolean containDir,
                                                  Integer spaceType, String etag, long size,
                                                  Set<Long> excludedFileIds, Long duplicate) {
        return recoverSingleUpload(credential, parentFileId, apiFilename, containDir, spaceType,
            etag, size, excludedFileIds, duplicate, 0);
    }

    /**
     * 列出目标目录中当前与目标文件名匹配的未删除文件 ID（不校验大小/etag）。
     * 上传前调用，作为结果未知时恢复查询的排除集合，防止误用已有同名文件。
     * 目标目录尚未创建时返回空列表（目录不存在即不存在同名文件），快照仍然可用；
     * 只有目录列举请求本身失败才返回错误，由调用方视为快照不可用。
     */
    public Mono<List<Long>> findExistingUploadFileIds(Pan123Credential credential,
                                                      long parentFileId, String apiFilename,
                                                      boolean containDir, Integer spaceType) {
        var target = parseTargetPath(apiFilename, containDir);
        Mono<Long> folderMono = target.folderSegments().isEmpty()
            ? Mono.just(parentFileId)
            : findFolderIdByPath(credential, parentFileId, target.folderSegments(), spaceType);
        return folderMono
            .map(Optional::of)
            .defaultIfEmpty(Optional.empty())
            .flatMap(folderId -> folderId.isEmpty()
                ? Mono.just(List.<Long>of())
                : listAllFilesInFolder(credential, folderId.get(), spaceType)
                    .filter(item -> item.type() == 0 && item.trashed() == 0
                        && target.filename().equals(item.filename()))
                    .map(FileItem::fileId)
                    .collectList());
    }

    private Mono<UploadedFile> recoverSingleUpload(Pan123Credential credential,
                                                   long parentFileId, String apiFilename,
                                                   boolean containDir, Integer spaceType,
                                                   String etag, long size,
                                                   Set<Long> excludedFileIds, Long duplicate,
                                                   int attempt) {
        var target = parseTargetPath(apiFilename, containDir);
        Mono<Long> folderMono = target.folderSegments().isEmpty()
            ? Mono.just(parentFileId)
            : resolveRecoveryFolder(credential, parentFileId, target.folderSegments(), spaceType,
                0);
        return folderMono.flatMap(folderId -> recoverInFolder(credential, folderId,
            target.filename(), spaceType, etag, size, excludedFileIds, duplicate, attempt));
    }

    /**
     * 新建目录在上传后可能短暂不出现在列表中：目录解析为空时同样按重试间隔重试，
     * 避免首次解析为空就放弃恢复；解析成功后由 recoverInFolder 复用同一目录 ID。
     */
    private Mono<Long> resolveRecoveryFolder(Pan123Credential credential, long parentFileId,
                                             List<String> segments, Integer spaceType,
                                             int attempt) {
        return findFolderIdByPath(credential, parentFileId, segments, spaceType)
            .switchIfEmpty(Mono.defer(() -> {
                if (attempt >= MAX_RECOVERY_ATTEMPTS) {
                    return Mono.empty();
                }
                return Mono.delay(Duration.ofMillis(RECOVERY_RETRY_DELAY_MS))
                    .then(Mono.defer(() -> resolveRecoveryFolder(credential, parentFileId,
                        segments, spaceType, attempt + 1)));
            }));
    }

    /**
     * 目录只解析一次，重试时仅重新分页查询该目录，避免每次重试都重新解析目录路径并全量翻页。
     * 发现本次新建（非排除集合）的匹配项立即短路返回，不再翻完后续分页；仅命中排除集合中的
     * 已有文件时继续等待重试周期，直到重试耗尽才回退返回该已有文件（preExisting=true）。
     */
    private Mono<UploadedFile> recoverInFolder(Pan123Credential credential, long folderId,
                                               String expectedFilename, Integer spaceType,
                                               String etag, long size,
                                               Set<Long> excludedFileIds, Long duplicate,
                                               int attempt) {
        boolean allowOverwriteFallback = duplicate != null && duplicate == DUPLICATE_OVERWRITE;
        var preExistingMatch = new AtomicReference<FileItem>();
        return listAllFilesInFolder(credential, folderId, spaceType)
            .filter(item -> item.type() == 0 && item.trashed() == 0
                && expectedFilename.equals(item.filename())
                && item.size() == size
                && matchesRecoveredEtag(item.etag(), etag))
            .<FileItem>handle((item, sink) -> {
                if (!excludedFileIds.contains(item.fileId())) {
                    sink.next(item);
                    return;
                }
                if (allowOverwriteFallback) {
                    preExistingMatch.compareAndSet(null, item);
                }
            })
            .next()
            .map(owned -> {
                log.info("已通过文件列表恢复上传文件，fileId={}, filename={}",
                    owned.fileId(), expectedFilename);
                return new UploadedFile(owned.fileId(), false);
            })
            .switchIfEmpty(Mono.defer(() -> {
                if (attempt >= MAX_RECOVERY_ATTEMPTS) {
                    var preExisting = preExistingMatch.get();
                    if (allowOverwriteFallback && preExisting != null) {
                        log.info("覆盖模式已通过文件列表恢复原地更新的已有文件，fileId={}, "
                            + "filename={}", preExisting.fileId(), expectedFilename);
                        return Mono.just(new UploadedFile(preExisting.fileId(), true));
                    }
                    return Mono.<UploadedFile>empty();
                }
                return Mono.delay(Duration.ofMillis(RECOVERY_RETRY_DELAY_MS))
                    .then(Mono.defer(() -> recoverInFolder(credential, folderId, expectedFilename,
                        spaceType, etag, size, excludedFileIds, duplicate, attempt + 1)));
            }));
    }

    private static TargetPath parseTargetPath(String apiFilename, boolean containDir) {
        var path = apiFilename == null ? "" : apiFilename.trim();
        while (path.startsWith("/")) {
            path = path.substring(1);
        }
        var slash = path.lastIndexOf('/');
        var folderSegments = new ArrayList<String>();
        var filename = path;
        if (containDir && slash > 0) {
            for (var segment : path.substring(0, slash).split("/")) {
                if (StringUtils.hasText(segment)) {
                    folderSegments.add(segment);
                }
            }
            filename = path.substring(slash + 1);
        }
        return new TargetPath(folderSegments, filename);
    }

    private record TargetPath(List<String> folderSegments, String filename) {
    }

    /**
     * 期望 etag 非空时要求列表项 etag 完全一致：列表响应缺少 etag 时不能仅凭文件名和大小
     * 认定是本次上传的文件，否则可能把目标目录中已有的同名文件误认为上传结果。
     */
    private static boolean matchesRecoveredEtag(String itemEtag, String expectedEtag) {
        if (StringUtils.hasText(expectedEtag)) {
            return StringUtils.hasText(itemEtag) && expectedEtag.equalsIgnoreCase(itemEtag);
        }
        return true;
    }

    public Mono<CreateUploadResult> createUpload(Pan123Credential credential, long parentFileId,
                                                 String apiFilename, boolean containDir,
                                                 Long duplicate, Integer spaceType, String etag,
                                                 long size) {
        var body = new LinkedHashMap<String, Object>();
        body.put("parentFileID", parentFileId);
        body.put("filename", apiFilename);
        body.put("etag", etag);
        body.put("size", size);
        if (duplicate != null) {
            body.put("duplicate", duplicate);
        }
        if (containDir) {
            body.put("containDir", true);
        }
        if (spaceType != null) {
            body.put("spaceType", spaceType);
        }
        return execute(credential, token -> client.postJson("/upload/v2/file/create", token, body))
            .map(response -> {
                requireSuccess(response, "创建上传任务");
                var data = response.data();
                if (data == null || !data.isObject() || !hasUploadTaskInfo(data)) {
                    // HTTP 200 但响应体为空/损坏/缺少任务字段时，远端可能已创建上传任务或秒传文件，
                    // 标记为结果未知以避免回退单步上传造成重复文件
                    throw new Pan123ApiException(-1, "123 云盘响应缺少上传任务信息",
                        response.traceId(), true);
                }
                var servers = new ArrayList<String>();
                var serverNodes = data.get("servers");
                if (serverNodes != null && serverNodes.isArray()) {
                    serverNodes.forEach(node -> servers.add(node.asText()));
                }
                return new CreateUploadResult(
                    data.path("reuse").asBoolean(false),
                    data.path("fileID").asLong(0L),
                    data.path("preuploadID").asText(""),
                    data.path("sliceSize").asLong(0L),
                    servers
                );
            });
    }

    private static boolean hasUploadTaskInfo(JsonNode data) {
        return data.hasNonNull("reuse") || data.hasNonNull("fileID")
            || data.hasNonNull("preuploadID") || data.hasNonNull("sliceSize");
    }

    public Mono<Void> uploadSlice(Pan123Credential credential, String server, String preuploadId,
                                  int sliceNo, byte[] data) {
        var base = Pan123Client.requireAllowedUploadBase(server);
        var url = base + "/upload/v2/file/slice";
        var sliceMd5 = DigestUtils.md5DigestAsHex(data);
        return execute(credential, token -> {
                var builder = new MultipartBodyBuilder();
                builder.part("preuploadID", preuploadId);
                builder.part("sliceNo", String.valueOf(sliceNo));
                builder.part("sliceMD5", sliceMd5);
                builder.part("slice", new ByteArrayResource(data))
                    .filename("slice_" + sliceNo)
                    .contentType(MediaType.APPLICATION_OCTET_STREAM);
                return client.postMultipart(url, token, builder);
            })
            .map(response -> requireSuccess(response, "上传分片 " + sliceNo))
            .then();
    }

    public Mono<CompleteUploadResult> completeUpload(Pan123Credential credential,
                                                     String preuploadId) {
        return completeUploadAttempt(credential, preuploadId, 0);
    }

    private Mono<CompleteUploadResult> completeUploadAttempt(Pan123Credential credential,
                                                             String preuploadId, int attempt) {
        var body = Map.<String, Object>of("preuploadID", preuploadId);
        return execute(credential, token -> client.postJson("/upload/v2/file/upload_complete", token, body))
            .flatMap(response -> {
                // 20103: 文件正在校验中，需要间隔 1 秒重试
                if (response.code() == 20103) {
                    return retryComplete(credential, preuploadId, attempt, response);
                }
                requireSuccess(response, "完成上传");
                var data = response.data();
                var completed = data != null && data.path("completed").asBoolean(false);
                var fileId = data == null ? 0L : data.path("fileID").asLong(0L);
                if (completed && fileId > 0) {
                    return Mono.just(new CompleteUploadResult(true, fileId));
                }
                return retryComplete(credential, preuploadId, attempt, response);
            })
            .onErrorResume(error -> {
                if (error instanceof IllegalStateException
                    || (error instanceof Pan123ApiException apiError
                        && apiError.isOutcomeUnknown())) {
                    log.warn("完成上传接口网络异常或结果未知，继续轮询校验结果: {}",
                        error.getMessage());
                    return retryCompleteAfterError(credential, preuploadId, attempt, error);
                }
                return Mono.error(error);
            });
    }

    private Mono<CompleteUploadResult> retryCompleteAfterError(Pan123Credential credential,
                                                               String preuploadId, int attempt,
                                                               Throwable error) {
        if (attempt >= MAX_COMPLETE_POLLS) {
            return Mono.error(new Pan123ApiException(-1,
                "等待 123 云盘文件校验超时: " + error.getMessage(), null));
        }
        return Mono.delay(Duration.ofSeconds(1))
            .then(completeUploadAttempt(credential, preuploadId, attempt + 1));
    }

    private Mono<CompleteUploadResult> retryComplete(Pan123Credential credential,
                                                     String preuploadId, int attempt,
                                                     Pan123Response lastResponse) {
        if (attempt >= MAX_COMPLETE_POLLS) {
            return Mono.error(new Pan123ApiException(-1,
                "等待 123 云盘文件校验超时: " + lastResponse.message(), lastResponse.traceId()));
        }
        return Mono.delay(Duration.ofSeconds(1))
            .then(completeUploadAttempt(credential, preuploadId, attempt + 1));
    }

    // ---------------------------------------------------------------- direct link

    public Mono<String> getDirectLinkUrl(Pan123Credential credential, long fileId,
                                         Pan123Properties.DirectLinkMode mode) {
        var resolvedMode = mode == null ? Pan123Properties.DirectLinkMode.shortLink : mode;
        return fetchDirectLinkUrl(credential, fileId)
            .map(apiDirectUrl -> switch (resolvedMode) {
                case shortLink -> DirectLinkUtils.tryShortLink(apiDirectUrl, fileId)
                    .orElseGet(() -> {
                        log.warn("123 云盘返回的直链不是标准 CDN 地址，无法生成短链，回退为长链，"
                            + "fileId={}", fileId);
                        return DirectLinkUtils.longLink(apiDirectUrl);
                    });
                case longLink -> DirectLinkUtils.longLink(apiDirectUrl);
            });
    }

    /**
     * 获取直链；失败时回收本次上传产生的文件并返回原始直链错误。
     */
    public Mono<String> getDirectLinkUrlOrTrash(Pan123Credential credential, long fileId,
                                                Pan123Properties.DirectLinkMode mode) {
        return getDirectLinkUrl(credential, fileId, mode)
            .onErrorResume(error -> trash(credential, List.of(fileId))
                .onErrorResume(trashError -> {
                    log.warn("回收获取直链失败的 123 云盘文件失败，fileId={}, reason={}",
                        fileId, describeError(trashError));
                    return Mono.empty();
                })
                .then(Mono.error(error)));
    }

    /**
     * 将异常格式化为日志描述：123 云盘业务异常带 code 与 traceId。
     */
    static String describeError(Throwable error) {
        if (error instanceof Pan123ApiException apiError) {
            var message = StringUtils.hasText(apiError.getMessage())
                ? apiError.getMessage() : "123 云盘接口调用失败";
            return "code=" + apiError.getCode()
                + (StringUtils.hasText(apiError.getTraceId())
                    ? ", traceId=" + apiError.getTraceId() : "")
                + ", message=" + message;
        }
        var name = error.getClass().getSimpleName();
        return StringUtils.hasText(error.getMessage())
            ? name + ": " + error.getMessage() : name;
    }

    private Mono<String> fetchDirectLinkUrl(Pan123Credential credential, long fileId) {
        var query = Map.of("fileID", String.valueOf(fileId));
        return execute(credential, token -> client.get("/api/v1/direct-link/url", token, query))
            .map(response -> {
                if (!response.success()) {
                    throw new Pan123ApiException(response.code(),
                        "获取 123 云盘直链失败: " + response.message()
                            + "。请确认账号已开通开发者权益包与直链空间，且上传目录位于已启用直链空间的文件夹内"
                            + "（123 云盘根目录不支持启用直链空间，根目录文件夹 ID 不能为 0）",
                        response.traceId());
                }
                var data = response.data();
                var url = data == null ? "" : data.path("url").asText("");
                if (!StringUtils.hasText(url)) {
                    throw new Pan123ApiException(-1,
                        "123 云盘直链响应缺少 url。请确认已开启直链空间，且上传目录不在 123 云盘根目录"
                            + "（根目录不支持启用直链空间）", response.traceId());
                }
                return url;
            });
    }

    // ---------------------------------------------------------------- delete / list

    public Mono<Void> trash(Pan123Credential credential, List<Long> fileIds) {
        var body = Map.<String, Object>of("fileIDs", fileIds);
        return execute(credential, token -> client.postJson("/api/v1/file/trash", token, body))
            .flatMap(response -> {
                if (response.success() || isFileNotFound(response)) {
                    return Mono.empty();
                }
                return Mono.error(new Pan123ApiException(response.code(),
                    "删除文件失败: " + response.message(), response.traceId()));
            });
    }

    private static boolean isFileNotFound(Pan123Response response) {
        return response.code() == 5066
            || (response.message() != null && response.message().contains("不存在"));
    }

    public Mono<FileListResult> listFiles(Pan123Credential credential, long parentFileId,
                                          int limit, Long lastFileId, String searchData) {
        return listFiles(credential, parentFileId, limit, lastFileId, searchData, null);
    }

    public Mono<FileListResult> listFiles(Pan123Credential credential, long parentFileId,
                                          int limit, Long lastFileId, String searchData,
                                          Integer spaceType) {
        var query = new LinkedHashMap<String, String>();
        query.put("parentFileId", String.valueOf(parentFileId));
        query.put("limit", String.valueOf(Math.max(1, Math.min(100, limit))));
        if (lastFileId != null) {
            query.put("lastFileId", String.valueOf(lastFileId));
        }
        if (StringUtils.hasText(searchData)) {
            query.put("searchData", searchData);
        }
        if (spaceType != null) {
            query.put("spaceType", String.valueOf(spaceType));
        }
        return execute(credential, token -> client.get("/api/v2/file/list", token, query))
            .map(response -> {
                requireSuccess(response, "获取文件列表");
                var data = response.data();
                var items = new ArrayList<FileItem>();
                long nextLastFileId = -1L;
                if (data != null) {
                    nextLastFileId = data.path("lastFileId").asLong(-1L);
                    var fileList = data.get("fileList");
                    if (fileList != null && fileList.isArray()) {
                        for (JsonNode node : fileList) {
                            items.add(parseFileItem(node));
                        }
                    }
                }
                return new FileListResult(nextLastFileId, items);
            });
    }

    static FileItem parseFileItem(JsonNode node) {
        return new FileItem(
            node.path("fileId").asLong(0L),
            node.path("filename").asText(""),
            node.path("type").asInt(0),
            node.path("size").asLong(0L),
            node.path("etag").asText(""),
            node.path("trashed").asInt(0),
            node.path("parentFileId").asLong(0L)
        );
    }

    public Flux<FileItem> listAllFiles(Pan123Credential credential, long parentFileId) {
        return listAllFiles(credential, parentFileId, null);
    }

    public Flux<FileItem> listAllFiles(Pan123Credential credential, long parentFileId,
                                       Integer spaceType) {
        return listAllFilesInFolder(credential, parentFileId, spaceType);
    }

    /**
     * 全量分页列出指定目录内容；结果由调用方做精确匹配。
     *
     * <p>不使用 {@code searchData}：实测 123 云盘该参数为全盘搜索且结果不按 parentFileId
     * 过滤，还会漏掉刚上传的文件，无法用于目录内查找。
     */
    private Flux<FileItem> listAllFilesInFolder(Pan123Credential credential, long parentFileId,
                                                Integer spaceType) {
        return listFiles(credential, parentFileId, 100, null, null, spaceType)
            .expand(result -> result.lastFileId() == -1L
                ? Mono.empty()
                : listFiles(credential, parentFileId, 100, result.lastFileId(), null,
                    spaceType))
            .flatMapIterable(FileListResult::fileList);
    }

    /**
     * 按路径分段查找文件夹 ID，找不到返回空。
     */
    public Mono<Long> findFolderIdByPath(Pan123Credential credential, long rootFolderId,
                                         List<String> segments) {
        return findFolderIdByPath(credential, rootFolderId, segments, null);
    }

    public Mono<Long> findFolderIdByPath(Pan123Credential credential, long rootFolderId,
                                         List<String> segments, Integer spaceType) {
        Mono<Long> current = Mono.just(rootFolderId);
        for (var segment : segments) {
            current = current.flatMap(parentId -> listAllFilesInFolder(credential, parentId,
                    spaceType)
                .filter(item -> item.type() == 1 && item.trashed() == 0
                    && segment.equals(item.filename()))
                .next()
                .map(FileItem::fileId));
        }
        return current;
    }

    public Mono<FileItem> findFileInFolder(Pan123Credential credential, long folderId,
                                           String filename) {
        return findFileInFolder(credential, folderId, filename, null);
    }

    public Mono<FileItem> findFileInFolder(Pan123Credential credential, long folderId,
                                           String filename, Integer spaceType) {
        return listAllFilesInFolder(credential, folderId, spaceType)
            .filter(item -> item.type() == 0 && item.trashed() == 0
                && filename.equals(item.filename()))
            .next();
    }

    private record CachedUploadDomain(String domain, Instant expiresAt) {
        boolean isValid() {
            return Instant.now().isBefore(expiresAt);
        }
    }

    // ---------------------------------------------------------------- records

    public record FileItem(long fileId, String filename, int type, long size, String etag,
                           int trashed, long parentFileId) {
    }

    public record FileListResult(long lastFileId, List<FileItem> fileList) {
    }

    public record SingleUploadResult(long fileId, boolean completed, boolean preExisting) {

        public SingleUploadResult(long fileId, boolean completed) {
            this(fileId, completed, false);
        }
    }

    /**
     * 上传结果文件：{@code preExisting=true} 表示结果来自上传前已存在的同名文件（仅覆盖模式
     * 原地更新兜底恢复时可能为 true），后续失败不得回收该文件。
     */
    public record UploadedFile(long fileId, boolean preExisting) {
    }

    public record CreateUploadResult(boolean reuse, long fileId, String preuploadId,
                                     long sliceSize, List<String> servers, boolean recovered,
                                     boolean preExisting) {

        public CreateUploadResult(boolean reuse, long fileId, String preuploadId, long sliceSize,
                                  List<String> servers) {
            this(reuse, fileId, preuploadId, sliceSize, servers, false, false);
        }

        public CreateUploadResult(boolean reuse, long fileId, String preuploadId, long sliceSize,
                                  List<String> servers, boolean recovered) {
            this(reuse, fileId, preuploadId, sliceSize, servers, recovered, false);
        }
    }

    public record CompleteUploadResult(boolean completed, long fileId) {
    }
}