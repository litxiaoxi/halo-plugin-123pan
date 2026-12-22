package cn.litx.pan123;

import com.fasterxml.jackson.databind.JsonNode;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.io.ByteArrayResource;
import org.springframework.core.io.FileSystemResource;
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
    private static final long DUPLICATE_OVERWRITE = 2L;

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
            .flatMap(token -> request.apply(token)
                .flatMap(response -> handle(credential, request, response, token, refreshed,
                    rateRetries)));
    }

    private Mono<Pan123Response> handle(Pan123Credential credential,
                                        Function<String, Mono<Pan123Response>> request,
                                        Pan123Response response, String usedToken,
                                        boolean refreshed, int rateRetries) {
        if (response.tokenInvalid() && !refreshed) {
            return tokenManager.refreshToken(credential, usedToken)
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
                operation + "失败: " + response.message(), response.traceId());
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

    /**
     * 上传前按 SHA1 探测秒传。未命中或探测失败都返回未命中，由调用方继续正常上传。
     * 秒传只发生在 Halo 服务端到 123 云盘这一段：浏览器上传到 Halo 的文件流仍会完整落地后
     * 才能计算 SHA1，无法跳过浏览器到 Halo 的传输。
     */
    public Mono<ReuseResult> tryReuse(Pan123Credential credential, long parentFileId,
                                      String apiFilename, boolean containDir, Long duplicate,
                                      Integer spaceType, String sha1, long size) {
        var body = new LinkedHashMap<String, Object>();
        body.put("parentFileID", parentFileId);
        body.put("filename", apiFilename);
        body.put("sha1", sha1);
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
        return execute(credential,
            token -> client.postJson("/upload/v2/file/sha1_reuse", token, body))
            .map(response -> {
                if (!response.success()) {
                    log.warn("123 云盘秒传探测未成功，回退正常上传，code={}, traceId={}",
                        response.code(), response.traceId());
                    return ReuseResult.MISS;
                }
                var data = response.data();
                long fileId = data == null ? 0L : data.path("fileID").asLong(0L);
                boolean reuse = data != null && data.path("reuse").asBoolean(false);
                return reuse && fileId > 0 ? new ReuseResult(true, fileId) : ReuseResult.MISS;
            })
            .onErrorResume(error -> {
                if (error instanceof Pan123ApiException apiError) {
                    log.warn("123 云盘秒传探测失败，回退正常上传，code={}, traceId={}",
                        apiError.getCode(), apiError.getTraceId());
                } else {
                    log.warn("123 云盘秒传探测失败，回退正常上传: {}",
                        error.getClass().getSimpleName());
                }
                return Mono.just(ReuseResult.MISS);
            });
    }

    public Mono<SingleUploadResult> singleUpload(Pan123Credential credential, String uploadBase,
                                                 long parentFileId, String apiFilename,
                                                 boolean containDir, Long duplicate,
                                                 Integer spaceType, Path file,
                                                 String filePartName, String etag, long size) {
        return singleUploadAttempt(credential, uploadBase, parentFileId, apiFilename, containDir,
            duplicate, spaceType, file, filePartName, etag, size, true);
    }

    private Mono<SingleUploadResult> singleUploadAttempt(Pan123Credential credential,
                                                         String uploadBase, long parentFileId,
                                                         String apiFilename, boolean containDir,
                                                         Long duplicate, Integer spaceType,
                                                         Path file, String filePartName,
                                                         String etag, long size,
                                                         boolean allowRetry) {
        var base = Pan123Client.requireAllowedUploadBase(uploadBase);
        var url = base + "/upload/v2/file/single/create";
        return execute(credential, token -> {
                var builder = new MultipartBodyBuilder();
                builder.part("file", new FileSystemResource(file))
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
                containDir, spaceType, etag, size, response))
            .onErrorResume(error -> {
                if (!(error instanceof IllegalStateException) || !allowRetry) {
                    return Mono.error(error);
                }
                log.warn("123 云盘单步上传连接异常，尝试通过文件列表恢复或重试: {}",
                    error.getMessage());
                return recoverSingleUpload(credential, parentFileId, apiFilename, containDir,
                    spaceType, etag, size, 0)
                    .onErrorResume(recoverError -> {
                        log.warn("单步上传后恢复查询文件失败: {}", recoverError.getMessage());
                        return Mono.empty();
                    })
                    .switchIfEmpty(Mono.delay(Duration.ofMillis(300))
                        // 首次请求可能已在远端创建同名文件，仅响应丢失；重试必须用覆盖，
                        // 沿用 duplicate=1 或省略参数会被服务端改名为 name(1).ext 造成重复文件
                        .then(Mono.defer(() -> singleUploadAttempt(credential, uploadBase,
                            parentFileId, apiFilename, containDir, DUPLICATE_OVERWRITE,
                            spaceType, file, filePartName, etag, size, false))));
            });
    }

    private Mono<SingleUploadResult> handleSingleUploadResponse(Pan123Credential credential,
                                                               long parentFileId,
                                                               String apiFilename,
                                                               boolean containDir,
                                                               Integer spaceType, String etag,
                                                               long size,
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
        return recoverSingleUpload(credential, parentFileId, apiFilename, containDir, spaceType,
            etag, size, 0)
            .onErrorResume(recoverError -> {
                log.warn("单步上传后恢复查询文件失败: {}", recoverError.getMessage());
                return Mono.empty();
            })
            .switchIfEmpty(Mono.defer(() -> {
                if (fileId > 0) {
                    log.warn("未能恢复单步上传文件，回收响应中的 fileId={}", fileId);
                    return trash(credential, List.of(fileId))
                        .onErrorResume(error -> {
                            log.warn("回收未完成的单步上传文件失败，fileId={}: {}", fileId,
                                error.getMessage());
                            return Mono.empty();
                        })
                        .then(Mono.error(new Pan123ApiException(-1,
                            "123 云盘单步上传未完成", response.traceId())));
                }
                return Mono.error(new Pan123ApiException(-1, "123 云盘单步上传未完成",
                    response.traceId()));
            }));
    }

    private Mono<SingleUploadResult> recoverSingleUpload(Pan123Credential credential,
                                                         long parentFileId, String apiFilename,
                                                         boolean containDir, Integer spaceType,
                                                         String etag, long size, int attempt) {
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
        var expectedFilename = filename;
        Mono<Long> folderMono = folderSegments.isEmpty()
            ? Mono.just(parentFileId)
            : findFolderIdByPath(credential, parentFileId, folderSegments, spaceType);
        return folderMono
            .flatMap(folderId -> listAllFilesInFolder(credential, folderId, spaceType)
                .filter(item -> item.type() == 0 && item.trashed() == 0
                    && expectedFilename.equals(item.filename())
                    && item.size() == size
                    && (!StringUtils.hasText(item.etag()) || !StringUtils.hasText(etag)
                        || etag.equalsIgnoreCase(item.etag())))
                .next()
                .map(item -> {
                    log.info("已通过文件列表恢复单步上传文件，fileId={}, filename={}",
                        item.fileId(), expectedFilename);
                    return new SingleUploadResult(item.fileId(), true);
                }))
            .switchIfEmpty(Mono.defer(() -> {
                if (attempt >= MAX_RECOVERY_ATTEMPTS) {
                    return Mono.<SingleUploadResult>empty();
                }
                return Mono.delay(Duration.ofMillis(RECOVERY_RETRY_DELAY_MS))
                    .then(Mono.defer(() -> recoverSingleUpload(credential, parentFileId,
                        apiFilename, containDir, spaceType, etag, size, attempt + 1)));
            }));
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
                if (data == null || data.isNull()) {
                    throw new Pan123ApiException(-1, "123 云盘响应缺少上传任务信息",
                        response.traceId());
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
                if (error instanceof IllegalStateException) {
                    log.warn("完成上传接口网络异常，继续轮询校验结果: {}", error.getMessage());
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

    public record ReuseResult(boolean reused, long fileId) {
        static final ReuseResult MISS = new ReuseResult(false, 0L);
    }

    public record SingleUploadResult(long fileId, boolean completed) {
    }

    public record CreateUploadResult(boolean reuse, long fileId, String preuploadId,
                                     long sliceSize, List<String> servers) {
    }

    public record CompleteUploadResult(boolean completed, long fileId) {
    }
}