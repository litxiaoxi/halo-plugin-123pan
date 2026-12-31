package cn.litx.pan123;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.util.StringUtils;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import reactor.util.retry.Retry;

/**
 * 真实附件上传与策略校验共用的上传流水线：
 * 先记录目标目录已有同名文件，再创建上传任务探测秒传，未命中沿用该任务上传分片并完成；
 * 创建任务被拒绝或请求未发出时，小文件回退单步上传；请求结果未知（超时、响应丢失、
 * 网关 5xx、响应损坏）时先按文件列表恢复，恢复时排除上传前已存在的同名文件，
 * 不能确定是否已创建文件时不重复上传。
 */
final class Pan123UploadPipeline {

    private static final Logger log = LoggerFactory.getLogger(Pan123UploadPipeline.class);

    private static final int MAX_SLICE_RETRIES = 3;
    private static final Duration SLICE_RETRY_MIN_BACKOFF = Duration.ofMillis(500);
    private static final long MAX_SLICE_SIZE = 1024L * 1024 * 1024;

    private Pan123UploadPipeline() {
    }

    /**
     * 一次上传目标相关参数，避免在创建任务 / 分片完成 / 单步上传之间重复搬运。
     */
    record Target(long rootFolderId, String apiFilename, boolean containDir, Long duplicate,
                  Integer spaceType, String finalFileName) {
    }

    /**
     * 待上传内容来源：分片读取与单步上传。
     */
    interface Content {

        byte[] readSlice(long sliceSize, int index) throws IOException;

        Mono<Pan123Service.UploadedFile> uploadSingle(Pan123Service service,
                                                      Pan123Credential credential,
                                                      String uploadBase, Target target,
                                                      String md5, long size,
                                                      Optional<Set<Long>> existingFiles);
    }

    static Content fileContent(Path path) {
        return new FileContent(path);
    }

    static Content bytesContent(byte[] content) {
        return new BytesContent(content);
    }

    /**
     * 上传流水线。{@code existingFiles} 为上传前目标目录中已存在的同名文件 ID 快照：
     * 调用方在已知最终文件名无同名文件时传 {@code Optional.of(Set.of())}（避免重复列举目录）；
     * 覆盖模式等无法预先确定时传 {@link #snapshotExistingFiles} 的查询结果。
     */
    static Mono<Pan123Service.UploadedFile> upload(Pan123Service service,
                                                   Pan123Credential credential, Target target,
                                                   Content content, String md5, long size,
                                                   boolean smallFile,
                                                   Optional<Set<Long>> existingFiles) {
        return createUploadOrEmpty(service, credential, target, md5, size, smallFile, existingFiles)
            .flatMap(created -> completeCreatedUpload(service, credential, content, created,
                smallFile, size, target, md5, existingFiles))
            .switchIfEmpty(Mono.defer(() -> {
                // 单步上传回退只允许小文件，在此统一兜底，避免任何上游分支遗漏 smallFile 判断
                if (!smallFile) {
                    return Mono.<Pan123Service.UploadedFile>error(new IllegalStateException(
                        "123 云盘上传任务响应缺少必要信息"));
                }
                return uploadSingle(service, credential, content, target, md5, size,
                    existingFiles);
            }))
            .map(uploaded -> resolveOwnership(uploaded, existingFiles, target));
    }

    /**
     * 统一判定上传结果的归属：除恢复路径显式标记的 preExisting 外，成功路径返回的 fileId
     * 也可能命中上传前快照（覆盖模式原地更新保留原 fileID）；覆盖模式下快照不可用
     * （{@code existingFiles} 为空 Optional）时无法确认，同样按已有文件处理，避免直链失败
     * 时误回收用户上传前就存在的文件。
     */
    private static Pan123Service.UploadedFile resolveOwnership(
            Pan123Service.UploadedFile uploaded, Optional<Set<Long>> existingFiles,
            Target target) {
        boolean preExisting = Pan123Service.isPreExistingResult(uploaded.preExisting(),
            uploaded.fileId(), existingFiles, target.duplicate());
        if (!preExisting || uploaded.preExisting()) {
            return uploaded;
        }
        return new Pan123Service.UploadedFile(uploaded.fileId(), true);
    }

    /**
     * 上传前记录目标目录中已存在的同名文件 ID（返回空 Optional 表示查询失败或目标目录
     * 尚未就绪，快照不可用）。结果未知时按文件列表恢复会排除这些 ID，避免把上传前已存在
     * 的文件误认为本次上传结果；快照不可用时取消恢复，覆盖模式下后续也按已有文件处理。
     */
    static Mono<Optional<Set<Long>>> snapshotExistingFiles(Pan123Service service,
                                                           Pan123Credential credential,
                                                           Target target) {
        return service.findExistingUploadFileIds(credential, target.rootFolderId(),
                target.apiFilename(), target.containDir(), target.spaceType())
            .map(ids -> Optional.of(Set.copyOf(ids)))
            .onErrorResume(error -> {
                log.warn("查询目标目录已有文件失败，创建结果未知时将无法安全恢复: {}",
                    Pan123Service.describeError(error));
                return Mono.just(Optional.empty());
            })
            .defaultIfEmpty(Optional.empty());
    }

    /**
     * 创建上传任务；返回空表示小文件可安全回退单步上传。
     *
     * <p>请求结果未知（超时、连接中断、网关 5xx/408 空响应或非 JSON 响应、5xx/408 JSON 响应、
     * 2xx 响应体损坏）意味着远端可能已创建文件或秒传命中，不能直接重传，先按目标目录 +
     * 文件名 + 大小 + etag 从文件列表恢复（排除上传前已存在的同名文件，覆盖模式允许命中
     * 原地更新的已有文件并标记 preExisting）；恢复不到才报错。只有 123 云盘明确返回
     * 业务错误或请求确定未发出时，小文件才回退单步上传。
     */
    private static Mono<Pan123Service.CreateUploadResult> createUploadOrEmpty(
            Pan123Service service, Pan123Credential credential, Target target, String md5,
            long size, boolean smallFile, Optional<Set<Long>> existingFiles) {
        return service.createUpload(credential, target.rootFolderId(), target.apiFilename(),
                target.containDir(), target.duplicate(), target.spaceType(), md5, size)
            .onErrorResume(error -> {
                if (Pan123Client.isUnknownOutcome(error)) {
                    if (existingFiles.isEmpty()) {
                        log.warn("123 云盘创建上传任务结果未知，但无法确认上传前目标目录状态，"
                            + "放弃恢复以避免误用已有文件: {}", Pan123Service.describeError(error));
                        return Mono.error(error);
                    }
                    log.warn("123 云盘创建上传任务结果未知，尝试按文件列表恢复: {}",
                        Pan123Service.describeError(error));
                    return recoverExistingFile(service, credential, target, md5, size,
                            existingFiles.get())
                        // 恢复的文件不是秒传命中，标记 recovered=true，直接作为上传结果
                        .map(recovered -> new Pan123Service.CreateUploadResult(false,
                            recovered.fileId(), "", 0L, List.of(), true,
                            recovered.preExisting()))
                        .onErrorResume(recoverError -> {
                            log.warn("恢复创建上传任务结果失败: {}",
                                Pan123Service.describeError(recoverError));
                            return Mono.empty();
                        })
                        .switchIfEmpty(Mono.defer(() -> Mono.error(error)));
                }
                if (smallFile && isSafeToFallback(error)) {
                    log.warn("123 云盘创建上传任务失败，回退单步上传: {}",
                        Pan123Service.describeError(error));
                    return Mono.empty();
                }
                return Mono.error(error);
            });
    }

    /**
     * 按文件列表恢复上传结果，恢复策略（排除上传前已有文件、覆盖模式原地更新兜底）统一由
     * {@link Pan123Service#recoverUploadedFile} 实现。
     */
    private static Mono<Pan123Service.UploadedFile> recoverExistingFile(
            Pan123Service service, Pan123Credential credential, Target target, String md5,
            long size, Set<Long> excludedFileIds) {
        return service.recoverUploadedFile(credential, target.rootFolderId(),
            target.apiFilename(), target.containDir(), target.spaceType(), md5, size,
            excludedFileIds, target.duplicate());
    }

    /**
     * 仅明确拒绝创建任务（业务错误且非凭据/限流问题）或请求确定未发出时，小文件才回退单步上传。
     * 结果未知、凭据错误、限流耗尽等已由其他分支处理，重试单步上传只会重复失败或加剧限流。
     */
    private static boolean isSafeToFallback(Throwable error) {
        if (error instanceof Pan123RequestNotSentException) {
            return true;
        }
        if (error instanceof Pan123ApiException apiError) {
            if (apiError.isOutcomeUnknown()) {
                return false;
            }
            var code = apiError.getCode();
            return code != 429 && code != 401 && code != 40140116 && code != 1;
        }
        return false;
    }

    private static Mono<Pan123Service.UploadedFile> completeCreatedUpload(
            Pan123Service service, Pan123Credential credential, Content content,
            Pan123Service.CreateUploadResult created, boolean smallFile, long size,
            Target target, String md5, Optional<Set<Long>> existingFiles) {
        // 按文件列表恢复得到的目标文件，直接作为上传结果
        if (created.recovered()) {
            if (created.fileId() > 0) {
                return Mono.just(new Pan123Service.UploadedFile(created.fileId(),
                    created.preExisting()));
            }
            return Mono.error(new IllegalStateException("恢复上传文件失败: 缺少 fileID"));
        }
        if (created.reuse()) {
            if (created.fileId() > 0) {
                // 秒传得到的是目标目录下的独立 fileID，直链失败时可安全回收。
                return Mono.just(new Pan123Service.UploadedFile(created.fileId(), false));
            }
            // 秒传命中但响应缺少 fileID：服务端可能已创建独立文件，只能恢复，不能回退
            // 单步上传重复上传整份内容
            log.warn("123 云盘秒传响应缺少 fileID，尝试按文件列表恢复");
            if (existingFiles.isEmpty()) {
                return Mono.error(new IllegalStateException("123 云盘秒传响应缺少 fileID"));
            }
            return recoverExistingFile(service, credential, target, md5, size,
                    existingFiles.get())
                .switchIfEmpty(Mono.error(
                    new IllegalStateException("123 云盘秒传响应缺少 fileID")));
        }
        // 非秒传响应中的 fileID 不代表上传已完成，必须继续上传分片并完成
        long sliceSize = created.sliceSize();
        if (!StringUtils.hasText(created.preuploadId()) || sliceSize <= 0
            || sliceSize > MAX_SLICE_SIZE) {
            if (smallFile) {
                log.warn("123 云盘上传任务响应缺少分片信息，回退单步上传，preuploadID={}, sliceSize={}",
                    created.preuploadId(), sliceSize);
                return Mono.empty();
            }
            return Mono.error(new IllegalStateException("123 云盘上传任务响应缺少分片信息"));
        }
        long totalSlicesLong = (size - 1) / sliceSize + 1;
        if (totalSlicesLong <= 0 || totalSlicesLong > Integer.MAX_VALUE) {
            return Mono.error(new IllegalStateException("123 云盘上传任务响应分片参数不合法"));
        }
        int totalSlices = (int) totalSlicesLong;
        Mono<Pan123Service.CompleteUploadResult> completed =
            resolveUploadServer(service, credential, created)
                .flatMap(server -> Flux.range(1, totalSlices)
                    .concatMap(sliceNo -> Mono.fromCallable(
                            () -> content.readSlice(sliceSize, sliceNo - 1))
                        .subscribeOn(Schedulers.boundedElastic())
                        .flatMap(bytes -> service.uploadSlice(credential, server,
                            created.preuploadId(), sliceNo, bytes))
                        .retryWhen(Retry.backoff(MAX_SLICE_RETRIES, SLICE_RETRY_MIN_BACKOFF)
                            .filter(Pan123UploadPipeline::isRetryableSliceError)
                            .doBeforeRetry(signal -> log.warn(
                                "Retrying slice {} of preupload {} (retry {}): {}", sliceNo,
                                created.preuploadId(), signal.totalRetries() + 1,
                                Pan123Service.describeError(signal.failure())))))
                    .then(service.completeUpload(credential, created.preuploadId())));
        return completed.map(result -> new Pan123Service.UploadedFile(result.fileId(), false));
    }

    /**
     * 创建任务响应里的 servers 均不在白名单时，通过上传域名接口获取可用域名继续同一上传任务，
     * 避免丢弃已创建的 preuploadID 或直接失败。
     */
    private static Mono<String> resolveUploadServer(Pan123Service service,
                                                    Pan123Credential credential,
                                                    Pan123Service.CreateUploadResult created) {
        var allowed = Pan123Client.pickAllowedUploadBase(created.servers());
        if (allowed.isPresent()) {
            return Mono.just(allowed.get());
        }
        log.warn("123 云盘上传任务响应未包含可用的 HTTPS 上传域名，改用上传域名接口获取，"
            + "preuploadID={}", created.preuploadId());
        return service.getUploadDomain(credential);
    }

    private static Mono<Pan123Service.UploadedFile> uploadSingle(Pan123Service service,
                                                                 Pan123Credential credential,
                                                                 Content content, Target target,
                                                                 String md5, long size,
                                                                 Optional<Set<Long>> existingFiles) {
        return service.getUploadDomain(credential)
            .flatMap(domain -> content.uploadSingle(service, credential, domain, target, md5,
                size, existingFiles));
    }

    static boolean isRetryableSliceError(Throwable throwable) {
        if (throwable instanceof Pan123RequestNotSentException
            || throwable instanceof Pan123OutcomeUnknownException) {
            return true;
        }
        return throwable instanceof Pan123ApiException e && e.getCode() == -1;
    }

    private record FileContent(Path path) implements Content {

        @Override
        public byte[] readSlice(long sliceSize, int index) throws IOException {
            return SliceUtils.readSlice(path, sliceSize, index);
        }

        @Override
        public Mono<Pan123Service.UploadedFile> uploadSingle(Pan123Service service,
                                                             Pan123Credential credential,
                                                             String uploadBase, Target target,
                                                             String md5, long size,
                                                             Optional<Set<Long>> existingFiles) {
            return service.singleUpload(credential, uploadBase, target.rootFolderId(),
                target.apiFilename(), target.containDir(), target.duplicate(),
                target.spaceType(), path, target.finalFileName(), md5, size, existingFiles);
        }
    }

    private record BytesContent(byte[] content) implements Content {

        @Override
        public byte[] readSlice(long sliceSize, int index) {
            long offset = index * sliceSize;
            int length = (int) Math.min(sliceSize, content.length - offset);
            return Arrays.copyOfRange(content, (int) offset, (int) offset + length);
        }

        @Override
        public Mono<Pan123Service.UploadedFile> uploadSingle(Pan123Service service,
                                                             Pan123Credential credential,
                                                             String uploadBase, Target target,
                                                             String md5, long size,
                                                             Optional<Set<Long>> existingFiles) {
            return service.singleUploadBytes(credential, uploadBase, target.rootFolderId(),
                target.apiFilename(), target.containDir(), target.duplicate(),
                target.spaceType(), content, target.finalFileName(), md5, size,
                existingFiles);
        }
    }
}
