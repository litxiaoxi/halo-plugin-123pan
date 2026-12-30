package cn.litx.pan123;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.util.StringUtils;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import reactor.util.retry.Retry;

/**
 * 真实附件上传与策略校验共用的上传流水线：
 * 先创建上传任务探测秒传，未命中沿用该任务上传分片并完成；创建任务被拒绝或请求未发出时，
 * 小文件回退单步上传；请求结果未知（超时、响应丢失、网关 5xx）时先按文件列表恢复，
 * 不能确定是否已创建文件时不重复上传。
 */
final class Pan123UploadPipeline {

    private static final Logger log = LoggerFactory.getLogger(Pan123UploadPipeline.class);

    private static final int MAX_SLICE_RETRIES = 3;
    private static final Duration SLICE_RETRY_MIN_BACKOFF = Duration.ofMillis(500);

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

        Mono<Long> uploadSingle(Pan123Service service, Pan123Credential credential,
                                String uploadBase, Target target, String md5, long size);
    }

    static Content fileContent(Path path) {
        return new FileContent(path);
    }

    static Content bytesContent(byte[] content) {
        return new BytesContent(content);
    }

    static Mono<Long> upload(Pan123Service service, Pan123Credential credential, Target target,
                             Content content, String md5, long size, boolean smallFile) {
        return createUploadOrEmpty(service, credential, target, md5, size, smallFile)
            .flatMap(created -> completeCreatedUpload(service, credential, content, created,
                smallFile, size))
            .switchIfEmpty(Mono.defer(() -> uploadSingle(service, credential, content, target,
                md5, size)));
    }

    /**
     * 创建上传任务；返回空表示小文件可安全回退单步上传。
     *
     * <p>请求结果未知（超时、连接中断、网关 5xx 空响应/非 JSON 响应）意味着远端可能已创建
     * 文件或秒传命中，不能直接重传，先按目标目录 + 文件名 + 大小 + etag 从文件列表恢复；
     * 恢复不到才报错。只有 123 云盘明确返回业务错误或请求确定未发出时，小文件才回退单步上传。
     */
    private static Mono<Pan123Service.CreateUploadResult> createUploadOrEmpty(
            Pan123Service service, Pan123Credential credential, Target target, String md5,
            long size, boolean smallFile) {
        return service.createUpload(credential, target.rootFolderId(), target.apiFilename(),
                target.containDir(), target.duplicate(), target.spaceType(), md5, size)
            .onErrorResume(error -> {
                if (isUnknownOutcome(error)) {
                    log.warn("123 云盘创建上传任务结果未知，尝试按文件列表恢复: {}",
                        Pan123Service.describeError(error));
                    return service.recoverUploadedFileId(credential, target.rootFolderId(),
                            target.apiFilename(), target.containDir(), target.spaceType(),
                            md5, size)
                        // 恢复的文件不是秒传命中，单独保持 reuse=false，仅携带 fileId
                        .map(fileId -> new Pan123Service.CreateUploadResult(false, fileId, "",
                            0L, List.of()))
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

    private static boolean isUnknownOutcome(Throwable error) {
        if (error instanceof Pan123RequestNotSentException) {
            return false;
        }
        if (error instanceof Pan123ApiException apiError) {
            return apiError.isOutcomeUnknown();
        }
        return error instanceof IllegalStateException;
    }

    private static boolean isSafeToFallback(Throwable error) {
        return error instanceof Pan123RequestNotSentException
            || error instanceof Pan123ApiException;
    }

    private static Mono<Long> completeCreatedUpload(Pan123Service service,
                                                    Pan123Credential credential,
                                                    Content content,
                                                    Pan123Service.CreateUploadResult created,
                                                    boolean smallFile, long size) {
        // fileId>0 表示已经得到目标文件：秒传命中或按文件列表恢复的结果。
        if (created.fileId() > 0) {
            // 秒传与恢复得到的都是目标目录下的独立 fileID，直链失败时可安全回收。
            return Mono.just(created.fileId());
        }
        if (created.reuse()) {
            if (smallFile) {
                log.warn("123 云盘秒传响应缺少 fileID，回退单步上传");
                return Mono.empty();
            }
            return Mono.error(new IllegalStateException("123 云盘秒传响应缺少 fileID"));
        }
        if (!StringUtils.hasText(created.preuploadId()) || created.sliceSize() <= 0) {
            if (smallFile) {
                log.warn("123 云盘上传任务响应缺少分片信息，回退单步上传，preuploadID={}",
                    created.preuploadId());
                return Mono.empty();
            }
            return Mono.error(new IllegalStateException("123 云盘上传任务响应缺少分片信息"));
        }
        int totalSlices = (int) ((size + created.sliceSize() - 1) / created.sliceSize());
        return resolveUploadServer(service, credential, created)
            .flatMap(server -> Flux.range(1, totalSlices)
                .concatMap(sliceNo -> Mono.fromCallable(
                        () -> content.readSlice(created.sliceSize(), sliceNo - 1))
                    .subscribeOn(Schedulers.boundedElastic())
                    .flatMap(bytes -> service.uploadSlice(credential, server,
                        created.preuploadId(), sliceNo, bytes))
                    .retryWhen(Retry.backoff(MAX_SLICE_RETRIES, SLICE_RETRY_MIN_BACKOFF)
                        .filter(Pan123UploadPipeline::isRetryableSliceError)
                        .doBeforeRetry(signal -> log.warn(
                            "Retrying slice {} of preupload {} (retry {}): {}", sliceNo,
                            created.preuploadId(), signal.totalRetries() + 1,
                            Pan123Service.describeError(signal.failure())))))
                .then(service.completeUpload(credential, created.preuploadId()))
                .map(Pan123Service.CompleteUploadResult::fileId));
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

    private static Mono<Long> uploadSingle(Pan123Service service, Pan123Credential credential,
                                           Content content, Target target, String md5,
                                           long size) {
        return service.getUploadDomain(credential)
            .flatMap(domain -> content.uploadSingle(service, credential, domain, target, md5,
                size));
    }

    static boolean isRetryableSliceError(Throwable throwable) {
        if (throwable instanceof IllegalStateException) {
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
        public Mono<Long> uploadSingle(Pan123Service service, Pan123Credential credential,
                                       String uploadBase, Target target, String md5, long size) {
            return service.singleUpload(credential, uploadBase, target.rootFolderId(),
                    target.apiFilename(), target.containDir(), target.duplicate(),
                    target.spaceType(), path, target.finalFileName(), md5, size)
                .map(Pan123Service.SingleUploadResult::fileId);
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
        public Mono<Long> uploadSingle(Pan123Service service, Pan123Credential credential,
                                       String uploadBase, Target target, String md5, long size) {
            return service.singleUploadBytes(credential, uploadBase, target.rootFolderId(),
                    target.apiFilename(), target.containDir(), target.duplicate(),
                    target.spaceType(), content, target.finalFileName(), md5, size)
                .map(Pan123Service.SingleUploadResult::fileId);
        }
    }
}
