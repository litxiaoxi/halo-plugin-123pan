package cn.litx.pan123;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.util.DigestUtils;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import run.halo.app.plugin.ApiVersion;

/**
 * 存储策略配置校验接口，供存储策略表单的 verificationForm 调用。
 */
@ApiVersion("pan123.litx.cn/v1alpha1")
@RestController
public class Pan123PolicyValidationController {

    private static final Logger log =
        LoggerFactory.getLogger(Pan123PolicyValidationController.class);

    private final Pan123Service service;
    private final Pan123CredentialResolver credentialResolver;

    public Pan123PolicyValidationController(Pan123Service service,
                                            Pan123CredentialResolver credentialResolver) {
        this.service = service;
        this.credentialResolver = credentialResolver;
    }

    @PostMapping("/policies/pan123/validation")
    public Mono<Void> validatePolicyConfig(@RequestBody Pan123Properties properties) {
        return Mono.defer(() -> {
                var props = properties == null ? new Pan123Properties() : properties.normalize();
                return credentialResolver.resolve(props.getCredentialSecret())
                    .flatMap(credential -> validateWithCredential(credential, props));
            })
            .onErrorMap(Pan123ExceptionHandler::map);
    }

    private Mono<Void> validateWithCredential(Pan123Credential credential,
                                              Pan123Properties properties) {
        var rootFolderId = properties.resolvedRootFolderId();
        if (rootFolderId <= 0) {
            return Mono.error(new IllegalArgumentException(
                "根目录文件夹 ID 不能为 0：123 云盘根目录不支持启用直链空间，"
                    + "请新建或选择一个文件夹，右键「启用直链空间」后填写其文件夹 ID"));
        }
        var spaceType = properties.spaceTypeValue();
        return service.listFiles(credential, rootFolderId, 1, null, null, spaceType)
            .then(Mono.defer(() -> {
                var timestamp = System.currentTimeMillis();
                var filename = "halo-pan123-validation-" + timestamp + ".txt";
                var content = ("halo-pan123 validation " + timestamp)
                    .getBytes(StandardCharsets.UTF_8);
                var md5 = DigestUtils.md5DigestAsHex(content);
                return Mono.usingWhen(
                    Mono.fromCallable(() -> {
                            Path temp = Files.createTempFile("halo-pan123-validation-", ".txt");
                            try {
                                Files.write(temp, content);
                                return temp;
                            } catch (Exception e) {
                                // supplier 失败时 usingWhen 不会执行 cleanup，需在此处删除已创建的文件
                                try {
                                    Files.deleteIfExists(temp);
                                } catch (Exception ignored) {
                                    // ignore cleanup failure
                                }
                                throw e;
                            }
                        })
                        .subscribeOn(Schedulers.boundedElastic()),
                    temp -> service.getUploadDomain(credential)
                        .flatMap(domain -> service.singleUpload(credential, domain, rootFolderId,
                            filename, false, null, spaceType, temp, filename, md5,
                            content.length))
                        .flatMap(result -> service.getDirectLinkUrl(credential, result.fileId(),
                                properties.getDirectLinkMode())
                            .onErrorResume(error -> service.trash(credential,
                                    List.of(result.fileId()))
                                .onErrorResume(trashError -> {
                                    log.warn("Failed to clean validation file {} after direct "
                                            + "link failure: {}", result.fileId(),
                                        Pan123AttachmentHandler.describeError(trashError));
                                    return Mono.empty();
                                })
                                .then(Mono.error(error)))
                            .then(service.trash(credential, List.of(result.fileId()))
                                .onErrorResume(error -> {
                                    log.warn("Failed to clean validation file {}: {}",
                                        result.fileId(), error.getMessage());
                                    return Mono.empty();
                                }))),
                    temp -> deleteTempFile(temp),
                    (temp, error) -> deleteTempFile(temp),
                    temp -> deleteTempFile(temp)
                );
            }));
    }

    private static Mono<Void> deleteTempFile(Path file) {
        return Mono.fromRunnable(() -> {
            try {
                Files.deleteIfExists(file);
            } catch (Exception e) {
                log.warn("Failed to delete validation temp file {}: {}", file, e.getMessage());
            }
        }).subscribeOn(Schedulers.boundedElastic()).then();
    }
}