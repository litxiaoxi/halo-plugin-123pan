package cn.litx.pan123;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.util.DigestUtils;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;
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
                var target = new Pan123UploadPipeline.Target(rootFolderId, filename, false, null,
                    spaceType, filename);
                boolean smallFile = content.length <= properties.singleUploadThresholdBytes();
                // 校验文件名带时间戳且唯一，上传前目标目录不存在同名文件，无需额外列举目录
                return Pan123UploadPipeline.upload(service, credential, target,
                        Pan123UploadPipeline.bytesContent(content), md5, content.length,
                        smallFile, Optional.of(Set.of()))
                    .flatMap(uploaded -> {
                        var fileId = uploaded.fileId();
                        return service.getDirectLinkUrlOrTrash(credential, fileId,
                                properties.getDirectLinkMode())
                            .then(service.trash(credential, List.of(fileId))
                                .onErrorResume(error -> {
                                    log.warn("Failed to clean validation file {}: {}",
                                        fileId, Pan123Service.describeError(error));
                                    return Mono.empty();
                                }));
                    });
            }));
    }
}
