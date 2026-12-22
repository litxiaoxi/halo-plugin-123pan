package cn.litx.pan123;

import java.nio.charset.StandardCharsets;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;
import reactor.core.publisher.Mono;
import run.halo.app.extension.ReactiveExtensionClient;
import run.halo.app.extension.Secret;

/**
 * 从 Halo Secret 中读取 123 云盘开放平台凭据。
 */
@Component
public class Pan123CredentialResolver {

    public static final String KEY_CLIENT_ID = "clientId";
    public static final String KEY_CLIENT_SECRET = "clientSecret";

    private final ReactiveExtensionClient extensionClient;

    public Pan123CredentialResolver(ReactiveExtensionClient extensionClient) {
        this.extensionClient = extensionClient;
    }

    public Mono<Pan123Credential> resolve(String secretName) {
        if (!StringUtils.hasText(secretName)) {
            return Mono.error(new IllegalArgumentException("未配置 123 云盘开放平台凭据 Secret"));
        }
        return extensionClient.fetch(Secret.class, secretName)
            .switchIfEmpty(Mono.error(new IllegalArgumentException(
                "未找到凭据 Secret: " + secretName)))
            .flatMap(secret -> {
                var clientId = secretValue(secret, KEY_CLIENT_ID);
                var clientSecret = secretValue(secret, KEY_CLIENT_SECRET);
                if (!StringUtils.hasText(clientId) || !StringUtils.hasText(clientSecret)) {
                    return Mono.error(new IllegalArgumentException(
                        "凭据 Secret " + secretName + " 缺少 " + KEY_CLIENT_ID + " 或 "
                            + KEY_CLIENT_SECRET));
                }
                return Mono.just(new Pan123Credential(clientId.trim(), clientSecret.trim()));
            });
    }

    static String secretValue(Secret secret, String key) {
        if (secret.getStringData() != null) {
            var value = secret.getStringData().get(key);
            if (StringUtils.hasText(value)) {
                return value;
            }
        }
        if (secret.getData() != null) {
            var bytes = secret.getData().get(key);
            if (bytes != null && bytes.length > 0) {
                return new String(bytes, StandardCharsets.UTF_8);
            }
        }
        return null;
    }
}