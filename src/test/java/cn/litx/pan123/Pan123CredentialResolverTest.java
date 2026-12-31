package cn.litx.pan123;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import run.halo.app.extension.ReactiveExtensionClient;
import run.halo.app.extension.Secret;

class Pan123CredentialResolverTest {

    private final ReactiveExtensionClient extensionClient =
        mock(ReactiveExtensionClient.class);
    private final Pan123CredentialResolver resolver =
        new Pan123CredentialResolver(extensionClient);

    @Test
    void resolvesAndTrimsStringData() {
        var secret = new Secret();
        secret.setStringData(Map.of(
            "clientId", "  my-client  ",
            "clientSecret", "  my-secret  "));
        when(extensionClient.fetch(Secret.class, "pan123")).thenReturn(Mono.just(secret));

        var credential = resolver.resolve("pan123").block();

        assertEquals("my-client", credential.clientId());
        assertEquals("my-secret", credential.clientSecret());
    }

    @Test
    void resolvesBase64DataFallback() {
        var secret = new Secret();
        secret.setStringData(Map.of("clientId", " ", "clientSecret", ""));
        secret.setData(Map.of(
            "clientId", "binary-id".getBytes(StandardCharsets.UTF_8),
            "clientSecret", "binary-secret".getBytes(StandardCharsets.UTF_8)));
        when(extensionClient.fetch(Secret.class, "pan123")).thenReturn(Mono.just(secret));

        var credential = resolver.resolve("pan123").block();

        assertEquals("binary-id", credential.clientId());
        assertEquals("binary-secret", credential.clientSecret());
    }

    @Test
    void rejectsBlankSecretNameWithoutLookup() {
        var error = assertThrows(IllegalArgumentException.class,
            () -> resolver.resolve("  ").block());
        assertEquals("未配置 123 云盘开放平台凭据 Secret", error.getMessage());
        verifyNoInteractions(extensionClient);
    }

    @Test
    void rejectsMissingSecret() {
        when(extensionClient.fetch(Secret.class, "missing")).thenReturn(Mono.empty());
        var error = assertThrows(IllegalArgumentException.class,
            () -> resolver.resolve("missing").block());
        assertEquals("未找到凭据 Secret: missing", error.getMessage());
    }

    @Test
    void rejectsSecretMissingRequiredKey() {
        var secret = new Secret();
        secret.setStringData(Map.of("clientId", "id-only"));
        when(extensionClient.fetch(Secret.class, "partial")).thenReturn(Mono.just(secret));

        var error = assertThrows(IllegalArgumentException.class,
            () -> resolver.resolve("partial").block());
        assertEquals("凭据 Secret partial 缺少 clientId 或 clientSecret", error.getMessage());
    }

    @Test
    void credentialToStringMasksSecret() {
        var credential = new Pan123Credential("id-value", "super-secret");
        assertFalse(credential.toString().contains("super-secret"));
        assertFalse(credential.toString().contains("id-value"));
        assertEquals("Pan123Credential[clientId=***, clientSecret=***]",
            credential.toString());
    }

    @Test
    void rejectsSecretWithNullStringDataAndEmptyBinaryEntry() {
        var secret = new Secret();
        secret.setStringData(null);
        secret.setData(Map.of("clientId", new byte[0]));
        when(extensionClient.fetch(Secret.class, "empty")).thenReturn(Mono.just(secret));

        var error = assertThrows(IllegalArgumentException.class,
            () -> resolver.resolve("empty").block());
        assertEquals("凭据 Secret empty 缺少 clientId 或 clientSecret", error.getMessage());
    }

    @Test
    void rejectsSecretWithOnlyClientIdInBinaryData() {
        var secret = new Secret();
        secret.setData(Map.of("clientId", "id-only".getBytes(StandardCharsets.UTF_8)));
        when(extensionClient.fetch(Secret.class, "partial-bin")).thenReturn(Mono.just(secret));

        var error = assertThrows(IllegalArgumentException.class,
            () -> resolver.resolve("partial-bin").block());
        assertEquals("凭据 Secret partial-bin 缺少 clientId 或 clientSecret",
            error.getMessage());
    }
}