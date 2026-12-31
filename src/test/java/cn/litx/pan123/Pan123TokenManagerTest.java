package cn.litx.pan123;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

class Pan123TokenManagerTest {

    @Test
    void cachesTokenUntilExpired() {
        var client = mock(Pan123Client.class);
        var calls = new AtomicInteger();
        when(client.fetchAccessToken(any())).thenAnswer(invocation -> Mono.just(
            new Pan123Client.AccessToken("token-" + calls.incrementAndGet(),
                Instant.now().plusSeconds(3600))));
        var manager = new Pan123TokenManager(client);
        var credential = new Pan123Credential("client-id", "secret");

        assertEquals("token-1", manager.getToken(credential).block());
        assertEquals("token-1", manager.getToken(credential).block());
        assertEquals(1, calls.get());
    }

    @Test
    void concurrentRefreshIsSingleFlight() {
        var client = mock(Pan123Client.class);
        var calls = new AtomicInteger();
        when(client.fetchAccessToken(any())).thenAnswer(invocation -> Mono
            .delay(Duration.ofMillis(200))
            .map(ignored -> new Pan123Client.AccessToken("token-" + calls.incrementAndGet(),
                Instant.now().plusSeconds(3600))));
        var manager = new Pan123TokenManager(client);
        var credential = new Pan123Credential("client-id", "secret");

        assertEquals("token-1", manager.getToken(credential).block());

        var tokens = Flux.merge(
                manager.refreshToken(credential),
                manager.refreshToken(credential),
                manager.refreshToken(credential)
            )
            .collectList()
            .block();

        assertEquals(2, calls.get());
        assertEquals(3, tokens.size());
        assertEquals(java.util.Set.of("token-2"), java.util.Set.copyOf(tokens));
    }

    @Test
    void tokenFetchFailureIsNotCached() {
        var client = mock(Pan123Client.class);
        var calls = new AtomicInteger();
        when(client.fetchAccessToken(any())).thenAnswer(invocation -> {
            if (calls.incrementAndGet() == 1) {
                return Mono.error(new Pan123ApiException(1, "临时失败", null));
            }
            return Mono.just(new Pan123Client.AccessToken("token-ok",
                Instant.now().plusSeconds(3600)));
        });
        var manager = new Pan123TokenManager(client);
        var credential = new Pan123Credential("client-id", "secret");

        try {
            manager.getToken(credential).block();
        } catch (Pan123ApiException ignored) {
            // expected first failure
        }
        assertEquals("token-ok", manager.getToken(credential).block());
        assertEquals(2, calls.get());
    }

    @Test
    void tokenWithinRefreshAheadWindowIsNotReused() {
        var client = mock(Pan123Client.class);
        var calls = new AtomicInteger();
        when(client.fetchAccessToken(any())).thenAnswer(invocation -> Mono.just(
            new Pan123Client.AccessToken("token-" + calls.incrementAndGet(),
                Instant.now().plusSeconds(30))));
        var manager = new Pan123TokenManager(client);
        var credential = new Pan123Credential("client-id", "secret");

        assertEquals("token-1", manager.getToken(credential).block());
        assertEquals("token-2", manager.getToken(credential).block());
        assertEquals(2, calls.get());
    }

    @Test
    void tokensAreCachedPerClientId() {
        var client = mock(Pan123Client.class);
        var calls = new AtomicInteger();
        when(client.fetchAccessToken(any())).thenAnswer(invocation -> {
            var credential = invocation.getArgument(0, Pan123Credential.class);
            calls.incrementAndGet();
            return Mono.just(new Pan123Client.AccessToken("token-" + credential.clientId(),
                Instant.now().plusSeconds(3600)));
        });
        var manager = new Pan123TokenManager(client);
        var first = new Pan123Credential("client-a", "secret-a");
        var second = new Pan123Credential("client-b", "secret-b");

        assertEquals("token-client-a", manager.getToken(first).block());
        assertEquals("token-client-b", manager.getToken(second).block());
        assertEquals("token-client-a", manager.getToken(first).block());
        assertEquals(2, calls.get());
    }

    @Test
    void concurrentInitialTokenFetchIsSingleFlight() {
        var client = mock(Pan123Client.class);
        var calls = new AtomicInteger();
        when(client.fetchAccessToken(any())).thenAnswer(invocation -> Mono
            .delay(Duration.ofMillis(200))
            .map(ignored -> new Pan123Client.AccessToken("token-" + calls.incrementAndGet(),
                Instant.now().plusSeconds(3600))));
        var manager = new Pan123TokenManager(client);
        var credential = new Pan123Credential("client-id", "secret");

        var tokens = Flux.merge(
                manager.getToken(credential),
                manager.getToken(credential),
                manager.getToken(credential))
            .collectList()
            .block();

        assertEquals(1, calls.get());
        assertEquals(java.util.List.of("token-1", "token-1", "token-1"), tokens);
    }

    @Test
    void refreshReplacesCachedToken() {
        var client = mock(Pan123Client.class);
        var calls = new AtomicInteger();
        when(client.fetchAccessToken(any())).thenAnswer(invocation -> Mono.just(
            new Pan123Client.AccessToken("token-" + calls.incrementAndGet(),
                Instant.now().plusSeconds(3600))));
        var manager = new Pan123TokenManager(client);
        var credential = new Pan123Credential("client-id", "secret");

        assertEquals("token-1", manager.getToken(credential).block());
        assertEquals("token-2", manager.refreshToken(credential).block());
        assertEquals("token-2", manager.getToken(credential).block());
        assertEquals(2, calls.get());
    }

    @Test
    void refreshAfterStaleTokenReusesTokenRefreshedByAnotherRequest() {
        var client = mock(Pan123Client.class);
        var calls = new AtomicInteger();
        when(client.fetchAccessToken(any())).thenAnswer(invocation -> Mono.just(
            new Pan123Client.AccessToken("token-" + calls.incrementAndGet(),
                Instant.now().plusSeconds(3600))));
        var manager = new Pan123TokenManager(client);
        var credential = new Pan123Credential("client-id", "secret");

        assertEquals("token-1", manager.getToken(credential).block());
        assertEquals("token-2", manager.refreshToken(credential, "token-1").block());
        // 第二个并发请求仍携带旧 token-1 收到 401，不应再次刷新丢弃 token-2
        assertEquals("token-2", manager.refreshToken(credential, "token-1").block());
        assertEquals(2, calls.get());
    }

    @Test
    void refreshWithSameFailedTokenForcesFetch() {
        var client = mock(Pan123Client.class);
        var calls = new AtomicInteger();
        when(client.fetchAccessToken(any())).thenAnswer(invocation -> Mono.just(
            new Pan123Client.AccessToken("token-" + calls.incrementAndGet(),
                Instant.now().plusSeconds(3600))));
        var manager = new Pan123TokenManager(client);
        var credential = new Pan123Credential("client-id", "secret");

        assertEquals("token-1", manager.getToken(credential).block());
        assertEquals("token-2", manager.refreshToken(credential, "token-1").block());
        assertEquals(2, calls.get());
    }

    @Test
    void tokenWithoutExpiryIsNotReused() {
        var client = mock(Pan123Client.class);
        var calls = new AtomicInteger();
        when(client.fetchAccessToken(any())).thenAnswer(invocation -> {
            calls.incrementAndGet();
            return Mono.just(new Pan123Client.AccessToken("token", null));
        });
        var manager = new Pan123TokenManager(client);
        var credential = new Pan123Credential("client-id", "secret");

        assertEquals("token", manager.getToken(credential).block());
        assertEquals("token", manager.getToken(credential).block());
        assertEquals(2, calls.get());
    }
}