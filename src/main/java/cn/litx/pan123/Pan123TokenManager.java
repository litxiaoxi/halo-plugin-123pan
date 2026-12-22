package cn.litx.pan123;

import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/**
 * access_token 内存缓存与单飞刷新。
 *
 * <p>同一 clientId 在进程内共享一个 token，提前 60 秒刷新；并发过期或 401 刷新只会触发一次获取。
 */
@Component
public class Pan123TokenManager {

    private static final long REFRESH_AHEAD_SECONDS = 60L;

    private final Pan123Client client;
    private final Map<String, CachedToken> cache = new ConcurrentHashMap<>();
    private final Map<String, Mono<CachedToken>> inflight = new ConcurrentHashMap<>();
    private final Object lock = new Object();

    public Pan123TokenManager(Pan123Client client) {
        this.client = client;
    }

    public Mono<String> getToken(Pan123Credential credential) {
        var key = credential.clientId();
        var cached = cache.get(key);
        if (cached != null && cached.isValid()) {
            return Mono.just(cached.token());
        }
        return Mono.defer(() -> {
            synchronized (lock) {
                var again = cache.get(key);
                if (again != null && again.isValid()) {
                    return Mono.just(again.token());
                }
                return sharedFetch(key, credential);
            }
        });
    }

    /**
     * 强制刷新 token。已有在途刷新时复用同一个请求，避免并发申请多个 token。
     */
    public Mono<String> refreshToken(Pan123Credential credential) {
        return refreshToken(credential, null);
    }

    /**
     * 因 401 刷新 token。若缓存中的 token 已被其他请求刷新为不同于失败 token 的新值，
     * 直接复用新 token，避免并发 401 依次申请多个 token 触发服务端有效 token 数量上限。
     */
    public Mono<String> refreshToken(Pan123Credential credential, String failedToken) {
        var key = credential.clientId();
        return Mono.defer(() -> {
            synchronized (lock) {
                var cached = cache.get(key);
                if (cached != null && cached.isValid()
                    && failedToken != null && !cached.token().equals(failedToken)) {
                    return Mono.just(cached.token());
                }
                cache.remove(key);
                return sharedFetch(key, credential);
            }
        });
    }

    private Mono<String> sharedFetch(String key, Pan123Credential credential) {
        var existing = inflight.get(key);
        if (existing != null) {
            return existing.map(CachedToken::token);
        }
        var ref = new AtomicReference<Mono<CachedToken>>();
        var shared = client.fetchAccessToken(credential)
            .map(accessToken -> new CachedToken(accessToken.accessToken(), accessToken.expiredAt()))
            .doOnNext(token -> {
                cache.put(key, token);
                // 在把 token 交给调用方之前移出在途表，避免紧随其后的 401 强制刷新复用旧 token
                inflight.remove(key, ref.get());
            })
            .doFinally(signal -> inflight.remove(key, ref.get()))
            .cache();
        ref.set(shared);
        inflight.put(key, shared);
        return shared.map(CachedToken::token);
    }

    void clearForTest() {
        cache.clear();
        inflight.clear();
    }

    record CachedToken(String token, Instant expiredAt) {
        boolean isValid() {
            return expiredAt != null
                && Instant.now().isBefore(expiredAt.minusSeconds(REFRESH_AHEAD_SECONDS));
        }
    }
}