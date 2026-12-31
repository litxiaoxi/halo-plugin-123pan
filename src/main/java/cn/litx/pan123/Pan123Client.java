package cn.litx.pan123;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.netty.channel.ChannelOption;
import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeoutException;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.client.MultipartBodyBuilder;
import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;
import org.springframework.web.reactive.function.BodyInserters;
import org.springframework.web.reactive.function.client.ClientResponse;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClientRequestException;
import org.springframework.web.reactive.function.client.WebClientResponseException;
import org.springframework.web.util.UriComponentsBuilder;
import reactor.core.publisher.Mono;
import reactor.netty.http.client.HttpClient;

/**
 * 123 云盘开放平台 HTTP 客户端（仅负责请求与统一响应解析）。
 */
@Component
public class Pan123Client {

    public static final String BASE_URL = "https://open-api.123pan.com";
    public static final String PLATFORM_HEADER = "Platform";
    public static final String PLATFORM_VALUE = "open_platform";

    private static final Set<String> ALLOWED_UPLOAD_HOSTS = Set.of(
        "open-api.123pan.com",
        "openapi-upload.123pan.com",
        "openapi-upload.123242.com"
    );

    private static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(10);
    private static final Duration RESPONSE_TIMEOUT = Duration.ofSeconds(60);
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(30);
    private static final Duration MULTIPART_REQUEST_TIMEOUT = Duration.ofSeconds(300);

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final WebClient webClient;
    private String baseUrl = BASE_URL;

    public Pan123Client() {
        var httpClient = HttpClient.create()
            .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, (int) CONNECT_TIMEOUT.toMillis())
            .responseTimeout(RESPONSE_TIMEOUT);
        this.webClient = WebClient.builder()
            .clientConnector(new ReactorClientHttpConnector(httpClient))
            .codecs(configurer -> configurer.defaultCodecs().maxInMemorySize(8 * 1024 * 1024))
            .build();
    }

    void setBaseUrlForTest(String baseUrl) {
        this.baseUrl = baseUrl;
    }

    public Mono<AccessToken> fetchAccessToken(Pan123Credential credential) {
        var body = Map.of(
            "clientID", credential.clientId(),
            "clientSecret", credential.clientSecret()
        );
        return postJson("/api/v1/access_token", null, body)
            .map(response -> {
                if (!response.success()) {
                    throw new Pan123ApiException(response.code(),
                        "获取 access_token 失败: " + response.message(), response.traceId());
                }
                var data = response.data();
                var token = data == null ? "" : data.path("accessToken").asText("");
                if (!StringUtils.hasText(token)) {
                    throw new Pan123ApiException(-1, "获取 access_token 失败: 响应缺少 accessToken",
                        response.traceId());
                }
                var expiredAt = parseExpiredAt(data.path("expiredAt").asText(null));
                return new AccessToken(token, expiredAt);
            });
    }

    static Instant parseExpiredAt(String value) {
        if (StringUtils.hasText(value)) {
            try {
                return OffsetDateTime.parse(value.trim()).toInstant();
            } catch (DateTimeParseException ignored) {
                // fall through to a conservative default
            }
        }
        return Instant.now().plus(Duration.ofHours(1));
    }

    public Mono<Pan123Response> get(String path, String token, Map<String, String> query) {
        var builder = UriComponentsBuilder.fromUriString(baseUrl + path);
        if (query != null) {
            query.forEach((key, value) -> {
                if (value != null) {
                    builder.queryParam(key, value);
                }
            });
        }
        var uri = builder.build().encode().toUri();
        var spec = webClient.get()
            .uri(uri)
            .header(PLATFORM_HEADER, PLATFORM_VALUE);
        if (StringUtils.hasText(token)) {
            spec = spec.header(HttpHeaders.AUTHORIZATION, "Bearer " + token);
        }
        return spec.exchangeToMono(this::parseResponse).timeout(REQUEST_TIMEOUT);
    }

    public Mono<Pan123Response> postJson(String pathOrUrl, String token, Object body) {
        var spec = webClient.post()
            .uri(resolveUri(pathOrUrl))
            .header(PLATFORM_HEADER, PLATFORM_VALUE)
            .contentType(MediaType.APPLICATION_JSON);
        if (StringUtils.hasText(token)) {
            spec = spec.header(HttpHeaders.AUTHORIZATION, "Bearer " + token);
        }
        return spec.bodyValue(body == null ? Map.of() : body)
            .exchangeToMono(this::parseResponse)
            .timeout(REQUEST_TIMEOUT);
    }

    public Mono<Pan123Response> postMultipart(String url, String token, MultipartBodyBuilder builder) {
        var spec = webClient.post()
            .uri(resolveUri(url))
            .header(PLATFORM_HEADER, PLATFORM_VALUE);
        if (StringUtils.hasText(token)) {
            spec = spec.header(HttpHeaders.AUTHORIZATION, "Bearer " + token);
        }
        return spec.body(BodyInserters.fromMultipartData(builder.build()))
            .exchangeToMono(this::parseResponse)
            .timeout(MULTIPART_REQUEST_TIMEOUT);
    }

    private URI resolveUri(String pathOrUrl) {
        if (pathOrUrl.startsWith("http://") || pathOrUrl.startsWith("https://")) {
            return URI.create(pathOrUrl);
        }
        return URI.create(baseUrl + pathOrUrl);
    }

    private Mono<Pan123Response> parseResponse(ClientResponse response) {
        var httpStatus = response.statusCode().value();
        var headerTraceId = response.headers().header("x-traceID").stream().findFirst().orElse(null);
        return response.bodyToMono(String.class)
            .defaultIfEmpty("")
            .map(body -> parseBody(httpStatus, headerTraceId, body));
    }

    static Pan123Response parseBody(int httpStatus, String headerTraceId, String body) {
        if (httpStatus == 401) {
            // HTTP 401 即使响应体为空或非 JSON，也必须转换为 401 业务码以触发 token 刷新重试
            var message = "HTTP 401 Unauthorized";
            var traceId = headerTraceId;
            if (StringUtils.hasText(body)) {
                try {
                    JsonNode node = MAPPER.readTree(body);
                    if (node.isObject()) {
                        message = node.path("message").asText(message);
                        traceId = node.path("x-traceID").asText(headerTraceId);
                    }
                } catch (Exception ignored) {
                    message = "HTTP 401: " + abbreviate(body);
                }
            }
            return new Pan123Response(401, message, null, traceId);
        }
        if (httpStatus == 429) {
            // HTTP 429 即使响应体为空或缺少 code，也必须转换为 429 业务码以触发限流退避重试
            var message = "HTTP 429 Too Many Requests";
            var traceId = headerTraceId;
            JsonNode data = null;
            if (StringUtils.hasText(body)) {
                try {
                    JsonNode node = MAPPER.readTree(body);
                    if (node.isObject()) {
                        message = node.path("message").asText(message);
                        traceId = node.path("x-traceID").asText(headerTraceId);
                        data = node.has("data") && !node.get("data").isNull()
                            ? node.get("data") : null;
                    } else {
                        message = "HTTP 429: " + abbreviate(body);
                    }
                } catch (Exception ignored) {
                    message = "HTTP 429: " + abbreviate(body);
                }
            }
            return new Pan123Response(429, message, data, traceId);
        }
        if (!StringUtils.hasText(body)) {
            if (httpStatus >= 300) {
                throw new Pan123ApiException(-1, "123 云盘接口返回 HTTP " + httpStatus + " 空响应",
                    headerTraceId, isUnknownOutcomeStatus(httpStatus));
            }
            return new Pan123Response(0, "ok", null, headerTraceId);
        }
        try {
            JsonNode node = MAPPER.readTree(body);
            if (!node.isObject()) {
                if (httpStatus >= 300) {
                    throw new Pan123ApiException(-1,
                        "123 云盘接口返回 HTTP " + httpStatus + ": " + abbreviate(body),
                        headerTraceId, isUnknownOutcomeStatus(httpStatus));
                }
                // 2xx 但响应体结构异常，可能是响应被截断/替换，请求本身可能已执行
                throw new Pan123ApiException(-1, "123 云盘接口返回非 JSON 对象响应", headerTraceId,
                    true);
            }
            var codeNode = node.get("code");
            var defaultCode = httpStatus >= 300 ? -1 : 0;
            var code = codeNode == null || codeNode.isNull()
                ? defaultCode : codeNode.asInt(defaultCode);
            var message = node.path("message").asText("");
            var data = node.has("data") && !node.get("data").isNull() ? node.get("data") : null;
            var traceId = node.path("x-traceID").asText(headerTraceId);
            if (httpStatus >= 300 && code == 0) {
                code = -1;
            }
            return new Pan123Response(code, message, data, traceId,
                isUnknownOutcomeStatus(httpStatus));
        } catch (Pan123ApiException e) {
            throw e;
        } catch (Exception e) {
            if (httpStatus >= 300) {
                throw new Pan123ApiException(-1,
                    "123 云盘接口返回 HTTP " + httpStatus + ": " + abbreviate(body),
                    headerTraceId, isUnknownOutcomeStatus(httpStatus));
            }
            throw new Pan123ApiException(-1, "无法解析 123 云盘响应: " + abbreviate(body), headerTraceId,
                true);
        }
    }

    /**
     * 这些 HTTP 状态可能来自网关/代理在转发请求后返回，远端是否已处理无法确定。
     */
    static boolean isUnknownOutcomeStatus(int httpStatus) {
        return httpStatus >= 500 || httpStatus == 408;
    }

    private static String abbreviate(String body) {
        return body.length() > 200 ? body.substring(0, 200) + "..." : body;
    }

    /**
     * 校验上传域名：仅允许 HTTPS 且主机在允许列表内。
     */
    public static String requireAllowedUploadBase(String candidate) {
        if (!StringUtils.hasText(candidate)) {
            throw new IllegalArgumentException("123 云盘返回的上传域名为空");
        }
        URI uri;
        try {
            uri = URI.create(candidate.trim());
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("123 云盘返回的上传域名不合法: " + candidate);
        }
        if (!"https".equalsIgnoreCase(uri.getScheme())) {
            throw new IllegalArgumentException("123 云盘上传域名必须使用 HTTPS: " + candidate);
        }
        if (uri.getUserInfo() != null || (uri.getPort() != -1 && uri.getPort() != 443)) {
            throw new IllegalArgumentException("123 云盘上传域名包含不受支持的端口或用户信息: " + candidate);
        }
        var host = uri.getHost() == null ? "" : uri.getHost().toLowerCase(Locale.ROOT);
        if (!isAllowedUploadHost(host)) {
            throw new IllegalArgumentException("123 云盘上传域名不在允许列表内: " + candidate);
        }
        return "https://" + host;
    }

    static boolean isAllowedUploadHost(String host) {
        return ALLOWED_UPLOAD_HOSTS.contains(host);
    }

    public static Optional<String> pickAllowedUploadBase(List<String> candidates) {
        if (candidates == null) {
            return Optional.empty();
        }
        for (var candidate : candidates) {
            try {
                return Optional.of(requireAllowedUploadBase(candidate));
            } catch (IllegalArgumentException ignored) {
                // try next candidate
            }
        }
        return Optional.empty();
    }

    /**
     * 将网络层异常转换为统一异常。
     */
    public static Throwable mapNetworkError(Throwable throwable) {
        if (throwable instanceof IllegalStateException) {
            // 已映射过的异常（含 Pan123RequestNotSentException）不再处理，避免丢失
            // “请求未发出”的分类或被二次包装
            return throwable;
        }
        if (throwable instanceof WebClientResponseException e) {
            var status = e.getStatusCode().value();
            return new Pan123ApiException(-1, "123 云盘接口返回 HTTP " + status, null,
                isUnknownOutcomeStatus(status));
        }
        if (throwable instanceof WebClientRequestException e) {
            var message = "无法连接 123 云盘服务: " + e.getMessage();
            if (isRequestNotSent(e)) {
                return new Pan123RequestNotSentException(message, e);
            }
            return new Pan123OutcomeUnknownException(message, e);
        }
        if (throwable instanceof TimeoutException e) {
            return new Pan123OutcomeUnknownException("123 云盘接口请求超时，请稍后重试", e);
        }
        if (isTransportFailure(throwable)) {
            return new Pan123OutcomeUnknownException("123 云盘接口通信异常，请稍后重试: "
                + throwable.getMessage(), throwable);
        }
        return throwable;
    }

    /**
     * 收到响应头后读取响应体阶段抛出的传输异常（读取超时、连接被提前关闭、连接重置等）：
     * 请求可能已被远端处理（如已创建文件），必须归类为结果未知，统一映射为
     * {@link Pan123OutcomeUnknownException}，避免原始 Netty/IO 异常直接暴露或绕过恢复逻辑。
     */
    private static boolean isTransportFailure(Throwable throwable) {
        for (Throwable cause = throwable; cause != null; cause = cause.getCause()) {
            if (cause instanceof java.io.IOException
                || cause instanceof java.util.concurrent.TimeoutException
                || cause instanceof io.netty.channel.ChannelException
                || "reactor.netty.http.client.PrematureCloseException".equals(
                    cause.getClass().getName())) {
                return true;
            }
            if (cause == cause.getCause()) {
                break;
            }
        }
        return false;
    }

    /**
     * 上传类请求错误是否属于结果未知：请求可能已到达远端并产生副作用，需要先按文件列表恢复，
     * 不能直接重传或回退。请求确定未发出（{@link Pan123RequestNotSentException}）、
     * 普通 {@link IllegalStateException} 与明确业务拒绝不算未知。创建任务与单步上传共用同一判定。
     */
    static boolean isUnknownOutcome(Throwable error) {
        if (error instanceof Pan123RequestNotSentException) {
            return false;
        }
        if (error instanceof Pan123ApiException apiError) {
            return apiError.isOutcomeUnknown();
        }
        return error instanceof Pan123OutcomeUnknownException;
    }

    /**
     * 判断连接异常是否发生在请求发出前（连接被拒绝、DNS 失败、连接超时、TLS 握手失败）。
     * 这类失败可确定远端未收到请求；其余连接异常（如响应丢失、连接重置、请求发出后的
     * TLS 连接中断）结果未知。
     */
    static boolean isRequestNotSent(Throwable throwable) {
        for (Throwable cause = throwable; cause != null; cause = cause.getCause()) {
            if (cause instanceof java.net.ConnectException
                || cause instanceof java.net.UnknownHostException
                || cause instanceof java.net.NoRouteToHostException
                || cause instanceof java.net.PortUnreachableException
                || cause instanceof java.nio.channels.UnresolvedAddressException
                || cause instanceof io.netty.channel.ConnectTimeoutException
                || isTlsHandshakeFailure(cause)) {
                return true;
            }
            if (cause == cause.getCause()) {
                break;
            }
        }
        return false;
    }

    /**
     * 仅将 TLS 握手阶段失败视为请求未发出。请求发出后连接中断同样可能表现为
     * {@link javax.net.ssl.SSLException}（如连接重置），这类结果未知，不能归为未发出。
     */
    private static boolean isTlsHandshakeFailure(Throwable cause) {
        if (cause instanceof javax.net.ssl.SSLHandshakeException) {
            return true;
        }
        // Netty 的握手异常类未直接依赖 netty-handler 时按类名识别
        for (Class<?> type = cause.getClass(); type != null; type = type.getSuperclass()) {
            var name = type.getName();
            if ("io.netty.handler.ssl.SslHandshakeException".equals(name)
                || "io.netty.handler.ssl.SslHandshakeTimeoutException".equals(name)) {
                return true;
            }
        }
        return false;
    }

    public record AccessToken(String accessToken, Instant expiredAt) {
    }
}