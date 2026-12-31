package cn.litx.pan123;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.List;
import org.junit.jupiter.api.Test;

class Pan123ClientTest {

    @Test
    void parsesSuccessResponse() {
        var response = Pan123Client.parseBody(200, null,
            "{\"code\":0,\"message\":\"ok\",\"data\":{\"url\":\"https://cdn/x\"},\"x-traceID\":\"trace-1\"}");
        assertTrue(response.success());
        assertEquals("https://cdn/x", response.data().path("url").asText());
        assertEquals("trace-1", response.traceId());
    }

    @Test
    void parsesBusinessErrorResponse() {
        var response = Pan123Client.parseBody(200, null,
            "{\"code\":401,\"message\":\"access_token无效\",\"data\":null}");
        assertFalse(response.success());
        assertTrue(response.tokenInvalid());
        assertFalse(response.rateLimited());
    }

    @Test
    void rateLimitResponseDetected() {
        var response = Pan123Client.parseBody(200, null,
            "{\"code\":429,\"message\":\"请求太频繁\",\"data\":null}");
        assertTrue(response.rateLimited());
    }

    @Test
    void emptyHttpErrorThrows() {
        var exception = assertThrows(Pan123ApiException.class,
            () -> Pan123Client.parseBody(502, "trace-x", ""));
        assertEquals(-1, exception.getCode());
        assertEquals("trace-x", exception.getTraceId());
    }

    @Test
    void http429WithEmptyBodyBecomesRateLimitedResponse() {
        var response = Pan123Client.parseBody(429, "trace-429", "");
        assertEquals(429, response.code());
        assertTrue(response.rateLimited());
        assertEquals("trace-429", response.traceId());

        var json = Pan123Client.parseBody(429, null,
            "{\"message\":\"too many requests\",\"x-traceID\":\"t-429\"}");
        assertEquals(429, json.code());
        assertTrue(json.rateLimited());
        assertEquals("t-429", json.traceId());
    }

    @Test
    void http3xxIsNotTreatedAsSuccess() {
        var empty = assertThrows(Pan123ApiException.class,
            () -> Pan123Client.parseBody(302, "t", ""));
        assertTrue(empty.getMessage().contains("HTTP 302"), empty.getMessage());

        var response = Pan123Client.parseBody(302, "t", "{\"message\":\"moved\"}");
        assertFalse(response.success());
        assertEquals(-1, response.code());
    }

    @Test
    void http401WithEmptyBodyBecomesTokenInvalidResponse() {
        var response = Pan123Client.parseBody(401, "trace-401", "");
        assertEquals(401, response.code());
        assertTrue(response.tokenInvalid());
    }

    @Test
    void http401WithHtmlBodyBecomesTokenInvalidResponse() {
        var response = Pan123Client.parseBody(401, "trace-401",
            "<html><body>Unauthorized</body></html>");
        assertEquals(401, response.code());
        assertTrue(response.tokenInvalid());
    }

    @Test
    void http401WithJsonBodyKeepsMessageAndTrace() {
        var response = Pan123Client.parseBody(401, null,
            "{\"code\":40140116,\"message\":\"token expired\",\"x-traceID\":\"t-1\"}");
        assertEquals(401, response.code());
        assertTrue(response.tokenInvalid());
        assertEquals("token expired", response.message());
        assertEquals("t-1", response.traceId());
    }

    @Test
    void uploadedHostSuffixWildcardIsNotAllowed() {
        assertThrows(IllegalArgumentException.class,
            () -> Pan123Client.requireAllowedUploadBase("https://evil.123pan.com"));
        assertThrows(IllegalArgumentException.class,
            () -> Pan123Client.requireAllowedUploadBase("https://evil.123242.com"));
        assertThrows(IllegalArgumentException.class,
            () -> Pan123Client.requireAllowedUploadBase("https://openapi-upload-dev.123242.com"));
    }

    @Test
    void allowsOnlyHttpsAllowedUploadHosts() {
        assertEquals("https://openapi-upload.123242.com",
            Pan123Client.requireAllowedUploadBase("https://openapi-upload.123242.com"));
        assertEquals("https://openapi-upload.123242.com",
            Pan123Client.requireAllowedUploadBase("https://openapi-upload.123242.com/"));

        assertThrows(IllegalArgumentException.class,
            () -> Pan123Client.requireAllowedUploadBase("http://openapi-upload.123242.com"));
        assertThrows(IllegalArgumentException.class,
            () -> Pan123Client.requireAllowedUploadBase("https://evil.example.com"));
        assertThrows(IllegalArgumentException.class,
            () -> Pan123Client.requireAllowedUploadBase("https://user@openapi-upload.123242.com"));
        assertThrows(IllegalArgumentException.class,
            () -> Pan123Client.requireAllowedUploadBase("https://openapi-upload.123242.com:8443"));
    }

    @Test
    void picksFirstAllowedUploadBase() {
        var picked = Pan123Client.pickAllowedUploadBase(List.of(
            "http://openapi-upload.123242.com",
            "https://evil.example.com",
            "https://openapi-upload.123242.com"
        ));
        assertTrue(picked.isPresent());
        assertEquals("https://openapi-upload.123242.com", picked.get());
        assertTrue(Pan123Client.pickAllowedUploadBase(List.of()).isEmpty());
    }

    @Test
    void parsesExpiredAt() {
        var parsed = Pan123Client.parseExpiredAt("2027-03-20T17:03:29+08:00");
        var expected = OffsetDateTime.parse("2027-03-20T17:03:29+08:00").toInstant();
        assertEquals(expected, parsed);

        var fallback = Pan123Client.parseExpiredAt("not-a-date");
        assertNotNull(fallback);
        assertTrue(fallback.isAfter(Instant.now()));
    }

    @Test
    void parsesResponsesWithoutDataAndWithDefaultCode() {
        var emptyBody = Pan123Client.parseBody(200, "trace-h", "");
        assertTrue(emptyBody.success());
        assertEquals("ok", emptyBody.message());
        assertEquals("trace-h", emptyBody.traceId());

        var noData = Pan123Client.parseBody(200, "trace-h", "{\"message\":\"done\"}");
        assertTrue(noData.success());
        assertEquals(null, noData.data());

        var nullData = Pan123Client.parseBody(200, null,
            "{\"code\":0,\"message\":\"ok\",\"data\":null}");
        assertEquals(null, nullData.data());
    }

    @Test
    void httpErrorWithSuccessCodeIsTreatedAsFailure() {
        var response = Pan123Client.parseBody(500, null,
            "{\"code\":0,\"message\":\"unexpected\"}");
        assertFalse(response.success());
        assertEquals(-1, response.code());
    }

    @Test
    void nonObjectJsonIsRejected() {
        var onSuccess = assertThrows(Pan123ApiException.class,
            () -> Pan123Client.parseBody(200, null, "[]"));
        assertTrue(onSuccess.getMessage().contains("非 JSON 对象"), onSuccess.getMessage());

        var onError = assertThrows(Pan123ApiException.class,
            () -> Pan123Client.parseBody(500, "t", "upstream error"));
        assertTrue(onError.getMessage().contains("HTTP 500"), onError.getMessage());
        assertEquals("t", onError.getTraceId());
    }

    @Test
    void invalidJsonBodyIsRejected() {
        var error = assertThrows(Pan123ApiException.class,
            () -> Pan123Client.parseBody(200, null, "{broken"));
        assertTrue(error.getMessage().contains("无法解析"), error.getMessage());
    }

    @Test
    void parseExpiredAtNullFallsBackToFutureTime() {
        var fallback = Pan123Client.parseExpiredAt(null);
        assertNotNull(fallback);
        assertTrue(fallback.isAfter(Instant.now()));
        assertTrue(fallback.isBefore(Instant.now().plusSeconds(3700)));
    }

    @Test
    void networkErrorsAreMapped() {
        var timeout = Pan123Client.mapNetworkError(new java.util.concurrent.TimeoutException("t"));
        assertTrue(timeout instanceof IllegalStateException);
        assertFalse(timeout instanceof Pan123RequestNotSentException);
        assertTrue(timeout.getMessage().contains("超时"));

        var same = new IllegalStateException("x");
        assertEquals(same, Pan123Client.mapNetworkError(same));
    }

    @Test
    void bodyReadTransportErrorsAreMappedAsUnknownOutcome() {
        var reset = Pan123Client.mapNetworkError(new java.io.IOException("connection reset"));
        assertTrue(reset instanceof Pan123OutcomeUnknownException);
        assertFalse(reset instanceof Pan123RequestNotSentException);
        assertTrue(Pan123Client.isUnknownOutcome(reset));

        var readTimeout = Pan123Client.mapNetworkError(
            new io.netty.channel.ChannelException("read timeout"));
        assertTrue(readTimeout instanceof Pan123OutcomeUnknownException);
        assertTrue(Pan123Client.isUnknownOutcome(readTimeout));
    }

    @Test
    void unknownOutcomeClassificationRules() {
        assertFalse(Pan123Client.isUnknownOutcome(
            new Pan123RequestNotSentException("refused", null)));
        assertTrue(Pan123Client.isUnknownOutcome(
            new Pan123ApiException(-1, "gateway", null, true)));
        assertFalse(Pan123Client.isUnknownOutcome(
            new Pan123ApiException(500, "rejected", null, false)));
        assertTrue(Pan123Client.isUnknownOutcome(
            new Pan123OutcomeUnknownException("timeout", null)));
        assertFalse(Pan123Client.isUnknownOutcome(new IllegalStateException("logic error")));
        assertFalse(Pan123Client.isUnknownOutcome(new IllegalArgumentException("bad")));
    }

    @Test
    void requestNotSentErrorsAreDistinguishedFromUnknownOutcomes() {
        var refused = new org.springframework.web.reactive.function.client.WebClientRequestException(
            new java.net.ConnectException("connection refused"),
            org.springframework.http.HttpMethod.POST,
            java.net.URI.create("https://open-api.123pan.com/upload/v2/file/create"),
            new org.springframework.http.HttpHeaders());
        var mappedRefused = Pan123Client.mapNetworkError(refused);
        assertTrue(mappedRefused instanceof Pan123RequestNotSentException);

        var unknownHost = new org.springframework.web.reactive.function.client.WebClientRequestException(
            new java.net.UnknownHostException("open-api.123pan.com"),
            org.springframework.http.HttpMethod.POST,
            java.net.URI.create("https://open-api.123pan.com/upload/v2/file/create"),
            new org.springframework.http.HttpHeaders());
        assertTrue(Pan123Client.mapNetworkError(unknownHost)
            instanceof Pan123RequestNotSentException);

        var reset = new org.springframework.web.reactive.function.client.WebClientRequestException(
            new RuntimeException("connection reset"),
            org.springframework.http.HttpMethod.POST,
            java.net.URI.create("https://open-api.123pan.com/upload/v2/file/create"),
            new org.springframework.http.HttpHeaders());
        var mappedReset = Pan123Client.mapNetworkError(reset);
        assertTrue(mappedReset instanceof Pan123OutcomeUnknownException);
        assertFalse(mappedReset instanceof Pan123RequestNotSentException);
    }

    @Test
    void gatewayHttpErrorsMarkOutcomeUnknown() {
        var empty504 = assertThrows(Pan123ApiException.class,
            () -> Pan123Client.parseBody(504, "t", ""));
        assertTrue(empty504.isOutcomeUnknown());

        var html502 = assertThrows(Pan123ApiException.class,
            () -> Pan123Client.parseBody(502, "t", "<html>bad gateway</html>"));
        assertTrue(html502.isOutcomeUnknown());

        var badRequest400 = assertThrows(Pan123ApiException.class,
            () -> Pan123Client.parseBody(400, "t", ""));
        assertFalse(badRequest400.isOutcomeUnknown());
    }

    @Test
    void gatewayJsonAndTimeoutStatusesMarkOutcomeUnknown() {
        var json504 = Pan123Client.parseBody(504, null,
            "{\"message\":\"upstream timeout\"}");
        assertFalse(json504.success());
        assertTrue(json504.outcomeUnknown());

        var json408 = Pan123Client.parseBody(408, null, "{\"message\":\"timeout\"}");
        assertTrue(json408.outcomeUnknown());

        var json503 = Pan123Client.parseBody(503, null, "{\"code\":0,\"message\":\"busy\"}");
        assertFalse(json503.success());
        assertTrue(json503.outcomeUnknown());

        var json400 = Pan123Client.parseBody(400, null, "{\"code\":1001,\"message\":\"bad\"}");
        assertFalse(json400.outcomeUnknown());
    }

    @Test
    void malformedSuccessResponsesMarkOutcomeUnknown() {
        var invalidJson = assertThrows(Pan123ApiException.class,
            () -> Pan123Client.parseBody(200, null, "{broken"));
        assertTrue(invalidJson.isOutcomeUnknown());

        var nonObject = assertThrows(Pan123ApiException.class,
            () -> Pan123Client.parseBody(200, null, "[]"));
        assertTrue(nonObject.isOutcomeUnknown());
    }

    @Test
    void onlyTlsHandshakeFailuresCountAsRequestNotSent() {
        var handshake = new org.springframework.web.reactive.function.client.WebClientRequestException(
            new javax.net.ssl.SSLHandshakeException("handshake failed"),
            org.springframework.http.HttpMethod.POST,
            java.net.URI.create("https://open-api.123pan.com/upload/v2/file/create"),
            new org.springframework.http.HttpHeaders());
        assertTrue(Pan123Client.mapNetworkError(handshake)
            instanceof Pan123RequestNotSentException);

        var tlsReset = new org.springframework.web.reactive.function.client.WebClientRequestException(
            new javax.net.ssl.SSLException("connection reset"),
            org.springframework.http.HttpMethod.POST,
            java.net.URI.create("https://open-api.123pan.com/upload/v2/file/create"),
            new org.springframework.http.HttpHeaders());
        var mappedTlsReset = Pan123Client.mapNetworkError(tlsReset);
        assertTrue(mappedTlsReset instanceof Pan123OutcomeUnknownException);
        assertFalse(mappedTlsReset instanceof Pan123RequestNotSentException);
    }

    @Test
    void blankUploadBaseIsRejected() {
        assertThrows(IllegalArgumentException.class,
            () -> Pan123Client.requireAllowedUploadBase("  "));
        assertThrows(IllegalArgumentException.class,
            () -> Pan123Client.requireAllowedUploadBase("not a uri"));
    }

    @Test
    void pickAllowedUploadBaseHandlesNull() {
        assertTrue(Pan123Client.pickAllowedUploadBase(null).isEmpty());
        assertEquals("https://open-api.123pan.com",
            Pan123Client.pickAllowedUploadBase(List.of(
                "https://OPEN-API.123PAN.COM:443")).orElseThrow());
    }

    @Test
    void http401NonObjectJsonKeepsDefaultMessageAndHeaderTrace() {
        var response = Pan123Client.parseBody(401, "header-trace", "[]");
        assertEquals(401, response.code());
        assertTrue(response.tokenInvalid());
        assertEquals("HTTP 401 Unauthorized", response.message());
        assertEquals("header-trace", response.traceId());
    }

    @Test
    void http429BodiesWithDifferentShapesStayRateLimited() {
        var plain = Pan123Client.parseBody(429, null, "slow down");
        assertEquals(429, plain.code());
        assertEquals("HTTP 429: slow down", plain.message());

        var array = Pan123Client.parseBody(429, null, "[1,2]");
        assertEquals(429, array.code());
        assertEquals("HTTP 429: [1,2]", array.message());

        var broken = Pan123Client.parseBody(429, null, "{broken");
        assertEquals(429, broken.code());
        assertTrue(broken.message().startsWith("HTTP 429: {broken"), broken.message());

        var withData = Pan123Client.parseBody(429, null,
            "{\"message\":\"slow\",\"data\":{\"retry\":1}}");
        assertEquals(429, withData.code());
        assertEquals(1, withData.data().path("retry").asInt());

        var nullData = Pan123Client.parseBody(429, null,
            "{\"message\":\"slow\",\"data\":null}");
        assertEquals(429, nullData.code());
        assertEquals(null, nullData.data());
    }

    @Test
    void jsonArrayOnHttpErrorIsRejectedWithStatusAndOutcomeClassification() {
        var gateway = assertThrows(Pan123ApiException.class,
            () -> Pan123Client.parseBody(502, "t", "[]"));
        assertTrue(gateway.getMessage().contains("HTTP 502: []"), gateway.getMessage());
        assertEquals("t", gateway.getTraceId());
        assertTrue(gateway.isOutcomeUnknown());

        var badRequest = assertThrows(Pan123ApiException.class,
            () -> Pan123Client.parseBody(400, "t", "[]"));
        assertTrue(badRequest.getMessage().contains("HTTP 400: []"), badRequest.getMessage());
        assertFalse(badRequest.isOutcomeUnknown());
    }

    @Test
    void longErrorBodyIsAbbreviated() {
        var body = "x".repeat(250);
        var error = assertThrows(Pan123ApiException.class,
            () -> Pan123Client.parseBody(402, null, body));
        assertTrue(error.getMessage().contains("x".repeat(200) + "..."), error.getMessage());
        assertFalse(error.getMessage().contains("x".repeat(201)), error.getMessage());
    }

    @Test
    void explicitNullCodeUsesDefaultCode() {
        var success = Pan123Client.parseBody(200, null, "{\"code\":null,\"message\":\"ok\"}");
        assertTrue(success.success());
        var failure = Pan123Client.parseBody(400, null, "{\"code\":null,\"message\":\"bad\"}");
        assertFalse(failure.success());
        assertEquals(-1, failure.code());
    }

    @Test
    void webClientResponseExceptionIsMappedWithGatewayClassification() {
        var gateway = org.springframework.web.reactive.function.client.WebClientResponseException
            .create(504, "Gateway Timeout", org.springframework.http.HttpHeaders.EMPTY,
                new byte[0], null);
        var mapped = Pan123Client.mapNetworkError(gateway);
        assertTrue(mapped instanceof Pan123ApiException);
        var api = (Pan123ApiException) mapped;
        assertEquals(-1, api.getCode());
        assertTrue(api.getMessage().contains("HTTP 504"), api.getMessage());
        assertTrue(api.isOutcomeUnknown());

        var badRequest = org.springframework.web.reactive.function.client.WebClientResponseException
            .create(400, "Bad Request", org.springframework.http.HttpHeaders.EMPTY,
                new byte[0], null);
        var mappedBad = (Pan123ApiException) Pan123Client.mapNetworkError(badRequest);
        assertFalse(mappedBad.isOutcomeUnknown());
    }
}