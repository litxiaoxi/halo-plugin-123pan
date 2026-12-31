package cn.litx.pan123;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.LinkedHashMap;
import java.util.Map;
import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.ByteArrayResource;
import org.springframework.http.MediaType;
import org.springframework.http.client.MultipartBodyBuilder;

class Pan123ClientHttpTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private MockWebServer server;
    private Pan123Client client;

    @BeforeEach
    void setUp() throws Exception {
        server = new MockWebServer();
        server.start();
        client = new Pan123Client();
        client.setBaseUrlForTest(server.url("/").toString().replaceAll("/$", ""));
    }

    @AfterEach
    void tearDown() throws Exception {
        server.shutdown();
    }

    private static MockResponse json(int status, String body) {
        return new MockResponse()
            .setResponseCode(status)
            .setHeader("Content-Type", "application/json")
            .setBody(body);
    }

    @Test
    void fetchAccessTokenPostsCredentialsAndParsesExpiry() throws Exception {
        server.enqueue(json(200,
            "{\"code\":0,\"message\":\"ok\",\"data\":{\"accessToken\":\"tok-1\","
                + "\"expiredAt\":\"2027-03-20T17:03:29+08:00\"}}"));

        var token = client.fetchAccessToken(new Pan123Credential("id-1", "sec-1")).block();

        assertNotNull(token);
        assertEquals("tok-1", token.accessToken());
        assertEquals(OffsetDateTime.parse("2027-03-20T17:03:29+08:00").toInstant(),
            token.expiredAt());

        var request = server.takeRequest();
        assertEquals("POST", request.getMethod());
        assertEquals("/api/v1/access_token", request.getPath());
        assertEquals(Pan123Client.PLATFORM_VALUE, request.getHeader("Platform"));
        assertNull(request.getHeader("Authorization"));
        assertTrue(request.getHeader("Content-Type").startsWith("application/json"),
            request.getHeader("Content-Type"));
        var body = MAPPER.readTree(request.getBody().readUtf8());
        assertEquals("id-1", body.path("clientID").asText());
        assertEquals("sec-1", body.path("clientSecret").asText());
    }

    @Test
    void fetchAccessTokenMapsBusinessErrorAndMissingToken() {
        server.enqueue(json(200,
            "{\"code\":401,\"message\":\"invalid client\",\"x-traceID\":\"trace-token\"}"));

        var error = assertThrows(Pan123ApiException.class,
            () -> client.fetchAccessToken(new Pan123Credential("id", "sec")).block());
        assertEquals(401, error.getCode());
        assertTrue(error.getMessage().contains("invalid client"), error.getMessage());
        assertEquals("trace-token", error.getTraceId());

        server.enqueue(json(200, "{\"code\":0,\"data\":{}}"));
        var missing = assertThrows(Pan123ApiException.class,
            () -> client.fetchAccessToken(new Pan123Credential("id", "sec")).block());
        assertEquals(-1, missing.getCode());
        assertTrue(missing.getMessage().contains("缺少 accessToken"), missing.getMessage());
    }

    @Test
    void fetchAccessTokenFallsBackToDefaultExpiryWhenExpiredAtMissing() {
        server.enqueue(json(200, "{\"code\":0,\"data\":{\"accessToken\":\"tok-2\"}}"));

        var before = Instant.now().plusSeconds(3500);
        var token = client.fetchAccessToken(new Pan123Credential("id", "sec")).block();
        var after = Instant.now().plusSeconds(3700);

        assertNotNull(token);
        assertEquals("tok-2", token.accessToken());
        assertFalse(token.expiredAt().isBefore(before));
        assertFalse(token.expiredAt().isAfter(after));
    }

    @Test
    void getSendsPlatformAndBearerHeadersWithEncodedQuery() throws Exception {
        server.enqueue(json(200, "{\"code\":0,\"message\":\"ok\",\"data\":{\"fileList\":[]}}"));

        var query = new LinkedHashMap<String, String>();
        query.put("parentFileId", "10");
        query.put("searchData", "中文 文件");
        query.put("ignored", null);
        var response = client.get("/api/v2/file/list", "tok-1", query).block();

        assertNotNull(response);
        assertTrue(response.success());
        var request = server.takeRequest();
        assertEquals("GET", request.getMethod());
        assertEquals(Pan123Client.PLATFORM_VALUE, request.getHeader("Platform"));
        assertEquals("Bearer tok-1", request.getHeader("Authorization"));
        var url = request.getRequestUrl();
        assertEquals("/api/v2/file/list", url.encodedPath());
        assertEquals("10", url.queryParameter("parentFileId"));
        assertEquals("中文 文件", url.queryParameter("searchData"));
        assertNull(url.queryParameter("ignored"));
        assertFalse(request.getPath().contains("ignored"));
    }

    @Test
    void getWithoutTokenOmitsAuthorizationAndSupportsNullQuery() throws Exception {
        server.enqueue(json(200, "{\"code\":0,\"data\":[]}"));

        var response = client.get("/upload/v2/file/domain", "", null).block();

        assertNotNull(response);
        assertTrue(response.success());
        var request = server.takeRequest();
        assertEquals("/upload/v2/file/domain", request.getPath());
        assertNull(request.getHeader("Authorization"));
        assertEquals(Pan123Client.PLATFORM_VALUE, request.getHeader("Platform"));
    }

    @Test
    void getMapsHttp401ToTokenInvalidResponse() throws Exception {
        server.enqueue(new MockResponse().setResponseCode(401).setBody(""));
        server.enqueue(new MockResponse().setResponseCode(401)
            .setHeader("x-traceID", "header-trace")
            .setBody("{\"message\":\"token expired\"}"));

        var empty = client.get("/api/v2/file/list", "tok", null).block();
        assertNotNull(empty);
        assertEquals(401, empty.code());
        assertTrue(empty.tokenInvalid());
        assertEquals("HTTP 401 Unauthorized", empty.message());

        var json = client.get("/api/v2/file/list", "tok", null).block();
        assertNotNull(json);
        assertEquals(401, json.code());
        assertTrue(json.tokenInvalid());
        assertEquals("token expired", json.message());
        assertEquals("header-trace", json.traceId());
    }

    @Test
    void getMapsHttp429ToRateLimitedResponseWithData() throws Exception {
        server.enqueue(new MockResponse().setResponseCode(429)
            .setHeader("x-traceID", "header-429")
            .setHeader("Content-Type", "application/json")
            .setBody("{\"message\":\"slow\",\"data\":{\"retryAfter\":5}}"));
        server.enqueue(new MockResponse().setResponseCode(429).setBody("plain-rate-limit"));
        server.enqueue(new MockResponse().setResponseCode(429).setBody("[1,2]"));
        server.enqueue(new MockResponse().setResponseCode(429).setBody("{broken"));

        var json = client.get("/api/v2/file/list", "tok", null).block();
        assertNotNull(json);
        assertEquals(429, json.code());
        assertTrue(json.rateLimited());
        assertEquals("slow", json.message());
        assertEquals(5, json.data().path("retryAfter").asInt());
        assertEquals("header-429", json.traceId());

        var plain = client.get("/api/v2/file/list", "tok", null).block();
        assertNotNull(plain);
        assertEquals(429, plain.code());
        assertEquals("HTTP 429: plain-rate-limit", plain.message());

        var array = client.get("/api/v2/file/list", "tok", null).block();
        assertNotNull(array);
        assertEquals(429, array.code());
        assertEquals("HTTP 429: [1,2]", array.message());

        var broken = client.get("/api/v2/file/list", "tok", null).block();
        assertNotNull(broken);
        assertEquals(429, broken.code());
        assertTrue(broken.message().startsWith("HTTP 429: {broken"), broken.message());
    }

    @Test
    void postJsonSendsJsonBodyToRelativeAndAbsoluteUrls() throws Exception {
        server.enqueue(json(200, "{\"code\":0,\"data\":{\"ok\":1}}"));
        server.enqueue(json(200, "{\"code\":0,\"data\":{}}"));

        var first = client.postJson("/upload/v2/file/create", "tok-2",
            Map.of("parentFileID", 10, "filename", "/halo/a.txt")).block();
        assertNotNull(first);
        assertTrue(first.success());
        var request = server.takeRequest();
        assertEquals("POST", request.getMethod());
        assertEquals("/upload/v2/file/create", request.getPath());
        assertEquals(Pan123Client.PLATFORM_VALUE, request.getHeader("Platform"));
        assertEquals("Bearer tok-2", request.getHeader("Authorization"));
        assertTrue(request.getHeader("Content-Type").startsWith("application/json"),
            request.getHeader("Content-Type"));
        var body = MAPPER.readTree(request.getBody().readUtf8());
        assertEquals(10, body.path("parentFileID").asInt());
        assertEquals("/halo/a.txt", body.path("filename").asText());

        var absolute = server.url("/upload/v2/file/complete").toString();
        var second = client.postJson(absolute, null, null).block();
        assertNotNull(second);
        var secondRequest = server.takeRequest();
        assertEquals("/upload/v2/file/complete", secondRequest.getPath());
        assertNull(secondRequest.getHeader("Authorization"));
        assertEquals("{}", secondRequest.getBody().readUtf8());
    }

    @Test
    void postMultipartSendsFileAndFields() throws Exception {
        server.enqueue(json(200, "{\"code\":0,\"data\":{\"fileID\":9001,\"completed\":true}}"));
        var builder = new MultipartBodyBuilder();
        builder.part("file", new ByteArrayResource("hello".getBytes(StandardCharsets.UTF_8)))
            .filename("a.txt")
            .contentType(MediaType.APPLICATION_OCTET_STREAM);
        builder.part("parentFileID", "10");
        builder.part("filename", "a.txt");

        var response = client.postMultipart(
            server.url("/upload/v2/file/single/create").toString(), "tok-3", builder).block();

        assertNotNull(response);
        assertEquals(9001, response.data().path("fileID").asInt());
        var request = server.takeRequest();
        assertEquals("POST", request.getMethod());
        assertEquals("/upload/v2/file/single/create", request.getPath());
        assertEquals(Pan123Client.PLATFORM_VALUE, request.getHeader("Platform"));
        assertEquals("Bearer tok-3", request.getHeader("Authorization"));
        assertTrue(request.getHeader("Content-Type").startsWith("multipart/form-data"),
            request.getHeader("Content-Type"));
        var body = request.getBody().readUtf8();
        assertTrue(body.contains("name=\"parentFileID\""), body);
        assertTrue(body.contains("name=\"filename\""), body);
        assertTrue(body.contains("filename=\"a.txt\""), body);
        assertTrue(body.contains("hello"), body);
    }

    @Test
    void responseTraceIdFallsBackToHeaderAndGatewayErrorIsOutcomeUnknown() {
        server.enqueue(json(500, "{\"code\":500,\"message\":\"busy\"}"));
        server.enqueue(new MockResponse().setResponseCode(502)
            .setHeader("x-traceID", "header-502")
            .setBody("<html>bad gateway</html>"));

        var response = client.postJson("/upload/v2/file/create", "tok", Map.of()).block();
        assertNotNull(response);
        assertFalse(response.success());
        assertEquals(500, response.code());
        assertTrue(response.outcomeUnknown());

        var gateway = assertThrows(Pan123ApiException.class,
            () -> client.postJson("/upload/v2/file/create", "tok", Map.of()).block());
        assertTrue(gateway.isOutcomeUnknown());
        assertEquals("header-502", gateway.getTraceId());
        assertTrue(gateway.getMessage().contains("HTTP 502"), gateway.getMessage());
    }
}
