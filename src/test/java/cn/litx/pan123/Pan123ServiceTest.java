package cn.litx.pan123;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.ByteArrayResource;
import org.springframework.core.io.FileSystemResource;
import org.springframework.http.client.MultipartBodyBuilder;
import org.springframework.util.DigestUtils;
import reactor.core.publisher.Mono;

class Pan123ServiceTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final Pan123Credential CREDENTIAL = new Pan123Credential("cid", "csecret");
    private static final String UPLOAD_BASE = "https://openapi-upload.123242.com";
    private static final String LONG_URL = "https://1843810803.cdn.123clouddisk.com/1843810803/"
        + "%E8%87%AA%E7%94%A8%E7%A9%BA%E9%97%B4/CDN/a.jpg";

    static final class FakeClient extends Pan123Client {

        record Request(String kind, String path, String token, Map<String, String> query,
                       Object body, MultipartBodyBuilder multipart) {
        }

        final List<Request> requests = new CopyOnWriteArrayList<>();
        Function<Request, Mono<Pan123Response>> handler = request -> Mono.error(
            new AssertionError("unexpected request: " + request));
        Function<Pan123Credential, Mono<AccessToken>> tokenHandler = credential -> Mono.just(
            new AccessToken("token-" + tokenCalls(), Instant.now().plusSeconds(3600)));
        int tokenCalls;

        int tokenCalls() {
            return ++tokenCalls;
        }

        @Override
        public Mono<AccessToken> fetchAccessToken(Pan123Credential credential) {
            return tokenHandler.apply(credential);
        }

        @Override
        public Mono<Pan123Response> get(String path, String token, Map<String, String> query) {
            var request = new Request("GET", path, token,
                query == null ? Map.of() : new LinkedHashMap<>(query), null, null);
            requests.add(request);
            return handler.apply(request);
        }

        @Override
        public Mono<Pan123Response> postJson(String pathOrUrl, String token, Object body) {
            var request = new Request("POST_JSON", pathOrUrl, token, Map.of(), body, null);
            requests.add(request);
            return handler.apply(request);
        }

        @Override
        public Mono<Pan123Response> postMultipart(String url, String token,
                                                  MultipartBodyBuilder builder) {
            var request = new Request("POST_MULTIPART", url, token, Map.of(), null, builder);
            requests.add(request);
            return handler.apply(request);
        }
    }

    private final FakeClient client = new FakeClient();
    private final Pan123Service service =
        new Pan123Service(client, new Pan123TokenManager(client));

    private static JsonNode json(String value) {
        try {
            return MAPPER.readTree(value);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static Pan123Response ok(String dataJson) {
        return new Pan123Response(0, "ok", dataJson == null ? null : json(dataJson), "trace-ok");
    }

    private static Pan123Response error(int code, String message) {
        return new Pan123Response(code, message, null, "trace-err");
    }

    private static Map<String, Object> multipartValues(MultipartBodyBuilder builder) {
        var values = new LinkedHashMap<String, Object>();
        builder.build().forEach((key, entities) -> {
            if (!entities.isEmpty()) {
                values.put(key, entities.getFirst().getBody());
            }
        });
        return values;
    }

    // ---------------------------------------------------------------- token & retry

    @Test
    void tokenIsReusedAcrossRequests() {
        client.handler = request -> Mono.just(ok("{\"fileList\":[],\"lastFileId\":-1}"));
        service.listFiles(CREDENTIAL, 0, 10, null, null).block();
        service.listFiles(CREDENTIAL, 0, 10, null, null).block();
        assertEquals(1, client.tokenCalls);
        assertEquals("token-1", client.requests.get(0).token());
        assertEquals("token-1", client.requests.get(1).token());
    }

    @Test
    void tokenInvalidRefreshesOnceAndRetries() {
        client.handler = request -> {
            if (client.requests.size() == 1) {
                return Mono.just(error(401, "token expired"));
            }
            return Mono.just(ok("{\"fileList\":[],\"lastFileId\":-1}"));
        };
        var result = service.listFiles(CREDENTIAL, 0, 10, null, null).block();
        assertNotNull(result);
        assertEquals(2, client.tokenCalls);
        assertEquals(2, client.requests.size());
        assertEquals("token-1", client.requests.get(0).token());
        assertEquals("token-2", client.requests.get(1).token());
    }

    @Test
    void tokenInvalidFailsAfterSingleRetry() {
        client.handler = request -> Mono.just(error(40140116, "token expired"));
        var exception = assertThrows(Pan123ApiException.class,
            () -> service.listFiles(CREDENTIAL, 0, 10, null, null).block());
        assertEquals(40140116, exception.getCode());
        assertEquals(2, client.tokenCalls);
        assertEquals(2, client.requests.size());
    }

    @Test
    void rateLimitedRetriesWithBackoffThenSucceeds() {
        client.handler = request -> client.requests.size() == 1
            ? Mono.just(error(429, "too many requests"))
            : Mono.just(ok("{\"fileList\":[],\"lastFileId\":-1}"));
        var result = service.listFiles(CREDENTIAL, 0, 10, null, null).block();
        assertNotNull(result);
        assertEquals(2, client.requests.size());
    }

    @Test
    void rateLimitedGivesUpAfterMaxRetries() {
        client.handler = request -> Mono.just(error(429, "too many requests"));
        var exception = assertThrows(Pan123ApiException.class,
            () -> service.listFiles(CREDENTIAL, 0, 10, null, null).block());
        assertEquals(429, exception.getCode());
        assertEquals(3, client.requests.size());
    }

    @Test
    void networkErrorIsMappedToReadableError() {
        client.handler = request -> Mono.error(new java.util.concurrent.TimeoutException("slow"));
        var exception = assertThrows(IllegalStateException.class,
            () -> service.listFiles(CREDENTIAL, 0, 10, null, null).block());
        assertTrue(exception.getMessage().contains("超时"), exception.getMessage());
    }

    @Test
    void tokenFetchConnectionFailureIsNotClassifiedAsRequestNotSentOrUnknownOutcome() {
        client.tokenHandler = credential -> Mono.error(
            new org.springframework.web.reactive.function.client.WebClientRequestException(
                new java.net.ConnectException("refused"),
                org.springframework.http.HttpMethod.POST,
                java.net.URI.create("https://open-api.123pan.com/api/v1/access_token"),
                new org.springframework.http.HttpHeaders()));
        var exception = assertThrows(IllegalStateException.class,
            () -> service.listFiles(CREDENTIAL, 0, 10, null, null).block());
        assertFalse(exception instanceof Pan123RequestNotSentException);
        assertFalse(Pan123Client.isUnknownOutcome(exception));
    }

    @Test
    void tokenFetchTimeoutIsNotClassifiedAsUnknownOutcome() {
        client.tokenHandler = credential -> Mono.error(
            new java.util.concurrent.TimeoutException("token timeout"));
        var exception = assertThrows(IllegalStateException.class,
            () -> service.listFiles(CREDENTIAL, 0, 10, null, null).block());
        assertFalse(exception instanceof Pan123RequestNotSentException);
        assertFalse(Pan123Client.isUnknownOutcome(exception));
    }

    @Test
    void tokenFetchGatewayErrorIsMappedToPlainIllegalStateException() {
        // token 接口返回 502 非 JSON 响应时 parseBody 抛出 outcomeUnknown=true 的 ApiException
        client.tokenHandler = credential -> Mono.error(
            new Pan123ApiException(-1, "123 云盘接口返回 HTTP 502: <html>bad gateway</html>",
                "trace-502", true));
        var exception = assertThrows(IllegalStateException.class,
            () -> service.listFiles(CREDENTIAL, 0, 10, null, null).block());
        assertFalse(((Throwable) exception) instanceof Pan123ApiException);
        assertFalse(exception instanceof Pan123RequestNotSentException);
        assertFalse(exception instanceof Pan123OutcomeUnknownException);
        assertFalse(Pan123Client.isUnknownOutcome(exception));
        assertTrue(client.requests.isEmpty());
    }

    @Test
    void tokenFetchBusinessErrorIsMappedToPlainIllegalStateException() {
        client.tokenHandler = credential -> Mono.error(
            new Pan123ApiException(401, "获取 access_token 失败: invalid client", "trace-1"));
        var exception = assertThrows(IllegalStateException.class,
            () -> service.listFiles(CREDENTIAL, 0, 10, null, null).block());
        assertFalse(((Throwable) exception) instanceof Pan123ApiException);
        assertFalse(Pan123Client.isUnknownOutcome(exception));
        assertTrue(client.requests.isEmpty());
    }

    // ---------------------------------------------------------------- upload domain

    @Test
    void uploadDomainIsValidatedAndCached() {
        client.handler = request -> Mono.just(ok(
            "[\"http://openapi-upload.123242.com\",\"https://evil.example.com\","
                + "\"https://openapi-upload.123242.com/\"]"));
        var first = service.getUploadDomain(CREDENTIAL).block();
        var second = service.getUploadDomain(CREDENTIAL).block();
        assertEquals(UPLOAD_BASE, first);
        assertEquals(UPLOAD_BASE, second);
        assertEquals(1, client.requests.size());
        assertEquals("GET", client.requests.get(0).kind());
        assertEquals("/upload/v2/file/domain", client.requests.get(0).path());
    }

    @Test
    void uploadDomainFallsBackToOpenApiBaseWithoutAllowedServer() {
        client.handler = request -> Mono.just(ok("[\"http://openapi-upload.123242.com\"]"));
        var domain = service.getUploadDomain(CREDENTIAL).block();
        assertEquals(Pan123Client.BASE_URL, domain);
    }

    @Test
    void uploadDomainFallsBackToOpenApiBaseOnApiFailure() {
        client.handler = request -> Mono.just(error(500, "domain unavailable"));
        var domain = service.getUploadDomain(CREDENTIAL).block();
        assertEquals(Pan123Client.BASE_URL, domain);
    }

    @Test
    void concurrentStale401ReusesTokenRefreshedByAnotherRequest() {
        var unauthorized = new int[] {0};
        client.handler = request -> {
            if ("token-1".equals(request.token())) {
                var failed = Mono.just(error(401, "token expired"));
                // 第二个请求的 401 稍晚到达，此时第一个请求已完成刷新
                return ++unauthorized[0] == 2
                    ? failed.delayElement(java.time.Duration.ofMillis(200))
                    : failed;
            }
            return Mono.just(ok("{\"fileList\":[],\"lastFileId\":-1}"));
        };

        var results = reactor.core.publisher.Flux.merge(
                service.listFiles(CREDENTIAL, 0, 10, null, null),
                service.listFiles(CREDENTIAL, 0, 10, null, null))
            .collectList().block();

        assertNotNull(results);
        assertEquals(2, results.size());
        assertEquals(2, client.tokenCalls);
    }

    // ---------------------------------------------------------------- single upload

    @Test
    void singleUploadSendsAllMultipartFields() throws Exception {
        var content = "hello pan123".getBytes(StandardCharsets.UTF_8);
        var temp = Files.createTempFile("pan123-service-test-", ".txt");
        try {
            Files.write(temp, content);
            var md5 = DigestUtils.md5DigestAsHex(content);
            client.handler = request -> Mono.just(ok("{\"fileID\":9001,\"completed\":true}"));

            var result = service.singleUpload(CREDENTIAL, UPLOAD_BASE, 10L,
                "/halo/photo.png", true, 1L, 3, temp, "photo.png", md5, content.length).block();

            assertNotNull(result);
            assertEquals(9001L, result.fileId());

            var request = client.requests.getFirst();
            assertEquals("POST_MULTIPART", request.kind());
            assertEquals(UPLOAD_BASE + "/upload/v2/file/single/create", request.path());
            assertEquals("token-1", request.token());
            var parts = multipartValues(request.multipart());
            assertEquals("10", parts.get("parentFileID"));
            assertEquals("/halo/photo.png", parts.get("filename"));
            assertEquals(md5, parts.get("etag"));
            assertEquals(String.valueOf(content.length), parts.get("size"));
            assertEquals("1", parts.get("duplicate"));
            assertEquals("true", parts.get("containDir"));
            assertEquals("3", parts.get("spaceType"));
            assertTrue(parts.get("file") instanceof FileSystemResource);
        } finally {
            Files.deleteIfExists(temp);
        }
    }

    @Test
    void singleUploadBytesSendsByteArrayResource() {
        var content = "hello".getBytes(StandardCharsets.UTF_8);
        client.handler = request -> Mono.just(ok("{\"fileID\":9002,\"completed\":true}"));

        var result = service.singleUploadBytes(CREDENTIAL, UPLOAD_BASE, 10L, "small.txt", false,
            null, null, content, "small.txt", DigestUtils.md5DigestAsHex(content),
            content.length).block();

        assertNotNull(result);
        assertEquals(9002L, result.fileId());
        var parts = multipartValues(client.requests.getFirst().multipart());
        assertTrue(parts.get("file") instanceof ByteArrayResource);
        assertEquals(String.valueOf(content.length), parts.get("size"));
    }

    @Test
    void singleUploadOmitsOptionalFieldsAndReadsFilenameFromHeaders() throws Exception {
        var content = "x".getBytes(StandardCharsets.UTF_8);
        var temp = Files.createTempFile("pan123-service-test-", ".txt");
        try {
            Files.write(temp, content);
            client.handler = request -> Mono.just(ok("{\"fileID\":1,\"completed\":true}"));

            service.singleUpload(CREDENTIAL, UPLOAD_BASE, 0L, "x.txt", false, null, null,
                temp, "x.txt", DigestUtils.md5DigestAsHex(content), content.length).block();

            var builder = client.requests.getFirst().multipart();
            var built = builder.build();
            assertFalse(built.containsKey("duplicate"));
            assertFalse(built.containsKey("containDir"));
            assertFalse(built.containsKey("spaceType"));
            var filePart = built.getFirst("file");
            assertNotNull(filePart);
            assertEquals("x.txt",
                filePart.getHeaders().getContentDisposition().getFilename());
        } finally {
            Files.deleteIfExists(temp);
        }
    }

    @Test
    void singleUploadRecoversIncompleteResponseViaFileList() throws Exception {
        var temp = Files.createTempFile("pan123-service-test-", ".txt");
        try {
            Files.writeString(temp, "x");
            client.handler = request -> {
                if (request.path().contains("single/create")) {
                    return Mono.just(ok("{\"fileID\":0,\"completed\":false}"));
                }
                if (request.path().equals("/api/v2/file/list")) {
                    assertEquals("10", request.query().get("parentFileId"));
                    return Mono.just(ok("""
                        {"lastFileId":-1,"fileList":[
                          {"fileId":4242,"filename":"x.txt","type":0,"size":1,"etag":"md5",
                           "trashed":0,"parentFileId":10}
                        ]}
                        """));
                }
                return Mono.error(new AssertionError("unexpected " + request.path()));
            };
            var result = service.singleUpload(CREDENTIAL, UPLOAD_BASE, 10L, "x.txt", false, null,
                null, temp, "x.txt", "md5", 1, Optional.of(Set.of())).block();
            assertNotNull(result);
            assertEquals(4242L, result.fileId());
            assertFalse(result.preExisting());
            assertEquals(2, client.requests.size());
        } finally {
            Files.deleteIfExists(temp);
        }
    }

    @Test
    void singleUploadRecoversIncompleteResponseInsideDirectory() throws Exception {
        var content = "hello".getBytes(StandardCharsets.UTF_8);
        var temp = Files.createTempFile("pan123-service-test-", ".txt");
        try {
            Files.write(temp, content);
            client.handler = request -> {
                if (request.path().contains("single/create")) {
                    return Mono.just(ok("{\"fileID\":0,\"completed\":false}"));
                }
                if (request.path().equals("/api/v2/file/list")
                    && "10".equals(request.query().get("parentFileId"))) {
                    return Mono.just(ok("""
                        {"lastFileId":-1,"fileList":[
                          {"fileId":20,"filename":"dir","type":1,"size":0,"etag":"",
                           "trashed":0,"parentFileId":10}
                        ]}
                        """));
                }
                if (request.path().equals("/api/v2/file/list")
                    && "20".equals(request.query().get("parentFileId"))) {
                    return Mono.just(ok("""
                        {"lastFileId":-1,"fileList":[
                          {"fileId":4243,"filename":"x.txt","type":0,"size":5,"etag":"md5",
                           "trashed":0,"parentFileId":20}
                        ]}
                        """));
                }
                return Mono.error(new AssertionError("unexpected " + request));
            };
            var result = service.singleUpload(CREDENTIAL, UPLOAD_BASE, 10L, "/dir/x.txt", true,
                null, null, temp, "x.txt", "md5", content.length, Optional.of(Set.of())).block();
            assertNotNull(result);
            assertEquals(4243L, result.fileId());
            assertEquals(3, client.requests.size());
        } finally {
            Files.deleteIfExists(temp);
        }
    }

    @Test
    void singleUploadRecoveryRejectsBlankEtagWhenExpectedEtagPresent() throws Exception {
        var temp = Files.createTempFile("pan123-service-test-", ".txt");
        try {
            Files.writeString(temp, "x");
            client.handler = request -> {
                if (request.path().contains("single/create")) {
                    return Mono.just(ok("{\"fileID\":0,\"completed\":false}"));
                }
                return Mono.just(ok("""
                    {"lastFileId":-1,"fileList":[
                      {"fileId":9999,"filename":"x.txt","type":0,"size":1,"etag":"",
                       "trashed":0,"parentFileId":10}
                    ]}
                    """));
            };
            var exception = assertThrows(Pan123ApiException.class,
                () -> service.singleUpload(CREDENTIAL, UPLOAD_BASE, 10L, "x.txt", false, null,
                    null, temp, "x.txt", "expected-md5", 1, Optional.of(Set.of())).block());
            assertTrue(exception.getMessage().contains("未完成"), exception.getMessage());
        } finally {
            Files.deleteIfExists(temp);
        }
    }

    @Test
    void recoverUploadedFileIdRequiresMatchingEtag() {
        client.handler = request -> Mono.just(ok("""
            {"lastFileId":-1,"fileList":[
              {"fileId":8888,"filename":"photo.png","type":0,"size":5,"etag":"other",
               "trashed":0,"parentFileId":10}
            ]}
            """));
        var recovered = service.recoverUploadedFile(CREDENTIAL, 10L, "photo.png", false,
            null, "expected", 5, Set.of(), null).block();
        assertEquals(null, recovered);
    }

    @Test
    void recoverUploadedFileIdExcludesPreExistingFileIds() {
        client.handler = request -> Mono.just(ok("""
            {"lastFileId":-1,"fileList":[
              {"fileId":123,"filename":"photo.png","type":0,"size":5,"etag":"expected",
               "trashed":0,"parentFileId":10},
              {"fileId":456,"filename":"photo.png","type":0,"size":5,"etag":"expected",
               "trashed":0,"parentFileId":10}
            ]}
            """));
        var recovered = service.recoverUploadedFile(CREDENTIAL, 10L, "photo.png", false,
            null, "expected", 5, Set.of(123L), null).block();
        assertNotNull(recovered);
        assertEquals(456L, recovered.fileId());
        assertFalse(recovered.preExisting());
    }

    @Test
    void singleUploadRecoveryExcludesPreExistingFileIds() throws Exception {
        var temp = Files.createTempFile("pan123-service-test-", ".txt");
        try {
            Files.writeString(temp, "x");
            client.handler = request -> {
                if (request.path().contains("single/create")) {
                    return Mono.just(ok("{\"fileID\":0,\"completed\":false}"));
                }
                return Mono.just(ok("""
                    {"lastFileId":-1,"fileList":[
                      {"fileId":123,"filename":"x.txt","type":0,"size":1,"etag":"md5",
                       "trashed":0,"parentFileId":10},
                      {"fileId":456,"filename":"x.txt","type":0,"size":1,"etag":"md5",
                       "trashed":0,"parentFileId":10}
                    ]}
                    """));
            };
            var result = service.singleUpload(CREDENTIAL, UPLOAD_BASE, 10L, "x.txt", false, null,
                null, temp, "x.txt", "md5", 1, Optional.of(Set.of(123L))).block();
            assertNotNull(result);
            assertEquals(456L, result.fileId());
        } finally {
            Files.deleteIfExists(temp);
        }
    }

    @Test
    void singleUploadOverwriteRecoversPreExistingFileUpdatedInPlace() throws Exception {
        var temp = Files.createTempFile("pan123-service-test-", ".txt");
        try {
            Files.writeString(temp, "x");
            client.handler = request -> {
                if (request.path().contains("single/create")) {
                    return Mono.just(ok("{\"fileID\":0,\"completed\":false}"));
                }
                return Mono.just(ok("""
                    {"lastFileId":-1,"fileList":[
                      {"fileId":123,"filename":"x.txt","type":0,"size":1,"etag":"md5",
                       "trashed":0,"parentFileId":10}
                    ]}
                    """));
            };
            var result = service.singleUpload(CREDENTIAL, UPLOAD_BASE, 10L, "x.txt", false, 2L,
                null, temp, "x.txt", "md5", 1, Optional.of(Set.of(123L))).block();
            assertNotNull(result);
            assertEquals(123L, result.fileId());
            assertTrue(result.preExisting());
            // 先跑满重试周期等待可能的新文件，再回退到命中排除集合的已有文件
            assertEquals(1 + 5, client.requests.size());
        } finally {
            Files.deleteIfExists(temp);
        }
    }

    @Test
    void singleUploadIncompleteDoesNotTrashPreExistingFileFromSnapshot() throws Exception {
        var temp = Files.createTempFile("pan123-service-test-", ".txt");
        try {
            Files.writeString(temp, "x");
            client.handler = request -> {
                if (request.path().contains("single/create")) {
                    return Mono.just(ok("{\"fileID\":123,\"completed\":false}"));
                }
                if (request.path().equals("/api/v2/file/list")) {
                    return Mono.error(new Pan123OutcomeUnknownException("list failed", null));
                }
                return Mono.just(ok("{}"));
            };
            var exception = assertThrows(Pan123ApiException.class,
                () -> service.singleUpload(CREDENTIAL, UPLOAD_BASE, 10L, "x.txt", false, 2L,
                    null, temp, "x.txt", "md5", 1, Optional.of(Set.of(123L))).block());
            assertTrue(exception.getMessage().contains("未完成"), exception.getMessage());
            assertTrue(client.requests.stream()
                .noneMatch(request -> "/api/v1/file/trash".equals(request.path())));
        } finally {
            Files.deleteIfExists(temp);
        }
    }

    @Test
    void singleUploadIncompleteOverwriteWithoutSnapshotDoesNotTrash() throws Exception {
        var temp = Files.createTempFile("pan123-service-test-", ".txt");
        try {
            Files.writeString(temp, "x");
            client.handler = request -> {
                if (request.path().contains("single/create")) {
                    return Mono.just(ok("{\"fileID\":123,\"completed\":false}"));
                }
                return Mono.error(new AssertionError("unexpected " + request.path()));
            };
            var exception = assertThrows(Pan123ApiException.class,
                () -> service.singleUpload(CREDENTIAL, UPLOAD_BASE, 10L, "x.txt", false, 2L,
                    null, temp, "x.txt", "md5", 1, Optional.empty()).block());
            assertTrue(exception.getMessage().contains("未完成"), exception.getMessage());
            assertTrue(client.requests.stream()
                .noneMatch(request -> "/api/v1/file/trash".equals(request.path())));
        } finally {
            Files.deleteIfExists(temp);
        }
    }

    @Test
    void singleUploadRecoveryRetriesWhenDirectoryNotYetVisible() throws Exception {
        var temp = Files.createTempFile("pan123-service-test-", ".txt");
        try {
            Files.writeString(temp, "x");
            var rootLookups = new AtomicInteger();
            client.handler = request -> {
                if (request.path().contains("single/create")) {
                    return Mono.just(ok("{\"fileID\":0,\"completed\":false}"));
                }
                if ("10".equals(request.query().get("parentFileId"))) {
                    if (rootLookups.incrementAndGet() == 1) {
                        return Mono.just(ok("{\"lastFileId\":-1,\"fileList\":[]}"));
                    }
                    return Mono.just(ok("""
                        {"lastFileId":-1,"fileList":[
                          {"fileId":20,"filename":"dir","type":1,"size":0,"etag":"",
                           "trashed":0,"parentFileId":10}
                        ]}
                        """));
                }
                return Mono.just(ok("""
                    {"lastFileId":-1,"fileList":[
                      {"fileId":4245,"filename":"x.txt","type":0,"size":1,"etag":"md5",
                       "trashed":0,"parentFileId":20}
                    ]}
                    """));
            };
            var result = service.singleUpload(CREDENTIAL, UPLOAD_BASE, 10L, "/dir/x.txt", true,
                null, null, temp, "x.txt", "md5", 1, Optional.of(Set.of())).block();
            assertNotNull(result);
            assertEquals(4245L, result.fileId());
            assertEquals(2, rootLookups.get());
        } finally {
            Files.deleteIfExists(temp);
        }
    }

    @Test
    void singleUploadRecoversUnknownOutcomeOnRetryAfterRequestNotSent() throws Exception {
        var temp = Files.createTempFile("pan123-service-test-", ".txt");
        try {
            Files.writeString(temp, "x");
            var uploadAttempts = new int[] {0};
            client.handler = request -> {
                if (request.path().contains("single/create")) {
                    uploadAttempts[0]++;
                    if (uploadAttempts[0] == 1) {
                        return Mono.error(new Pan123RequestNotSentException("refused",
                            new java.net.ConnectException("refused")));
                    }
                    return Mono.error(new Pan123OutcomeUnknownException("response lost", null));
                }
                if (request.path().equals("/api/v2/file/list")) {
                    return Mono.just(ok("""
                        {"lastFileId":-1,"fileList":[
                          {"fileId":4246,"filename":"x.txt","type":0,"size":1,"etag":"md5",
                           "trashed":0,"parentFileId":10}
                        ]}
                        """));
                }
                return Mono.error(new AssertionError("unexpected " + request.path()));
            };
            var result = service.singleUpload(CREDENTIAL, UPLOAD_BASE, 10L, "x.txt", false, 1L,
                null, temp, "x.txt", "md5", 1, Optional.of(Set.of())).block();
            assertNotNull(result);
            assertEquals(4246L, result.fileId());
            assertEquals(2, uploadAttempts[0]);
        } finally {
            Files.deleteIfExists(temp);
        }
    }

    @Test
    void findExistingUploadFileIdsReturnsUntrashedMatchingFiles() {
        client.handler = request -> Mono.just(ok("""
            {"lastFileId":-1,"fileList":[
              {"fileId":1,"filename":"photo.png","type":0,"size":5,"etag":"a","trashed":0,
               "parentFileId":10},
              {"fileId":2,"filename":"photo.png","type":0,"size":5,"etag":"b","trashed":1,
               "parentFileId":10},
              {"fileId":3,"filename":"other.png","type":0,"size":5,"etag":"c","trashed":0,
               "parentFileId":10}
            ]}
            """));
        var ids = service.findExistingUploadFileIds(CREDENTIAL, 10L, "photo.png", false, null)
            .block();
        assertEquals(List.of(1L), ids);
    }

    @Test
    void findExistingUploadFileIdsReturnsEmptyWhenTargetFolderMissing() {
        client.handler = request -> Mono.just(ok("{\"lastFileId\":-1,\"fileList\":[]}"));
        // 目标目录不存在时其中不可能已有同名文件，应返回可用（空）快照
        var ids = service.findExistingUploadFileIds(CREDENTIAL, 10L, "/missing/photo.png", true,
            null).block();
        assertEquals(List.of(), ids);
    }

    @Test
    void recoverUploadedFileOverwriteFallsBackToPreExistingOnlyAfterRetries() {
        client.handler = request -> Mono.just(ok("""
            {"lastFileId":-1,"fileList":[
              {"fileId":123,"filename":"photo.png","type":0,"size":5,"etag":"md5",
               "trashed":0,"parentFileId":10}
            ]}
            """));
        var recovered = service.recoverUploadedFile(CREDENTIAL, 10L, "photo.png", false, null,
            "md5", 5, Set.of(123L), Pan123Service.DUPLICATE_OVERWRITE).block();
        assertNotNull(recovered);
        assertEquals(123L, recovered.fileId());
        assertTrue(recovered.preExisting());
        assertEquals(5, client.requests.size());
    }

    @Test
    void recoveryStopsListingAfterFirstOwnedMatch() {
        client.handler = request -> {
            var lastFileId = request.query().get("lastFileId");
            if (lastFileId == null) {
                return Mono.just(ok("""
                    {"lastFileId":2,"fileList":[
                      {"fileId":456,"filename":"photo.png","type":0,"size":5,"etag":"md5",
                       "trashed":0,"parentFileId":10},
                      {"fileId":2,"filename":"other.png","type":0,"size":1,"etag":"x",
                       "trashed":0,"parentFileId":10}
                    ]}
                    """));
            }
            return Mono.error(new AssertionError("后续分页不应被列举"));
        };
        var recovered = service.recoverUploadedFile(CREDENTIAL, 10L, "photo.png", false, null,
            "md5", 5, Set.of(123L), Pan123Service.DUPLICATE_OVERWRITE).block();
        assertNotNull(recovered);
        assertEquals(456L, recovered.fileId());
        assertFalse(recovered.preExisting());
        assertEquals(1, client.requests.size());
    }

    @Test
    void recoverUploadedFilePrefersNewlyCreatedOverPreExistingFile() {
        client.handler = request -> Mono.just(ok("""
            {"lastFileId":-1,"fileList":[
              {"fileId":123,"filename":"photo.png","type":0,"size":5,"etag":"md5",
               "trashed":0,"parentFileId":10},
              {"fileId":456,"filename":"photo.png","type":0,"size":5,"etag":"md5",
               "trashed":0,"parentFileId":10}
            ]}
            """));
        var recovered = service.recoverUploadedFile(CREDENTIAL, 10L, "photo.png", false, null,
            "md5", 5, Set.of(123L), Pan123Service.DUPLICATE_OVERWRITE).block();
        assertNotNull(recovered);
        assertEquals(456L, recovered.fileId());
        assertFalse(recovered.preExisting());
    }

    @Test
    void singleUploadConvenienceOverloadDoesNotRecoverWithoutSnapshot() throws Exception {
        var temp = Files.createTempFile("pan123-service-test-", ".txt");
        try {
            Files.writeString(temp, "x");
            client.handler = request -> {
                if (request.path().contains("single/create")) {
                    return Mono.just(ok("{\"fileID\":0,\"completed\":false}"));
                }
                return Mono.error(new AssertionError("unexpected " + request.path()));
            };
            var exception = assertThrows(Pan123ApiException.class,
                () -> service.singleUpload(CREDENTIAL, UPLOAD_BASE, 10L, "x.txt", false, null,
                    null, temp, "x.txt", "md5", 1).block());
            assertTrue(exception.getMessage().contains("未完成"), exception.getMessage());
            assertEquals(1, client.requests.size());
        } finally {
            Files.deleteIfExists(temp);
        }
    }

    @Test
    void recoveryResolvesFolderOnceAcrossRetries() {
        var parentCalls = new ConcurrentHashMap<String, AtomicInteger>();
        client.handler = request -> {
            var parent = request.query().get("parentFileId");
            parentCalls.computeIfAbsent(parent, key -> new AtomicInteger()).incrementAndGet();
            if ("10".equals(parent)) {
                return Mono.just(ok("""
                    {"lastFileId":-1,"fileList":[
                      {"fileId":20,"filename":"dir","type":1,"size":0,"etag":"","trashed":0,
                       "parentFileId":10}
                    ]}
                    """));
            }
            return Mono.just(ok("{\"lastFileId\":-1,\"fileList\":[]}"));
        };
        var recovered = service.recoverUploadedFile(CREDENTIAL, 10L, "/dir/x.txt", true, null,
            "md5", 5, Set.of(), null).block();
        assertEquals(null, recovered);
        assertEquals(1, parentCalls.get("10").get());
        assertEquals(5, parentCalls.get("20").get());
    }

    @Test
    void singleUploadRetriesWithoutRecoveryWhenRequestNotSent() throws Exception {
        var temp = Files.createTempFile("pan123-service-test-", ".txt");
        try {
            Files.writeString(temp, "x");
            var uploadAttempts = new int[] {0};
            client.handler = request -> {
                if (request.path().contains("single/create")) {
                    uploadAttempts[0]++;
                    if (uploadAttempts[0] == 1) {
                        return Mono.error(new Pan123RequestNotSentException("refused",
                            new java.net.ConnectException("refused")));
                    }
                    return Mono.just(ok("{\"fileID\":78,\"completed\":true}"));
                }
                return Mono.error(new AssertionError("unexpected " + request.path()));
            };
            var result = service.singleUpload(CREDENTIAL, UPLOAD_BASE, 10L, "x.txt", false, 1L,
                null, temp, "x.txt", "md5", 1).block();
            assertNotNull(result);
            assertEquals(78L, result.fileId());
            assertEquals(2, uploadAttempts[0]);
            var uploads = client.requests.stream()
                .filter(request -> request.path().contains("single/create"))
                .toList();
            // 请求未发出，远端没有文件，重试保留原 duplicate 参数
            assertEquals("1", multipartValues(uploads.get(0).multipart()).get("duplicate"));
            assertEquals("1", multipartValues(uploads.get(1).multipart()).get("duplicate"));
        } finally {
            Files.deleteIfExists(temp);
        }
    }

    @Test
    void singleUploadRecoversWhenGatewayErrorOutcomeUnknown() throws Exception {
        var temp = Files.createTempFile("pan123-service-test-", ".txt");
        try {
            Files.writeString(temp, "x");
            var uploadAttempts = new int[] {0};
            client.handler = request -> {
                if (request.path().contains("single/create")) {
                    uploadAttempts[0]++;
                    return Mono.error(new Pan123ApiException(-1, "HTTP 504", null, true));
                }
                if (request.path().equals("/api/v2/file/list")) {
                    return Mono.just(ok("""
                        {"lastFileId":-1,"fileList":[
                          {"fileId":4244,"filename":"x.txt","type":0,"size":1,"etag":"md5",
                           "trashed":0,"parentFileId":10}
                        ]}
                        """));
                }
                return Mono.error(new AssertionError("unexpected " + request.path()));
            };
            var result = service.singleUpload(CREDENTIAL, UPLOAD_BASE, 10L, "x.txt", false, 1L,
                null, temp, "x.txt", "md5", 1, Optional.of(Set.of())).block();
            assertNotNull(result);
            assertEquals(4244L, result.fileId());
            // 结果未知时先恢复，恢复成功不再重试上传
            assertEquals(1, uploadAttempts[0]);
        } finally {
            Files.deleteIfExists(temp);
        }
    }

    @Test
    void singleUploadFailsWhenNotCompletedAndCannotRecover() throws Exception {
        var temp = Files.createTempFile("pan123-service-test-", ".txt");
        try {
            Files.writeString(temp, "x");
            client.handler = request -> {
                if (request.path().equals("/api/v1/file/trash")) {
                    return Mono.just(ok("{}"));
                }
                if (request.path().contains("single/create")) {
                    return Mono.just(ok("{\"fileID\":1,\"completed\":false}"));
                }
                return Mono.just(ok("{\"lastFileId\":-1,\"fileList\":[]}"));
            };
            var exception = assertThrows(Pan123ApiException.class,
                () -> service.singleUpload(CREDENTIAL, UPLOAD_BASE, 0L, "x.txt", false, null,
                    null, temp, "x.txt", "md5", 1, Optional.of(Set.of())).block());
            assertTrue(exception.getMessage().contains("未完成"), exception.getMessage());
            var last = client.requests.getLast();
            assertEquals("/api/v1/file/trash", last.path());
            assertEquals(Map.of("fileIDs", List.of(1L)), last.body());
        } finally {
            Files.deleteIfExists(temp);
        }
    }

    @Test
    void singleUploadIncompleteWithoutFileIdDoesNotTrash() throws Exception {
        var temp = Files.createTempFile("pan123-service-test-", ".txt");
        try {
            Files.writeString(temp, "x");
            client.handler = request -> {
                if (request.path().contains("single/create")) {
                    return Mono.just(ok("{\"fileID\":0,\"completed\":false}"));
                }
                return Mono.just(ok("{\"lastFileId\":-1,\"fileList\":[]}"));
            };
            var exception = assertThrows(Pan123ApiException.class,
                () -> service.singleUpload(CREDENTIAL, UPLOAD_BASE, 0L, "x.txt", false, null,
                    null, temp, "x.txt", "md5", 1, Optional.of(Set.of())).block());
            assertTrue(exception.getMessage().contains("未完成"), exception.getMessage());
            assertTrue(client.requests.stream()
                .noneMatch(request -> "/api/v1/file/trash".equals(request.path())));
        } finally {
            Files.deleteIfExists(temp);
        }
    }

    @Test
    void singleUploadRetriesOnceAfterConnectionFailure() throws Exception {
        var temp = Files.createTempFile("pan123-service-test-", ".txt");
        try {
            Files.writeString(temp, "x");
            var uploadAttempts = new int[] {0};
            client.handler = request -> {
                if (request.path().contains("single/create")) {
                    uploadAttempts[0]++;
                    if (uploadAttempts[0] == 1) {
                        return Mono.error(
                            new Pan123OutcomeUnknownException("connection closed", null));
                    }
                    return Mono.just(ok("{\"fileID\":77,\"completed\":true}"));
                }
                if (request.path().equals("/api/v2/file/list")) {
                    return Mono.error(new Pan123OutcomeUnknownException("still down", null));
                }
                return Mono.error(new AssertionError("unexpected " + request.path()));
            };
            var result = service.singleUpload(CREDENTIAL, UPLOAD_BASE, 10L, "x.txt", false, 1L,
                null, temp, "x.txt", "md5", 1, Optional.of(Set.of())).block();
            assertNotNull(result);
            assertEquals(77L, result.fileId());
            assertEquals(2, uploadAttempts[0]);
            var uploads = client.requests.stream()
                .filter(request -> request.path().contains("single/create"))
                .toList();
            assertEquals("1", multipartValues(uploads.get(0).multipart()).get("duplicate"));
            // 重试改用覆盖，避免首次上传实际已成功时服务端生成 x(1).txt
            assertEquals("2", multipartValues(uploads.get(1).multipart()).get("duplicate"));
        } finally {
            Files.deleteIfExists(temp);
        }
    }

    @Test
    void singleUploadRejectsDisallowedUploadBase() {
        assertThrows(IllegalArgumentException.class,
            () -> service.singleUpload(CREDENTIAL, "http://openapi-upload.123242.com", 0L,
                "x.txt", false, null, null, null, "x.txt", "md5", 1).block());
        assertTrue(client.requests.isEmpty());
    }

    // ---------------------------------------------------------------- multipart upload

    @Test
    void createUploadSendsJsonAndParsesServers() {
        client.handler = request -> Mono.just(ok("""
            {"reuse":false,"fileID":0,"preuploadID":"pre-1","sliceSize":16777216,
             "servers":["http://bad.example.com","https://openapi-upload.123242.com"]}
            """));

        var created = service.createUpload(CREDENTIAL, 20L, "/dir/big.bin", true, 1L, 3,
            "abc123", 5000L).block();

        assertNotNull(created);
        assertFalse(created.reuse());
        assertEquals("pre-1", created.preuploadId());
        assertEquals(16777216L, created.sliceSize());
        assertEquals(2, created.servers().size());

        var request = client.requests.getFirst();
        assertEquals("POST_JSON", request.kind());
        assertEquals("/upload/v2/file/create", request.path());
        var body = (Map<?, ?>) request.body();
        assertEquals(20L, body.get("parentFileID"));
        assertEquals("/dir/big.bin", body.get("filename"));
        assertEquals("abc123", body.get("etag"));
        assertEquals(5000L, body.get("size"));
        assertEquals(1L, body.get("duplicate"));
        assertEquals(true, body.get("containDir"));
        assertEquals(3, body.get("spaceType"));
    }

    @Test
    void createUploadOmitsOptionalFieldsAndParsesReuse() {
        client.handler = request -> Mono.just(ok(
            "{\"reuse\":true,\"fileID\":321,\"preuploadID\":\"\",\"sliceSize\":0,\"servers\":[]}"));

        var created = service.createUpload(CREDENTIAL, 0L, "big.bin", false, null, null,
            "md5", 10L).block();

        assertNotNull(created);
        assertTrue(created.reuse());
        assertEquals(321L, created.fileId());
        var body = (Map<?, ?>) client.requests.getFirst().body();
        assertFalse(body.containsKey("duplicate"));
        assertFalse(body.containsKey("containDir"));
        assertFalse(body.containsKey("spaceType"));
    }

    @Test
    void createUploadFailsOnMissingData() {
        client.handler = request -> Mono.just(ok("null"));
        var exception = assertThrows(Pan123ApiException.class,
            () -> service.createUpload(CREDENTIAL, 0L, "big.bin", false, 1L, null, "md5", 10L)
                .block());
        assertTrue(exception.getMessage().contains("缺少上传任务信息"), exception.getMessage());
        assertTrue(exception.isOutcomeUnknown());
    }

    @Test
    void createUploadTreatsEmptyObjectDataAsOutcomeUnknown() {
        client.handler = request -> Mono.just(ok("{}"));
        var exception = assertThrows(Pan123ApiException.class,
            () -> service.createUpload(CREDENTIAL, 0L, "big.bin", false, 1L, null, "md5", 10L)
                .block());
        assertTrue(exception.getMessage().contains("缺少上传任务信息"), exception.getMessage());
        assertTrue(exception.isOutcomeUnknown());
    }

    @Test
    void createUploadPropagatesOutcomeUnknownFromGatewayJsonError() {
        client.handler = request -> Mono.just(new Pan123Response(-1, "123 云盘接口返回 HTTP 504",
            null, "trace-504", true));
        var exception = assertThrows(Pan123ApiException.class,
            () -> service.createUpload(CREDENTIAL, 0L, "big.bin", false, 1L, null, "md5", 10L)
                .block());
        assertTrue(exception.isOutcomeUnknown());
    }

    @Test
    void uploadSliceSendsMd5AndBytes() {
        var data = "slice-content".getBytes(StandardCharsets.UTF_8);
        client.handler = request -> Mono.just(ok("{}"));

        service.uploadSlice(CREDENTIAL, UPLOAD_BASE, "pre-1", 2, data).block();

        var request = client.requests.getFirst();
        assertEquals(UPLOAD_BASE + "/upload/v2/file/slice", request.path());
        var built = request.multipart().build();
        assertEquals("pre-1", built.getFirst("preuploadID").getBody());
        assertEquals("2", built.getFirst("sliceNo").getBody());
        assertEquals(DigestUtils.md5DigestAsHex(data), built.getFirst("sliceMD5").getBody());
        var sliceBody = (ByteArrayResource) built.getFirst("slice").getBody();
        assertEquals("slice-content", new String(sliceBody.getByteArray(),
            StandardCharsets.UTF_8));
        assertEquals("slice_2",
            built.getFirst("slice").getHeaders().getContentDisposition().getFilename());
    }

    @Test
    void uploadSliceReportsSliceNumberAndRejectsBadServer() {
        client.handler = request -> Mono.just(error(5000, "slice failed"));
        var exception = assertThrows(Pan123ApiException.class,
            () -> service.uploadSlice(CREDENTIAL, UPLOAD_BASE, "pre-1", 3, new byte[] {1}).block());
        assertTrue(exception.getMessage().contains("上传分片 3"), exception.getMessage());

        assertThrows(IllegalArgumentException.class,
            () -> service.uploadSlice(CREDENTIAL, "https://evil.example.com", "pre-1", 1,
                new byte[] {1}).block());
    }

    @Test
    void completeUploadPollsUntilCompleted() {
        var attempt = new int[] {0};
        client.handler = request -> {
            attempt[0]++;
            if (attempt[0] == 1) {
                return Mono.just(error(20103, "文件正在校验中,请间隔1秒后再试"));
            }
            return Mono.just(ok("{\"completed\":true,\"fileID\":555}"));
        };

        var result = service.completeUpload(CREDENTIAL, "pre-1").block();

        assertNotNull(result);
        assertEquals(555L, result.fileId());
        assertEquals(2, client.requests.size());
        assertEquals("POST_JSON", client.requests.getFirst().kind());
        assertEquals("/upload/v2/file/upload_complete", client.requests.getFirst().path());
        assertEquals(Map.of("preuploadID", "pre-1"), client.requests.getFirst().body());
    }

    @Test
    void completeUploadRetriesAfterNetworkError() {
        var attempt = new int[] {0};
        client.handler = request -> {
            attempt[0]++;
            if (attempt[0] == 1) {
                return Mono.error(new Pan123OutcomeUnknownException("connection timeout", null));
            }
            return Mono.just(ok("{\"completed\":true,\"fileID\":556}"));
        };

        var result = service.completeUpload(CREDENTIAL, "pre-1").block();

        assertNotNull(result);
        assertEquals(556L, result.fileId());
        assertEquals(2, client.requests.size());
    }

    @Test
    void completeUploadRetriesAfterRequestNotSent() {
        var attempt = new int[] {0};
        client.handler = request -> {
            attempt[0]++;
            if (attempt[0] == 1) {
                return Mono.error(new Pan123RequestNotSentException("connection refused",
                    new java.net.ConnectException("refused")));
            }
            return Mono.just(ok("{\"completed\":true,\"fileID\":558}"));
        };

        var result = service.completeUpload(CREDENTIAL, "pre-1").block();

        assertNotNull(result);
        assertEquals(558L, result.fileId());
        assertEquals(2, client.requests.size());
    }

    @Test
    void completeUploadFailsOnBusinessError() {
        client.handler = request -> Mono.just(error(4000, "upload not found"));
        var exception = assertThrows(Pan123ApiException.class,
            () -> service.completeUpload(CREDENTIAL, "pre-1").block());
        assertTrue(exception.getMessage().contains("完成上传失败"), exception.getMessage());
    }

    @Test
    void completeUploadFailsImmediatelyOnTokenFailureWithoutPolling() {
        var tokenRequests = new AtomicInteger();
        client.tokenHandler = credential -> {
            tokenRequests.incrementAndGet();
            return Mono.error(
                new Pan123ApiException(401, "获取 access_token 失败: invalid client",
                    "trace-token"));
        };
        var exception = assertThrows(Pan123TokenException.class,
            () -> service.completeUpload(CREDENTIAL, "pre-1").block());
        assertEquals(1, tokenRequests.get());
        assertTrue(client.requests.isEmpty());
        var apiError = (Pan123ApiException) exception.getOriginalError();
        assertEquals(401, apiError.getCode());
        assertEquals("trace-token", apiError.getTraceId());
    }

    @Test
    void recoverUploadedFileKeepsPreExistingMatchAcrossRetries() {
        var listCalls = new AtomicInteger();
        client.handler = request -> {
            if (listCalls.incrementAndGet() == 1) {
                return Mono.just(ok("""
                    {"lastFileId":-1,"fileList":[
                      {"fileId":123,"filename":"photo.png","type":0,"size":5,"etag":"md5",
                       "trashed":0,"parentFileId":10}
                    ]}
                    """));
            }
            return Mono.just(ok("{\"lastFileId\":-1,\"fileList\":[]}"));
        };
        var recovered = service.recoverUploadedFile(CREDENTIAL, 10L, "photo.png", false, null,
            "md5", 5, Set.of(123L), Pan123Service.DUPLICATE_OVERWRITE).block();
        assertNotNull(recovered);
        assertEquals(123L, recovered.fileId());
        assertTrue(recovered.preExisting());
        assertEquals(5, listCalls.get());
    }

    @Test
    void completeUploadRetriesAfterGatewayOutcomeUnknownError() {
        var attempt = new int[] {0};
        client.handler = request -> {
            attempt[0]++;
            if (attempt[0] == 1) {
                return Mono.error(new Pan123ApiException(-1, "HTTP 504", "trace-504", true));
            }
            return Mono.just(ok("{\"completed\":true,\"fileID\":557}"));
        };

        var result = service.completeUpload(CREDENTIAL, "pre-1").block();

        assertNotNull(result);
        assertEquals(557L, result.fileId());
        assertEquals(2, client.requests.size());
    }

    @Test
    void completeUploadRetriesAfterGatewayTimeoutStatus() {
        var attempt = new int[] {0};
        client.handler = request -> {
            attempt[0]++;
            if (attempt[0] == 1) {
                return Mono.just(new Pan123Response(-1, "upstream timeout", null, "trace-408",
                    true));
            }
            return Mono.just(ok("{\"completed\":true,\"fileID\":558}"));
        };

        var result = service.completeUpload(CREDENTIAL, "pre-1").block();

        assertNotNull(result);
        assertEquals(558L, result.fileId());
        assertEquals(2, client.requests.size());
    }

    // ---------------------------------------------------------------- direct link

    @Test
    void directLinkReturnsShortAndLongModes() {
        client.handler = request -> Mono.just(ok("{\"url\":\"" + LONG_URL + "\"}"));

        var shortLink = service.getDirectLinkUrl(CREDENTIAL, 21425633L,
            Pan123Properties.DirectLinkMode.shortLink).block();
        var longLink = service.getDirectLinkUrl(CREDENTIAL, 21425633L,
            Pan123Properties.DirectLinkMode.longLink).block();

        assertEquals("https://1843810803.cdn.123clouddisk.com/1843810803/21425633#", shortLink);
        assertEquals(LONG_URL + "#", longLink);

        var request = client.requests.getFirst();
        assertEquals("GET", request.kind());
        assertEquals("/api/v1/direct-link/url", request.path());
        assertEquals(Map.of("fileID", "21425633"), request.query());
    }

    @Test
    void directLinkDefaultsToShortAndFallsBackToLongForNonStandardUrl() {
        client.handler = request -> Mono.just(ok("{\"url\":\"https://example.com/a.jpg\"}"));
        var url = service.getDirectLinkUrl(CREDENTIAL, 1L, null).block();
        assertEquals("https://example.com/a.jpg#", url);
    }

    @Test
    void directLinkRequiresUrlAndExplainsPermissionIssue() {
        client.handler = request -> Mono.just(error(5100, "no permission"));
        var exception = assertThrows(Pan123ApiException.class,
            () -> service.getDirectLinkUrl(CREDENTIAL, 1L,
                Pan123Properties.DirectLinkMode.shortLink).block());
        assertTrue(exception.getMessage().contains("直链空间"), exception.getMessage());
        assertTrue(exception.getMessage().contains("no permission"), exception.getMessage());

        client.handler = request -> Mono.just(ok("{}"));
        var missing = assertThrows(Pan123ApiException.class,
            () -> service.getDirectLinkUrl(CREDENTIAL, 1L,
                Pan123Properties.DirectLinkMode.shortLink).block());
        assertTrue(missing.getMessage().contains("开启直链空间"), missing.getMessage());
    }

    @Test
    void directLinkOrTrashTrashesCreatedFileAndKeepsOriginalError() {
        client.handler = request -> {
            if (request.path().equals("/api/v1/direct-link/url")) {
                return Mono.just(error(5100, "no permission"));
            }
            return Mono.just(ok("{}"));
        };

        var exception = assertThrows(Pan123ApiException.class,
            () -> service.getDirectLinkUrlOrTrash(CREDENTIAL, 42L,
                Pan123Properties.DirectLinkMode.shortLink).block());

        assertEquals(5100, exception.getCode());
        assertTrue(exception.getMessage().contains("no permission"), exception.getMessage());
        assertTrue(client.requests.stream().anyMatch(request ->
            request.path().equals("/api/v1/file/trash")
                && Map.of("fileIDs", List.of(42L)).equals(request.body())));
    }

    @Test
    void directLinkOrTrashKeepsOriginalErrorWhenTrashFails() {
        client.handler = request -> {
            if (request.path().equals("/api/v1/direct-link/url")) {
                return Mono.just(error(5100, "no permission"));
            }
            return Mono.just(error(500, "trash failed"));
        };

        var exception = assertThrows(Pan123ApiException.class,
            () -> service.getDirectLinkUrlOrTrash(CREDENTIAL, 42L,
                Pan123Properties.DirectLinkMode.shortLink).block());

        assertEquals(5100, exception.getCode());
        assertTrue(exception.getMessage().contains("no permission"), exception.getMessage());
    }

    // ---------------------------------------------------------------- delete / list

    @Test
    void trashHandlesSuccessAndMissingFileIdempotently() {
        client.handler = request -> Mono.just(ok("{}"));
        service.trash(CREDENTIAL, List.of(1L, 2L)).block();
        var trashRequest = client.requests.getFirst();
        assertEquals("POST_JSON", trashRequest.kind());
        assertEquals("/api/v1/file/trash", trashRequest.path());
        assertEquals(Map.of("fileIDs", List.of(1L, 2L)), trashRequest.body());

        client.handler = req -> Mono.just(error(5066, "文件不存在"));
        service.trash(CREDENTIAL, List.of(1L)).block();

        client.handler = req -> Mono.just(error(500, "other"));
        var exception = assertThrows(Pan123ApiException.class,
            () -> service.trash(CREDENTIAL, List.of(1L)).block());
        assertEquals(500, exception.getCode());
    }

    @Test
    void listFilesParsesItemsAndBuildsQuery() {
        client.handler = request -> Mono.just(ok("""
            {"lastFileId":88,"fileList":[
              {"fileId":1,"filename":"dir","type":1,"size":0,"etag":"","trashed":0,"parentFileId":0},
              {"fileId":2,"filename":"a.txt","type":0,"size":10,"etag":"e","trashed":0,"parentFileId":1}
            ]}
            """));

        var result = service.listFiles(CREDENTIAL, 10L, 500, 77L, "a", 3).block();

        assertNotNull(result);
        assertEquals(88L, result.lastFileId());
        assertEquals(2, result.fileList().size());
        assertEquals("dir", result.fileList().get(0).filename());
        assertEquals(1, result.fileList().get(0).type());
        assertEquals(2L, result.fileList().get(1).fileId());
        assertEquals(10L, result.fileList().get(1).size());

        var query = client.requests.getFirst().query();
        assertEquals("10", query.get("parentFileId"));
        assertEquals("100", query.get("limit"));
        assertEquals("77", query.get("lastFileId"));
        assertEquals("a", query.get("searchData"));
        assertEquals("3", query.get("spaceType"));
        assertEquals("/api/v2/file/list", client.requests.getFirst().path());
    }

    @Test
    void listAllFilesPaginatesAcrossPages() {
        client.handler = request -> {
            var lastFileId = request.query().get("lastFileId");
            if (lastFileId == null) {
                return Mono.just(ok("""
                    {"lastFileId":2,"fileList":[
                      {"fileId":1,"filename":"one","type":0,"size":1,"etag":"","trashed":0},
                      {"fileId":2,"filename":"two","type":0,"size":1,"etag":"","trashed":0}
                    ]}
                    """));
            }
            return Mono.just(ok("""
                {"lastFileId":-1,"fileList":[
                  {"fileId":3,"filename":"three","type":0,"size":1,"etag":"","trashed":0}
                ]}
                """));
        };

        var items = service.listAllFiles(CREDENTIAL, 10L, 3).collectList().block();

        assertNotNull(items);
        assertEquals(3, items.size());
        assertEquals(List.of("one", "two", "three"),
            items.stream().map(Pan123Service.FileItem::filename).toList());
        assertEquals(2, client.requests.size());
        assertEquals("3", client.requests.get(1).query().get("spaceType"));
    }

    @Test
    void findFolderByPathAndFileInFolderSkipNonMatchingItems() {
        client.handler = request -> {
            var parent = request.query().get("parentFileId");
            if ("10".equals(parent)) {
                return Mono.just(ok("""
                    {"lastFileId":-1,"fileList":[
                      {"fileId":20,"filename":"halo","type":0,"size":1,"etag":"","trashed":0},
                      {"fileId":21,"filename":"halo","type":1,"size":0,"etag":"","trashed":1},
                      {"fileId":22,"filename":"halo","type":1,"size":0,"etag":"","trashed":0},
                      {"fileId":23,"filename":"other","type":1,"size":0,"etag":"","trashed":0}
                    ]}
                    """));
            }
            return Mono.just(ok("""
                {"lastFileId":-1,"fileList":[
                  {"fileId":30,"filename":"photo.png","type":1,"size":0,"etag":"","trashed":0},
                  {"fileId":31,"filename":"photo.png","type":0,"size":1,"etag":"","trashed":1},
                  {"fileId":32,"filename":"photo.png","type":0,"size":99,"etag":"e","trashed":0},
                  {"fileId":33,"filename":"other.png","type":0,"size":1,"etag":"","trashed":0}
                ]}
                """));
        };

        var folderId = service.findFolderIdByPath(CREDENTIAL, 10L, List.of("halo")).block();
        assertEquals(22L, folderId);
        assertEquals("10", client.requests.getFirst().query().get("parentFileId"));
        assertEquals(null, client.requests.getFirst().query().get("searchData"));

        var file = service.findFileInFolder(CREDENTIAL, 22L, "photo.png").block();
        assertNotNull(file);
        assertEquals(32L, file.fileId());
        assertEquals("22", client.requests.get(1).query().get("parentFileId"));
        assertEquals(null, client.requests.get(1).query().get("searchData"));
    }

    @Test
    void findFolderByPathListsEachParentWithoutSearchData() {
        client.handler = request -> {
            var parent = request.query().get("parentFileId");
            if ("10".equals(parent)) {
                return Mono.just(ok("""
                    {"lastFileId":-1,"fileList":[
                      {"fileId":11,"filename":"a","type":1,"size":0,"etag":"","trashed":0},
                      {"fileId":99,"filename":"a-other","type":1,"size":0,"etag":"","trashed":0}
                    ]}
                    """));
            }
            if ("11".equals(parent)) {
                return Mono.just(ok("""
                    {"lastFileId":-1,"fileList":[
                      {"fileId":12,"filename":"b","type":1,"size":0,"etag":"","trashed":0}
                    ]}
                    """));
            }
            throw new AssertionError("unexpected parent " + parent);
        };

        var folderId = service.findFolderIdByPath(CREDENTIAL, 10L, List.of("a", "b")).block();

        assertEquals(12L, folderId);
        assertEquals(2, client.requests.size());
        assertEquals("10", client.requests.get(0).query().get("parentFileId"));
        assertEquals("11", client.requests.get(1).query().get("parentFileId"));
        assertEquals(null, client.requests.get(0).query().get("searchData"));
        assertEquals(null, client.requests.get(1).query().get("searchData"));
    }

    @Test
    void findFolderByPathReturnsEmptyWhenSegmentMissing() {
        client.handler = request -> Mono.just(ok("{\"lastFileId\":-1,\"fileList\":[]}"));
        var folderId = service.findFolderIdByPath(CREDENTIAL, 10L, List.of("missing")).block();
        assertEquals(null, folderId);
    }

    // ---------------------------------------------------------------- edge cases

    @Test
    void singleUploadUnknownOutcomeWithoutSnapshotDoesNotRecoverOrRetry() throws Exception {
        var temp = Files.createTempFile("pan123-service-test-", ".txt");
        try {
            Files.writeString(temp, "x");
            var attempts = new AtomicInteger();
            client.handler = request -> {
                if (request.path().contains("single/create")) {
                    attempts.incrementAndGet();
                    return Mono.error(new Pan123OutcomeUnknownException("timeout", null));
                }
                return Mono.error(new AssertionError("unexpected " + request.path()));
            };

            var error = assertThrows(Pan123OutcomeUnknownException.class,
                () -> service.singleUpload(CREDENTIAL, UPLOAD_BASE, 10L, "x.txt", false, 1L,
                    null, temp, "x.txt", "md5", 1, Optional.empty()).block());

            assertTrue(error.getMessage().contains("timeout"), error.getMessage());
            assertEquals(1, attempts.get());
            assertEquals(1, client.requests.size());
        } finally {
            Files.deleteIfExists(temp);
        }
    }

    @Test
    void singleUploadRequestNotSentTwiceFailsWithoutRecovery() throws Exception {
        var temp = Files.createTempFile("pan123-service-test-", ".txt");
        try {
            Files.writeString(temp, "x");
            var attempts = new AtomicInteger();
            client.handler = request -> {
                if (request.path().contains("single/create")) {
                    attempts.incrementAndGet();
                    return Mono.error(new Pan123RequestNotSentException("refused",
                        new java.net.ConnectException("refused")));
                }
                return Mono.error(new AssertionError("unexpected " + request.path()));
            };

            assertThrows(Pan123RequestNotSentException.class,
                () -> service.singleUpload(CREDENTIAL, UPLOAD_BASE, 10L, "x.txt", false, 1L,
                    null, temp, "x.txt", "md5", 1, Optional.of(Set.of())).block());

            assertEquals(2, attempts.get());
            assertEquals(2, client.requests.size());
        } finally {
            Files.deleteIfExists(temp);
        }
    }

    @Test
    void singleUploadRetryStillUnknownAfterRecoveryFailureStops() throws Exception {
        var temp = Files.createTempFile("pan123-service-test-", ".txt");
        try {
            Files.writeString(temp, "x");
            var uploads = new AtomicInteger();
            var lists = new AtomicInteger();
            client.handler = request -> {
                if (request.path().contains("single/create")) {
                    uploads.incrementAndGet();
                    return Mono.error(new Pan123OutcomeUnknownException("timeout", null));
                }
                if (request.path().equals("/api/v2/file/list")) {
                    lists.incrementAndGet();
                    return Mono.error(new Pan123OutcomeUnknownException("list down", null));
                }
                return Mono.error(new AssertionError("unexpected " + request.path()));
            };

            var error = assertThrows(Pan123OutcomeUnknownException.class,
                () -> service.singleUpload(CREDENTIAL, UPLOAD_BASE, 10L, "x.txt", false, 1L,
                    null, temp, "x.txt", "md5", 1, Optional.of(Set.of())).block());

            assertTrue(error.getMessage().contains("timeout"), error.getMessage());
            assertEquals(2, uploads.get());
            assertEquals(2, lists.get());
        } finally {
            Files.deleteIfExists(temp);
        }
    }

    @Test
    void singleUploadIncompleteTrashFailureIsIgnored() throws Exception {
        var temp = Files.createTempFile("pan123-service-test-", ".txt");
        try {
            Files.writeString(temp, "x");
            client.handler = request -> {
                if (request.path().contains("single/create")) {
                    return Mono.just(ok("{\"fileID\":1,\"completed\":false}"));
                }
                if (request.path().equals("/api/v1/file/trash")) {
                    return Mono.just(error(5000, "trash failed"));
                }
                return Mono.just(ok("{\"lastFileId\":-1,\"fileList\":[]}"));
            };

            var exception = assertThrows(Pan123ApiException.class,
                () -> service.singleUpload(CREDENTIAL, UPLOAD_BASE, 0L, "x.txt", false, null,
                    null, temp, "x.txt", "md5", 1, Optional.of(Set.of())).block());

            assertTrue(exception.getMessage().contains("未完成"), exception.getMessage());
            assertEquals("/api/v1/file/trash", client.requests.getLast().path());
        } finally {
            Files.deleteIfExists(temp);
        }
    }

    @Test
    void singleUploadRecoveryFolderNeverAppearsFails() throws Exception {
        var temp = Files.createTempFile("pan123-service-test-", ".txt");
        try {
            Files.writeString(temp, "x");
            client.handler = request -> {
                if (request.path().contains("single/create")) {
                    return Mono.just(ok("{\"fileID\":0,\"completed\":false}"));
                }
                return Mono.just(ok("{\"lastFileId\":-1,\"fileList\":[]}"));
            };

            var exception = assertThrows(Pan123ApiException.class,
                () -> service.singleUpload(CREDENTIAL, UPLOAD_BASE, 10L, "/missing/x.txt", true,
                    null, null, temp, "x.txt", "md5", 1, Optional.of(Set.of())).block());

            assertTrue(exception.getMessage().contains("未完成"), exception.getMessage());
            long listCalls = client.requests.stream()
                .filter(request -> "/api/v2/file/list".equals(request.path()))
                .count();
            assertEquals(5, listCalls);
            assertTrue(client.requests.stream()
                .noneMatch(request -> "/api/v1/file/trash".equals(request.path())));
        } finally {
            Files.deleteIfExists(temp);
        }
    }

    @Test
    void recoverUploadedFileWithoutExpectedEtagAcceptsAnyEtag() {
        client.handler = request -> Mono.just(ok("""
            {"lastFileId":-1,"fileList":[
              {"fileId":321,"filename":"photo.png","type":0,"size":5,"etag":"unexpected",
               "trashed":0,"parentFileId":10}
            ]}
            """));

        var recoveredNull = service.recoverUploadedFile(CREDENTIAL, 10L, "photo.png", false,
            null, null, 5, Set.of(), null).block();
        assertNotNull(recoveredNull);
        assertEquals(321L, recoveredNull.fileId());

        var recoveredBlank = service.recoverUploadedFile(CREDENTIAL, 10L, "photo.png", false,
            null, "", 5, Set.of(), null).block();
        assertNotNull(recoveredBlank);
        assertEquals(321L, recoveredBlank.fileId());
    }

    @Test
    void completeUploadRetriesWhenResponseIncomplete() {
        var attempt = new int[] {0};
        client.handler = request -> {
            attempt[0]++;
            if (attempt[0] == 1) {
                return Mono.just(ok("{\"completed\":false,\"fileID\":0}"));
            }
            return Mono.just(ok("{\"completed\":true,\"fileID\":559}"));
        };

        var result = service.completeUpload(CREDENTIAL, "pre-1").block();

        assertNotNull(result);
        assertTrue(result.completed());
        assertEquals(559L, result.fileId());
        assertEquals(2, client.requests.size());
    }

    @Test
    void uploadDomainFallsBackOnNetworkFailure() {
        client.handler = request -> Mono.error(
            new Pan123OutcomeUnknownException("timeout", null));
        var domain = service.getUploadDomain(CREDENTIAL).block();
        assertEquals(Pan123Client.BASE_URL, domain);
    }

    @Test
    void uploadDomainFallsBackWhenDataIsNotAnArray() {
        client.handler = request -> Mono.just(ok("\"not-a-list\""));
        var domain = service.getUploadDomain(CREDENTIAL).block();
        assertEquals(Pan123Client.BASE_URL, domain);
    }

    @Test
    void listAllFilesOverloadListsWithoutSpaceType() {
        client.handler = request -> Mono.just(ok("""
            {"lastFileId":-1,"fileList":[{"fileId":1,"filename":"a.txt","type":0,"size":1}]}
            """));

        var items = service.listAllFiles(CREDENTIAL, 10L).collectList().block();

        assertNotNull(items);
        assertEquals(1, items.size());
        assertEquals("a.txt", items.getFirst().filename());
        assertFalse(client.requests.getFirst().query().containsKey("spaceType"));
    }

    @Test
    void tokenFailureAlreadyWrappedIsPreserved() {
        var tokenError = new Pan123TokenException("token failed",
            new IllegalStateException("cause"));
        var tokenManager = new Pan123TokenManager(client) {
            @Override
            public Mono<String> getToken(Pan123Credential credential) {
                return Mono.error(tokenError);
            }
        };
        var customService = new Pan123Service(client, tokenManager);

        var thrown = assertThrows(Pan123TokenException.class,
            () -> customService.listFiles(CREDENTIAL, 0, 10, null, null).block());

        assertTrue(thrown == tokenError);
        assertTrue(client.requests.isEmpty());
    }
}