package cn.litx.pan123;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.util.DigestUtils;

/**
 * 真实 123 云盘账号集成测试。
 *
 * <p>默认跳过；设置环境变量 PAN123_CLIENT_ID / PAN123_CLIENT_SECRET / PAN123_ROOT_FOLDER_ID 后运行：
 * {@code PAN123_CLIENT_ID=... PAN123_CLIENT_SECRET=... PAN123_ROOT_FOLDER_ID=... ./gradlew test --tests "*Pan123IntegrationTest"}。
 */
class Pan123IntegrationTest {

    private static final String TEST_DIR_PREFIX = "halo-plugin-it";

    private Pan123Credential credential;
    private Pan123Service service;
    private long rootFolderId;
    private final List<Path> tempFiles = new ArrayList<>();
    private final List<Long> foldersToTrash = new ArrayList<>();

    @BeforeEach
    void setUp() {
        var clientId = System.getenv("PAN123_CLIENT_ID");
        var clientSecret = System.getenv("PAN123_CLIENT_SECRET");
        var root = System.getenv("PAN123_ROOT_FOLDER_ID");
        Assumptions.assumeTrue(clientId != null && clientSecret != null && root != null,
            "123pan integration test environment variables are not set");
        credential = new Pan123Credential(clientId, clientSecret);
        rootFolderId = Long.parseLong(root);
        var client = new Pan123Client();
        service = new Pan123Service(client, new Pan123TokenManager(client));
    }

    @AfterEach
    void tearDown() {
        if (service != null && credential != null && !foldersToTrash.isEmpty()) {
            try {
                service.trash(credential, foldersToTrash).block();
            } catch (Exception ignored) {
                // best effort cleanup
            }
        }
        for (var tempFile : tempFiles) {
            try {
                Files.deleteIfExists(tempFile);
            } catch (Exception ignored) {
                // best effort cleanup
            }
        }
    }

    @Test
    void singleUploadDirectLinkListAndDelete() throws Exception {
        var timestamp = System.currentTimeMillis();
        var content = ("integration single upload " + timestamp).getBytes(StandardCharsets.UTF_8);
        var tempFile = writeTempFile(content);
        var md5 = DigestUtils.md5DigestAsHex(content);
        var apiFilename = "/" + TEST_DIR_PREFIX + "/" + timestamp + "/hello.txt";

        var domain = service.getUploadDomain(credential).block();
        assertNotNull(domain);

        var uploaded = service.singleUpload(credential, domain, rootFolderId, apiFilename, true,
            1L, null, tempFile, "hello.txt", md5, content.length).block();
        assertNotNull(uploaded);
        assertTrue(uploaded.fileId() > 0);

        var shortUrl = service.getDirectLinkUrl(credential, uploaded.fileId(),
            Pan123Properties.DirectLinkMode.shortLink).block();
        assertNotNull(shortUrl);
        assertTrue(shortUrl.endsWith("#"));
        assertTrue(shortUrl.matches(
            "https://\\d+\\.cdn\\.123clouddisk\\.com/\\d+/" + uploaded.fileId() + "#"));
        assertEquals("integration single upload " + timestamp, getBody(shortUrl));

        var longUrl = service.getDirectLinkUrl(credential, uploaded.fileId(),
            Pan123Properties.DirectLinkMode.longLink).block();
        assertNotNull(longUrl);
        assertTrue(longUrl.endsWith("#"));
        assertEquals("integration single upload " + timestamp, getBody(longUrl));
        assertNotEquals(shortUrl, longUrl);

        var folderId = service.findFolderIdByPath(credential, rootFolderId,
            List.of(TEST_DIR_PREFIX, String.valueOf(timestamp))).block();
        assertNotNull(folderId);
        foldersToTrash.add(folderId);

        var found = service.findFileInFolder(credential, folderId, "hello.txt").block();
        assertNotNull(found);
        assertEquals(uploaded.fileId(), found.fileId());

        service.trash(credential, List.of(uploaded.fileId())).block();
    }

    @Test
    void multipartUploadReuseDirectLinkAndDelete() throws Exception {
        var timestamp = System.currentTimeMillis();
        var content = new byte[5000];
        var seed = ("multipart " + timestamp).getBytes(StandardCharsets.UTF_8);
        System.arraycopy(seed, 0, content, 0, seed.length);
        for (int i = seed.length; i < content.length; i++) {
            content[i] = (byte) (i % 251);
        }
        var tempFile = writeTempFile(content);
        var md5 = DigestUtils.md5DigestAsHex(content);
        var directory = "/" + TEST_DIR_PREFIX + "/" + timestamp + "-multi/";

        var created = service.createUpload(credential, rootFolderId, directory + "multi.bin", true,
            1L, null, md5, content.length).block();
        assertNotNull(created);
        assertTrue(!created.reuse());
        assertTrue(created.sliceSize() > 0);

        var server = Pan123Client.pickAllowedUploadBase(created.servers()).orElseThrow();
        int totalSlices = (int) ((content.length + created.sliceSize() - 1) / created.sliceSize());
        for (int sliceNo = 1; sliceNo <= totalSlices; sliceNo++) {
            long offset = (long) (sliceNo - 1) * created.sliceSize();
            int length = (int) Math.min(created.sliceSize(), content.length - offset);
            var slice = new byte[length];
            System.arraycopy(content, (int) offset, slice, 0, length);
            service.uploadSlice(credential, server, created.preuploadId(), sliceNo, slice).block();
        }
        var completed = service.completeUpload(credential, created.preuploadId()).block();
        assertNotNull(completed);
        assertTrue(completed.completed());
        assertTrue(completed.fileId() > 0);

        var directUrl = service.getDirectLinkUrl(credential, completed.fileId(),
            Pan123Properties.DirectLinkMode.shortLink).block();
        assertNotNull(directUrl);
        assertTrue(getBody(directUrl).startsWith("multipart " + timestamp));

        // 秒传：同内容不同文件名再次创建上传任务
        var reused = service.createUpload(credential, rootFolderId, directory + "reuse.bin", true,
            1L, null, md5, content.length).block();
        assertNotNull(reused);
        assertTrue(reused.reuse());
        assertTrue(reused.fileId() > 0);
        assertTrue(reused.fileId() != completed.fileId());

        var folderId = service.findFolderIdByPath(credential, rootFolderId,
            List.of(TEST_DIR_PREFIX, timestamp + "-multi")).block();
        assertNotNull(folderId);
        foldersToTrash.add(folderId);
    }

    private Path writeTempFile(byte[] content) throws Exception {
        var tempFile = Files.createTempFile("pan123-it-", ".tmp");
        Files.write(tempFile, content);
        tempFiles.add(tempFile);
        return tempFile;
    }

    private static String getBody(String url) throws Exception {
        var client = HttpClient.newHttpClient();
        var request = HttpRequest.newBuilder(URI.create(url)).GET().build();
        var response = client.send(request, HttpResponse.BodyHandlers.ofString());
        assertEquals(200, response.statusCode());
        return response.body();
    }
}