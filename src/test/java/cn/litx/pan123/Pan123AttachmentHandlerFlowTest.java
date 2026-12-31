package cn.litx.pan123;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import org.springframework.http.codec.multipart.FilePart;
import org.springframework.util.DigestUtils;
import org.springframework.web.server.ServerErrorException;
import org.springframework.web.server.ServerWebInputException;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import run.halo.app.core.extension.attachment.Attachment;
import run.halo.app.core.extension.attachment.Policy;
import run.halo.app.extension.ConfigMap;
import run.halo.app.extension.Metadata;
import run.halo.app.extension.ReactiveExtensionClient;

class Pan123AttachmentHandlerFlowTest {

    private static final Pan123Credential CREDENTIAL = new Pan123Credential("cid", "csecret");
    private static final String DIRECT_URL =
        "https://1843810803.cdn.123clouddisk.com/1843810803/555#";
    private static final String UPLOAD_BASE = "https://openapi-upload.123242.com";

    private final Pan123Service service = mock(Pan123Service.class);
    private final Pan123CredentialResolver resolver = mock(Pan123CredentialResolver.class);
    private final ReactiveExtensionClient extensionClient =
        mock(ReactiveExtensionClient.class);
    private final Pan123AttachmentHandler handler =
        new Pan123AttachmentHandler(service, resolver, extensionClient);

    // ---------------------------------------------------------------- helpers

    private static Policy policy(String templateName) {
        var policy = new Policy();
        var spec = new Policy.PolicySpec();
        spec.setTemplateName(templateName);
        policy.setSpec(spec);
        return policy;
    }

    private static ConfigMap configMap(String json) {
        var configMap = new ConfigMap();
        configMap.setData(Map.of("default", json));
        return configMap;
    }

    private static FilePart filePart(String filename, byte[] content) {
        var filePart = mock(FilePart.class);
        when(filePart.filename()).thenReturn(filename);
        when(filePart.content()).thenReturn(Flux.just(
            new DefaultDataBufferFactory().wrap(content)));
        return filePart;
    }

    private static Pan123AttachmentHandler.UploadContext uploadContext(String filename,
                                                                       byte[] content,
                                                                       String configJson) {
        var context = mock(Pan123AttachmentHandler.UploadContext.class);
        var file = filePart(filename, content);
        when(context.policy()).thenReturn(policy("pan123"));
        when(context.configMap()).thenReturn(configMap(configJson));
        when(context.file()).thenReturn(file);
        return context;
    }

    private static Pan123AttachmentHandler.DeleteContext deleteContext(Attachment attachment,
                                                                       String configJson) {
        return deleteContext(attachment, configJson, null);
    }

    private static Pan123AttachmentHandler.DeleteContext deleteContext(Attachment attachment,
                                                                       String configJson,
                                                                       String policyName) {
        var context = mock(Pan123AttachmentHandler.DeleteContext.class);
        var policy = policy("pan123");
        if (policyName != null) {
            var policyMetadata = new Metadata();
            policyMetadata.setName(policyName);
            policy.setMetadata(policyMetadata);
        }
        when(context.policy()).thenReturn(policy);
        when(context.configMap()).thenReturn(configMap(configJson));
        when(context.attachment()).thenReturn(attachment);
        return context;
    }

    private static Attachment attachment(Map<String, String> annotations) {
        var attachment = new Attachment();
        var metadata = new Metadata();
        metadata.setName("att-1");
        metadata.setAnnotations(annotations);
        attachment.setMetadata(metadata);
        return attachment;
    }

    private static Attachment attachment(String name, Map<String, String> annotations,
                                         Map<String, String> labels, String policyName) {
        var attachment = new Attachment();
        var metadata = new Metadata();
        metadata.setName(name);
        metadata.setAnnotations(annotations);
        metadata.setLabels(labels);
        attachment.setMetadata(metadata);
        if (policyName != null) {
            var spec = new Attachment.AttachmentSpec();
            spec.setPolicyName(policyName);
            attachment.setSpec(spec);
        }
        return attachment;
    }

    private void stubCredential() {
        when(resolver.resolve(any())).thenReturn(Mono.just(CREDENTIAL));
        // 直链失败回收逻辑已下沉到 Pan123Service，这里调用真实实现并复用 getDirectLinkUrl / trash 桩
        when(service.getDirectLinkUrlOrTrash(any(), anyLong(), any())).thenCallRealMethod();
        when(service.findExistingUploadFileIds(any(), anyLong(), anyString(), anyBoolean(), any()))
            .thenReturn(Mono.just(List.of()));
        when(extensionClient.<Attachment>list(eq(Attachment.class), any(), any()))
            .thenReturn(Flux.empty());
    }

    private void stubCreateReuseMiss() {
        when(service.createUpload(eq(CREDENTIAL), anyLong(), anyString(), anyBoolean(), any(),
            any(), anyString(), anyLong()))
            .thenReturn(Mono.just(new Pan123Service.CreateUploadResult(false, 0L, "pre-miss",
                16_777_216L, List.of(UPLOAD_BASE))));
        when(service.uploadSlice(eq(CREDENTIAL), eq(UPLOAD_BASE), eq("pre-miss"), anyInt(),
            any(byte[].class)))
            .thenReturn(Mono.empty());
    }

    private void stubSmallFileUploadSuccess(long fileId) {
        stubCreateReuseMiss();
        when(service.completeUpload(CREDENTIAL, "pre-miss"))
            .thenReturn(Mono.just(new Pan123Service.CompleteUploadResult(true, fileId)));
    }

    // ---------------------------------------------------------------- upload: single

    @Test
    void uploadRejectsRootFolderIdZeroBeforeAnyRemoteCall() {
        stubCredential();
        var content = "hello".getBytes(StandardCharsets.UTF_8);
        var config = """
            {"credentialSecret":"sec","rootFolderId":0,"randomFilenameMode":"none",
             "duplicateFilenameHandling":"overwrite"}
            """;

        var error = assertThrows(ServerWebInputException.class,
            () -> handler.upload(uploadContext("photo.png", content, config)).block());

        assertTrue(error.getReason().contains("不支持启用直链空间"), error.getReason());
        verifyNoInteractions(service);
    }

    @Test
    void uploadSingleFileHitsReuseWithoutUploadingContent() {
        stubCredential();
        var content = "hello".getBytes(StandardCharsets.UTF_8);
        var config = """
            {"credentialSecret":"sec","rootFolderId":10,"randomFilenameMode":"none",
             "duplicateFilenameHandling":"overwrite"}
            """;
        when(service.createUpload(CREDENTIAL, 10L, "photo.png", false, 2L, null,
            "5d41402abc4b2a76b9719d911017c592", 5L))
            .thenReturn(Mono.just(new Pan123Service.CreateUploadResult(true, 900L, "", 0L,
                List.of())));
        when(service.getDirectLinkUrl(CREDENTIAL, 900L, Pan123Properties.DirectLinkMode.shortLink))
            .thenReturn(Mono.just(DIRECT_URL));

        var attachment = handler.upload(uploadContext("photo.png", content, config)).block();

        assertNotNull(attachment);
        assertEquals("900", attachment.getMetadata().getAnnotations()
            .get(Pan123AttachmentHandler.ANNO_FILE_ID));
        verify(service, never()).getUploadDomain(any());
        verify(service, never()).singleUpload(any(), anyString(), anyLong(), anyString(),
            anyBoolean(), any(), any(), any(), anyString(), anyString(), anyLong(), any());
        verify(service, never()).uploadSlice(any(), anyString(), anyString(), anyInt(),
            any(byte[].class));
        verify(service, never()).completeUpload(any(), anyString());
    }

    @Test
    void createReuseDirectLinkFailureTrashesFileAndFailsWithoutFallback() {
        stubCredential();
        var content = "hello".getBytes(StandardCharsets.UTF_8);
        var config = """
            {"credentialSecret":"sec","rootFolderId":10,"randomFilenameMode":"none",
             "duplicateFilenameHandling":"overwrite"}
            """;
        when(service.createUpload(CREDENTIAL, 10L, "photo.png", false, 2L, null,
            "5d41402abc4b2a76b9719d911017c592", 5L))
            .thenReturn(Mono.just(new Pan123Service.CreateUploadResult(true, 901L, "", 0L,
                List.of())));
        when(service.getDirectLinkUrl(CREDENTIAL, 901L, Pan123Properties.DirectLinkMode.shortLink))
            .thenReturn(Mono.error(new Pan123ApiException(400, "该文件并未开启直链空间", null)));
        when(service.trash(CREDENTIAL, List.of(901L))).thenReturn(Mono.empty());

        var error = assertThrows(ServerWebInputException.class,
            () -> handler.upload(uploadContext("photo.png", content, config)).block());

        assertTrue(error.getReason().contains("该文件并未开启直链空间"), error.getReason());
        // 秒传创建的是目标目录下的独立 fileID，直链失败时回收并直接失败，不再重复上传整份文件
        verify(service).trash(CREDENTIAL, List.of(901L));
        verify(service, never()).getUploadDomain(any());
        verify(service, never()).singleUpload(any(), anyString(), anyLong(), anyString(),
            anyBoolean(), any(), any(), any(), anyString(), anyString(), anyLong(), any());
        verify(service, never()).uploadSlice(any(), anyString(), anyString(), anyInt(),
            any(byte[].class));
        verify(service, never()).completeUpload(any(), anyString());
    }

    @Test
    void createUploadMissingSliceInfoFallsBackToSingleUpload() {
        stubCredential();
        var content = "hello".getBytes(StandardCharsets.UTF_8);
        var config = """
            {"credentialSecret":"sec","rootFolderId":10,"randomFilenameMode":"none",
             "duplicateFilenameHandling":"overwrite"}
            """;
        when(service.createUpload(CREDENTIAL, 10L, "photo.png", false, 2L, null,
            "5d41402abc4b2a76b9719d911017c592", 5L))
            .thenReturn(Mono.just(new Pan123Service.CreateUploadResult(false, 0L, "", 0L,
                List.of())));
        when(service.getUploadDomain(CREDENTIAL)).thenReturn(Mono.just(UPLOAD_BASE));
        when(service.singleUpload(eq(CREDENTIAL), eq(UPLOAD_BASE), eq(10L), eq("photo.png"),
            eq(false), eq(2L), isNull(), any(), eq("photo.png"),
            eq("5d41402abc4b2a76b9719d911017c592"), eq(5L), any()))
            .thenReturn(Mono.just(new Pan123Service.UploadedFile(902L, false)));
        when(service.getDirectLinkUrl(CREDENTIAL, 902L, Pan123Properties.DirectLinkMode.shortLink))
            .thenReturn(Mono.just(DIRECT_URL));

        var attachment = handler.upload(uploadContext("photo.png", content, config)).block();

        assertNotNull(attachment);
        assertEquals("902", attachment.getMetadata().getAnnotations()
            .get(Pan123AttachmentHandler.ANNO_FILE_ID));
        verify(service).singleUpload(eq(CREDENTIAL), eq(UPLOAD_BASE), eq(10L), eq("photo.png"),
            eq(false), eq(2L), isNull(), any(), eq("photo.png"),
            eq("5d41402abc4b2a76b9719d911017c592"), eq(5L), any());
    }

    @Test
    void createReuseProbeFailureFallsBackToSingleUpload() {
        stubCredential();
        var content = "hello".getBytes(StandardCharsets.UTF_8);
        var config = """
            {"credentialSecret":"sec","rootFolderId":10,"randomFilenameMode":"none",
             "duplicateFilenameHandling":"overwrite"}
            """;
        when(service.createUpload(eq(CREDENTIAL), anyLong(), anyString(), anyBoolean(), any(),
            any(), anyString(), anyLong()))
            .thenReturn(Mono.error(new Pan123ApiException(500, "temporary", null)));
        when(service.getUploadDomain(CREDENTIAL))
            .thenReturn(Mono.just(UPLOAD_BASE));
        when(service.singleUpload(eq(CREDENTIAL), anyString(), anyLong(), anyString(),
            anyBoolean(), any(), any(), any(), anyString(), anyString(), anyLong(), any()))
            .thenReturn(Mono.just(new Pan123Service.UploadedFile(902L, false)));
        when(service.getDirectLinkUrl(CREDENTIAL, 902L, Pan123Properties.DirectLinkMode.shortLink))
            .thenReturn(Mono.just(DIRECT_URL));

        var attachment = handler.upload(uploadContext("photo.png", content, config)).block();

        assertNotNull(attachment);
        assertEquals("902", attachment.getMetadata().getAnnotations()
            .get(Pan123AttachmentHandler.ANNO_FILE_ID));
        verify(service, never()).uploadSlice(any(), anyString(), anyString(), anyInt(),
            any(byte[].class));
    }

    @Test
    void createUploadWithoutAllowedServerContinuesTaskViaUploadDomain() {
        stubCredential();
        var content = "hello".getBytes(StandardCharsets.UTF_8);
        var config = """
            {"credentialSecret":"sec","rootFolderId":10,"randomFilenameMode":"none",
             "duplicateFilenameHandling":"overwrite"}
            """;
        when(service.createUpload(CREDENTIAL, 10L, "photo.png", false, 2L, null,
            "5d41402abc4b2a76b9719d911017c592", 5L))
            .thenReturn(Mono.just(new Pan123Service.CreateUploadResult(false, 0L, "pre-1",
                16_777_216L, List.of("https://new-upload.123pan.com"))));
        when(service.getUploadDomain(CREDENTIAL)).thenReturn(Mono.just(UPLOAD_BASE));
        when(service.uploadSlice(eq(CREDENTIAL), eq(UPLOAD_BASE), eq("pre-1"), eq(1),
            any(byte[].class))).thenReturn(Mono.empty());
        when(service.completeUpload(CREDENTIAL, "pre-1"))
            .thenReturn(Mono.just(new Pan123Service.CompleteUploadResult(true, 903L)));
        when(service.getDirectLinkUrl(CREDENTIAL, 903L, Pan123Properties.DirectLinkMode.shortLink))
            .thenReturn(Mono.just(DIRECT_URL));

        var attachment = handler.upload(uploadContext("photo.png", content, config)).block();

        assertNotNull(attachment);
        assertEquals("903", attachment.getMetadata().getAnnotations()
            .get(Pan123AttachmentHandler.ANNO_FILE_ID));
        verify(service).uploadSlice(eq(CREDENTIAL), eq(UPLOAD_BASE), eq("pre-1"), eq(1),
            any(byte[].class));
        verify(service).completeUpload(CREDENTIAL, "pre-1");
        verify(service, never()).singleUpload(any(), anyString(), anyLong(), anyString(),
            anyBoolean(), any(), any(), any(), anyString(), anyString(), anyLong(), any());
    }

    @Test
    void createUploadNotSentFallsBackToSingleUploadForSmallFile() {
        stubCredential();
        var content = "hello".getBytes(StandardCharsets.UTF_8);
        var config = """
            {"credentialSecret":"sec","rootFolderId":10,"randomFilenameMode":"none",
             "duplicateFilenameHandling":"overwrite"}
            """;
        when(service.createUpload(CREDENTIAL, 10L, "photo.png", false, 2L, null,
            "5d41402abc4b2a76b9719d911017c592", 5L))
            .thenReturn(Mono.error(new Pan123RequestNotSentException(
                "无法连接 123 云盘服务", new java.net.ConnectException("refused"))));
        when(service.getUploadDomain(CREDENTIAL)).thenReturn(Mono.just(UPLOAD_BASE));
        when(service.singleUpload(eq(CREDENTIAL), eq(UPLOAD_BASE), eq(10L), eq("photo.png"),
            eq(false), eq(2L), isNull(), any(), eq("photo.png"),
            eq("5d41402abc4b2a76b9719d911017c592"), eq(5L), any()))
            .thenReturn(Mono.just(new Pan123Service.UploadedFile(906L, false)));
        when(service.getDirectLinkUrl(CREDENTIAL, 906L, Pan123Properties.DirectLinkMode.shortLink))
            .thenReturn(Mono.just(DIRECT_URL));

        var attachment = handler.upload(uploadContext("photo.png", content, config)).block();

        assertNotNull(attachment);
        assertEquals("906", attachment.getMetadata().getAnnotations()
            .get(Pan123AttachmentHandler.ANNO_FILE_ID));
        verify(service, never()).recoverUploadedFile(any(), anyLong(), anyString(),
            anyBoolean(), any(), anyString(), anyLong(), anySet(), any());
    }

    @Test
    void createUploadGatewayErrorRecoversWithoutFallback() {
        stubCredential();
        var content = "hello".getBytes(StandardCharsets.UTF_8);
        var config = """
            {"credentialSecret":"sec","rootFolderId":10,"randomFilenameMode":"none",
             "duplicateFilenameHandling":"overwrite"}
            """;
        when(service.createUpload(CREDENTIAL, 10L, "photo.png", false, 2L, null,
            "5d41402abc4b2a76b9719d911017c592", 5L))
            .thenReturn(Mono.error(new Pan123ApiException(-1,
                "123 云盘接口返回 HTTP 504 空响应", null, true)));
        when(service.recoverUploadedFile(CREDENTIAL, 10L, "photo.png", false, null,
            "5d41402abc4b2a76b9719d911017c592", 5L, java.util.Set.of(), 2L))
            .thenReturn(Mono.just(new Pan123Service.UploadedFile(907L, false)));
        when(service.getDirectLinkUrl(CREDENTIAL, 907L, Pan123Properties.DirectLinkMode.shortLink))
            .thenReturn(Mono.just(DIRECT_URL));

        var attachment = handler.upload(uploadContext("photo.png", content, config)).block();

        assertNotNull(attachment);
        assertEquals("907", attachment.getMetadata().getAnnotations()
            .get(Pan123AttachmentHandler.ANNO_FILE_ID));
        verify(service, never()).getUploadDomain(any());
        verify(service, never()).singleUpload(any(), anyString(), anyLong(), anyString(),
            anyBoolean(), any(), any(), any(), anyString(), anyString(), anyLong(), any());
        verify(service, never()).uploadSlice(any(), anyString(), anyString(), anyInt(),
            any(byte[].class));
    }

    @Test
    void createUploadReuseWithoutFileIdRecoversInsteadOfFallback() {
        stubCredential();
        var content = "hello".getBytes(StandardCharsets.UTF_8);
        var config = """
            {"credentialSecret":"sec","rootFolderId":10,"randomFilenameMode":"none",
             "duplicateFilenameHandling":"overwrite"}
            """;
        when(service.createUpload(CREDENTIAL, 10L, "photo.png", false, 2L, null,
            "5d41402abc4b2a76b9719d911017c592", 5L))
            .thenReturn(Mono.just(new Pan123Service.CreateUploadResult(true, 0L, "", 0L,
                List.of())));
        when(service.recoverUploadedFile(CREDENTIAL, 10L, "photo.png", false, null,
            "5d41402abc4b2a76b9719d911017c592", 5L, java.util.Set.of(), 2L))
            .thenReturn(Mono.just(new Pan123Service.UploadedFile(904L, false)));
        when(service.getDirectLinkUrl(CREDENTIAL, 904L, Pan123Properties.DirectLinkMode.shortLink))
            .thenReturn(Mono.just(DIRECT_URL));

        var attachment = handler.upload(uploadContext("photo.png", content, config)).block();

        assertNotNull(attachment);
        assertEquals("904", attachment.getMetadata().getAnnotations()
            .get(Pan123AttachmentHandler.ANNO_FILE_ID));
        // 秒传响应缺少 fileID 时服务端可能已创建文件，不能回退单步上传重复上传
        verify(service, never()).getUploadDomain(any());
        verify(service, never()).singleUpload(any(), anyString(), anyLong(), anyString(),
            anyBoolean(), any(), any(), any(), anyString(), anyString(), anyLong(), any());
    }

    @Test
    void createUploadReuseWithoutFileIdFailsWhenRecoveryFindsNothing() {
        stubCredential();
        var content = "hello".getBytes(StandardCharsets.UTF_8);
        var config = """
            {"credentialSecret":"sec","rootFolderId":10,"randomFilenameMode":"none",
             "duplicateFilenameHandling":"overwrite"}
            """;
        when(service.createUpload(CREDENTIAL, 10L, "photo.png", false, 2L, null,
            "5d41402abc4b2a76b9719d911017c592", 5L))
            .thenReturn(Mono.just(new Pan123Service.CreateUploadResult(true, 0L, "", 0L,
                List.of())));
        when(service.recoverUploadedFile(CREDENTIAL, 10L, "photo.png", false, null,
            "5d41402abc4b2a76b9719d911017c592", 5L, java.util.Set.of(), 2L))
            .thenReturn(Mono.empty());

        var error = assertThrows(ServerErrorException.class,
            () -> handler.upload(uploadContext("photo.png", content, config)).block());
        assertTrue(error.getReason().contains("缺少 fileID"), error.getReason());
        verify(service, never()).getUploadDomain(any());
        verify(service, never()).singleUpload(any(), anyString(), anyLong(), anyString(),
            anyBoolean(), any(), any(), any(), anyString(), anyString(), anyLong(), any());
    }

    @Test
    void createUploadNonReuseWithFileIdStillUploadsSlices() {
        stubCredential();
        var content = "hello".getBytes(StandardCharsets.UTF_8);
        var config = """
            {"credentialSecret":"sec","rootFolderId":10,"randomFilenameMode":"none",
             "duplicateFilenameHandling":"overwrite"}
            """;
        when(service.createUpload(CREDENTIAL, 10L, "photo.png", false, 2L, null,
            "5d41402abc4b2a76b9719d911017c592", 5L))
            .thenReturn(Mono.just(new Pan123Service.CreateUploadResult(false, 777L, "pre-1",
                16_777_216L, List.of(UPLOAD_BASE))));
        when(service.uploadSlice(eq(CREDENTIAL), eq(UPLOAD_BASE), eq("pre-1"), eq(1),
            any(byte[].class))).thenReturn(Mono.empty());
        when(service.completeUpload(CREDENTIAL, "pre-1"))
            .thenReturn(Mono.just(new Pan123Service.CompleteUploadResult(true, 555L)));
        when(service.getDirectLinkUrl(CREDENTIAL, 555L, Pan123Properties.DirectLinkMode.shortLink))
            .thenReturn(Mono.just(DIRECT_URL));

        var attachment = handler.upload(uploadContext("photo.png", content, config)).block();

        assertNotNull(attachment);
        assertEquals("555", attachment.getMetadata().getAnnotations()
            .get(Pan123AttachmentHandler.ANNO_FILE_ID));
        verify(service).uploadSlice(eq(CREDENTIAL), eq(UPLOAD_BASE), eq("pre-1"), eq(1),
            any(byte[].class));
        verify(service).completeUpload(CREDENTIAL, "pre-1");
    }

    @Test
    void createUploadUnknownOutcomeExcludesPreExistingFilesFromRecovery() {
        stubCredential();
        var content = "hello".getBytes(StandardCharsets.UTF_8);
        var config = """
            {"credentialSecret":"sec","rootFolderId":10,"randomFilenameMode":"none",
             "duplicateFilenameHandling":"overwrite"}
            """;
        when(service.findExistingUploadFileIds(CREDENTIAL, 10L, "photo.png", false, null))
            .thenReturn(Mono.just(List.of(123L)));
        when(service.createUpload(CREDENTIAL, 10L, "photo.png", false, 2L, null,
            "5d41402abc4b2a76b9719d911017c592", 5L))
            .thenReturn(Mono.error(
                new Pan123OutcomeUnknownException("123 云盘接口请求超时", null)));
        when(service.recoverUploadedFile(CREDENTIAL, 10L, "photo.png", false, null,
            "5d41402abc4b2a76b9719d911017c592", 5L, java.util.Set.of(123L), 2L))
            .thenReturn(Mono.just(new Pan123Service.UploadedFile(905L, false)));
        when(service.getDirectLinkUrl(CREDENTIAL, 905L, Pan123Properties.DirectLinkMode.shortLink))
            .thenReturn(Mono.just(DIRECT_URL));

        var attachment = handler.upload(uploadContext("photo.png", content, config)).block();

        assertNotNull(attachment);
        assertEquals("905", attachment.getMetadata().getAnnotations()
            .get(Pan123AttachmentHandler.ANNO_FILE_ID));
        verify(service).recoverUploadedFile(CREDENTIAL, 10L, "photo.png", false, null,
            "5d41402abc4b2a76b9719d911017c592", 5L, java.util.Set.of(123L), 2L);
    }

    @Test
    void createUploadUnknownOutcomeOverwriteRecoversPreExistingFileUpdatedInPlace() {
        stubCredential();
        var content = "hello".getBytes(StandardCharsets.UTF_8);
        var config = """
            {"credentialSecret":"sec","rootFolderId":10,"randomFilenameMode":"none",
             "duplicateFilenameHandling":"overwrite"}
            """;
        when(service.findExistingUploadFileIds(CREDENTIAL, 10L, "photo.png", false, null))
            .thenReturn(Mono.just(List.of(123L)));
        when(service.createUpload(CREDENTIAL, 10L, "photo.png", false, 2L, null,
            "5d41402abc4b2a76b9719d911017c592", 5L))
            .thenReturn(Mono.error(
                new Pan123OutcomeUnknownException("123 云盘接口请求超时", null)));
        when(service.recoverUploadedFile(CREDENTIAL, 10L, "photo.png", false, null,
            "5d41402abc4b2a76b9719d911017c592", 5L, Set.of(123L), 2L))
            .thenReturn(Mono.just(new Pan123Service.UploadedFile(123L, true)));
        when(service.getDirectLinkUrl(CREDENTIAL, 123L, Pan123Properties.DirectLinkMode.shortLink))
            .thenReturn(Mono.just(DIRECT_URL));

        var attachment = handler.upload(uploadContext("photo.png", content, config)).block();

        assertNotNull(attachment);
        assertEquals("123", attachment.getMetadata().getAnnotations()
            .get(Pan123AttachmentHandler.ANNO_FILE_ID));
        verify(service).recoverUploadedFile(CREDENTIAL, 10L, "photo.png", false, null,
            "5d41402abc4b2a76b9719d911017c592", 5L, Set.of(123L), 2L);
        // 已有文件被原地更新恢复，未发生新建文件；直链失败时不会回收该文件
        verify(service).getDirectLinkUrl(CREDENTIAL, 123L,
            Pan123Properties.DirectLinkMode.shortLink);
        verify(service, never()).getDirectLinkUrlOrTrash(any(), anyLong(), any());
    }

    @Test
    void overwriteRecoveryOfPreExistingFileDoesNotTrashOnDirectLinkFailure() {
        stubCredential();
        var content = "hello".getBytes(StandardCharsets.UTF_8);
        var config = """
            {"credentialSecret":"sec","rootFolderId":10,"randomFilenameMode":"none",
             "duplicateFilenameHandling":"overwrite"}
            """;
        when(service.findExistingUploadFileIds(CREDENTIAL, 10L, "photo.png", false, null))
            .thenReturn(Mono.just(List.of(123L)));
        when(service.createUpload(CREDENTIAL, 10L, "photo.png", false, 2L, null,
            "5d41402abc4b2a76b9719d911017c592", 5L))
            .thenReturn(Mono.error(
                new Pan123OutcomeUnknownException("123 云盘接口请求超时", null)));
        when(service.recoverUploadedFile(CREDENTIAL, 10L, "photo.png", false, null,
            "5d41402abc4b2a76b9719d911017c592", 5L, Set.of(123L), 2L))
            .thenReturn(Mono.just(new Pan123Service.UploadedFile(123L, true)));
        when(service.getDirectLinkUrl(CREDENTIAL, 123L, Pan123Properties.DirectLinkMode.shortLink))
            .thenReturn(Mono.error(new Pan123ApiException(5100, "no direct link", null)));

        var error = assertThrows(ServerWebInputException.class,
            () -> handler.upload(uploadContext("photo.png", content, config)).block());

        assertTrue(error.getReason().contains("no direct link"), error.getReason());
        verify(service, never()).trash(any(), anyList());
    }

    @Test
    void overwriteSuccessPathReturningPreExistingFileIdDoesNotTrashOnDirectLinkFailure() {
        stubCredential();
        var content = "hello".getBytes(StandardCharsets.UTF_8);
        var config = """
            {"credentialSecret":"sec","rootFolderId":10,"randomFilenameMode":"none",
             "duplicateFilenameHandling":"overwrite"}
            """;
        when(service.findExistingUploadFileIds(CREDENTIAL, 10L, "photo.png", false, null))
            .thenReturn(Mono.just(List.of(555L)));
        stubSmallFileUploadSuccess(555L);
        when(service.getDirectLinkUrl(CREDENTIAL, 555L, Pan123Properties.DirectLinkMode.shortLink))
            .thenReturn(Mono.error(new Pan123ApiException(5100, "no direct link", null)));

        var error = assertThrows(ServerWebInputException.class,
            () -> handler.upload(uploadContext("photo.png", content, config)).block());

        assertTrue(error.getReason().contains("no direct link"), error.getReason());
        // 覆盖模式原地更新保留上传前已存在的 fileID，正常成功路径同样不得回收该文件
        verify(service, never()).getDirectLinkUrlOrTrash(any(), anyLong(), any());
        verify(service, never()).trash(any(), anyList());
    }

    @Test
    void uploadPreExistingFileMarksSharedCheckAnnotationAndLabel() {
        stubCredential();
        var content = "hello".getBytes(StandardCharsets.UTF_8);
        var config = """
            {"credentialSecret":"sec","rootFolderId":10,"randomFilenameMode":"none",
             "duplicateFilenameHandling":"overwrite"}
            """;
        when(service.findExistingUploadFileIds(CREDENTIAL, 10L, "photo.png", false, null))
            .thenReturn(Mono.just(List.of(555L)));
        stubSmallFileUploadSuccess(555L);
        when(service.getDirectLinkUrl(CREDENTIAL, 555L, Pan123Properties.DirectLinkMode.shortLink))
            .thenReturn(Mono.just(DIRECT_URL));

        var attachment = handler.upload(uploadContext("photo.png", content, config)).block();

        assertNotNull(attachment);
        assertEquals("true", attachment.getMetadata().getAnnotations()
            .get(Pan123AttachmentHandler.ANNO_PRE_EXISTING_FILE));
        assertEquals("555", attachment.getMetadata().getLabels()
            .get(Pan123AttachmentHandler.LABEL_FILE_ID));
    }

    @Test
    void singleUploadFallbackReceivesSnapshotExclusion() {
        stubCredential();
        var content = "hello".getBytes(StandardCharsets.UTF_8);
        var config = """
            {"credentialSecret":"sec","rootFolderId":10,"randomFilenameMode":"none",
             "duplicateFilenameHandling":"overwrite"}
            """;
        when(service.findExistingUploadFileIds(CREDENTIAL, 10L, "photo.png", false, null))
            .thenReturn(Mono.just(List.of(123L)));
        when(service.createUpload(CREDENTIAL, 10L, "photo.png", false, 2L, null,
            "5d41402abc4b2a76b9719d911017c592", 5L))
            .thenReturn(Mono.just(new Pan123Service.CreateUploadResult(false, 0L, "", 0L,
                List.of())));
        when(service.getUploadDomain(CREDENTIAL)).thenReturn(Mono.just(UPLOAD_BASE));
        when(service.singleUpload(eq(CREDENTIAL), eq(UPLOAD_BASE), eq(10L), eq("photo.png"),
            eq(false), eq(2L), isNull(), any(), eq("photo.png"),
            eq("5d41402abc4b2a76b9719d911017c592"), eq(5L),
            eq(Optional.of(Set.of(123L)))))
            .thenReturn(Mono.just(new Pan123Service.UploadedFile(902L, false)));
        when(service.getDirectLinkUrl(CREDENTIAL, 902L, Pan123Properties.DirectLinkMode.shortLink))
            .thenReturn(Mono.just(DIRECT_URL));

        var attachment = handler.upload(uploadContext("photo.png", content, config)).block();

        assertNotNull(attachment);
        assertEquals("902", attachment.getMetadata().getAnnotations()
            .get(Pan123AttachmentHandler.ANNO_FILE_ID));
        verify(service).singleUpload(eq(CREDENTIAL), eq(UPLOAD_BASE), eq(10L), eq("photo.png"),
            eq(false), eq(2L), isNull(), any(), eq("photo.png"),
            eq("5d41402abc4b2a76b9719d911017c592"), eq(5L),
            eq(Optional.of(Set.of(123L))));
    }

    @Test
    void createUploadRateLimitDoesNotFallBackToSingleUpload() {
        stubCredential();
        var content = "hello".getBytes(StandardCharsets.UTF_8);
        var config = """
            {"credentialSecret":"sec","rootFolderId":10,"randomFilenameMode":"none",
             "duplicateFilenameHandling":"overwrite"}
            """;
        when(service.createUpload(CREDENTIAL, 10L, "photo.png", false, 2L, null,
            "5d41402abc4b2a76b9719d911017c592", 5L))
            .thenReturn(Mono.error(new Pan123ApiException(429, "too many requests", null)));

        var error = assertThrows(ServerWebInputException.class,
            () -> handler.upload(uploadContext("photo.png", content, config)).block());

        assertTrue(error.getReason().contains("过于频繁"), error.getReason());
        verify(service, never()).getUploadDomain(any());
        verify(service, never()).singleUpload(any(), anyString(), anyLong(), anyString(),
            anyBoolean(), any(), any(), any(), anyString(), anyString(), anyLong(), any());
    }

    @Test
    void createUploadAuthFailureDoesNotFallBackToSingleUpload() {
        stubCredential();
        var content = "hello".getBytes(StandardCharsets.UTF_8);
        var config = """
            {"credentialSecret":"sec","rootFolderId":10,"randomFilenameMode":"none",
             "duplicateFilenameHandling":"overwrite"}
            """;
        when(service.createUpload(CREDENTIAL, 10L, "photo.png", false, 2L, null,
            "5d41402abc4b2a76b9719d911017c592", 5L))
            .thenReturn(Mono.error(new Pan123ApiException(401, "token expired", null)));

        var error = assertThrows(ServerWebInputException.class,
            () -> handler.upload(uploadContext("photo.png", content, config)).block());

        assertTrue(error.getReason().contains("凭据"), error.getReason());
        verify(service, never()).getUploadDomain(any());
        verify(service, never()).singleUpload(any(), anyString(), anyLong(), anyString(),
            anyBoolean(), any(), any(), any(), anyString(), anyString(), anyLong(), any());
    }

    @Test
    void createUploadUnknownOutcomeWithoutSnapshotFailsInsteadOfRecoveringOrDuplicating() {
        stubCredential();
        var content = "hello".getBytes(StandardCharsets.UTF_8);
        var config = """
            {"credentialSecret":"sec","rootFolderId":10,"randomFilenameMode":"none",
             "duplicateFilenameHandling":"overwrite"}
            """;
        when(service.findExistingUploadFileIds(CREDENTIAL, 10L, "photo.png", false, null))
            .thenReturn(Mono.error(new IllegalStateException("list failed")));
        when(service.createUpload(CREDENTIAL, 10L, "photo.png", false, 2L, null,
            "5d41402abc4b2a76b9719d911017c592", 5L))
            .thenReturn(Mono.error(
                new Pan123OutcomeUnknownException("123 云盘接口请求超时", null)));

        assertThrows(ServerErrorException.class,
            () -> handler.upload(uploadContext("photo.png", content, config)).block());

        verify(service, never()).recoverUploadedFile(any(), anyLong(), anyString(),
            anyBoolean(), any(), anyString(), anyLong(), anySet(), any());
        verify(service, never()).getUploadDomain(any());
        verify(service, never()).singleUpload(any(), anyString(), anyLong(), anyString(),
            anyBoolean(), any(), any(), any(), anyString(), anyString(), anyLong(), any());
    }

    @Test
    void createUploadUnknownOutcomeRecoversFileWithoutDuplicating() {
        stubCredential();
        var content = "hello".getBytes(StandardCharsets.UTF_8);
        var config = """
            {"credentialSecret":"sec","rootFolderId":10,"randomFilenameMode":"none",
             "duplicateFilenameHandling":"overwrite"}
            """;
        when(service.createUpload(CREDENTIAL, 10L, "photo.png", false, 2L, null,
            "5d41402abc4b2a76b9719d911017c592", 5L))
            .thenReturn(Mono.error(
                new Pan123OutcomeUnknownException("123 云盘接口请求超时", null)));
        when(service.recoverUploadedFile(CREDENTIAL, 10L, "photo.png", false, null,
            "5d41402abc4b2a76b9719d911017c592", 5L, java.util.Set.of(), 2L))
            .thenReturn(Mono.just(new Pan123Service.UploadedFile(905L, false)));
        when(service.getDirectLinkUrl(CREDENTIAL, 905L, Pan123Properties.DirectLinkMode.shortLink))
            .thenReturn(Mono.just(DIRECT_URL));

        var attachment = handler.upload(uploadContext("photo.png", content, config)).block();

        assertNotNull(attachment);
        assertEquals("905", attachment.getMetadata().getAnnotations()
            .get(Pan123AttachmentHandler.ANNO_FILE_ID));
        // 创建请求结果未知时不能重复上传整份文件
        verify(service, never()).getUploadDomain(any());
        verify(service, never()).singleUpload(any(), anyString(), anyLong(), anyString(),
            anyBoolean(), any(), any(), any(), anyString(), anyString(), anyLong(), any());
    }

    @Test
    void createUploadUnknownOutcomeFailsWhenRecoveryFindsNothing() {
        stubCredential();
        var content = "hello".getBytes(StandardCharsets.UTF_8);
        var config = """
            {"credentialSecret":"sec","rootFolderId":10,"randomFilenameMode":"none",
             "duplicateFilenameHandling":"overwrite"}
            """;
        when(service.createUpload(CREDENTIAL, 10L, "photo.png", false, 2L, null,
            "5d41402abc4b2a76b9719d911017c592", 5L))
            .thenReturn(Mono.error(
                new Pan123OutcomeUnknownException("123 云盘接口请求超时", null)));
        when(service.recoverUploadedFile(CREDENTIAL, 10L, "photo.png", false, null,
            "5d41402abc4b2a76b9719d911017c592", 5L, java.util.Set.of(), 2L))
            .thenReturn(Mono.empty());

        assertThrows(ServerErrorException.class,
            () -> handler.upload(uploadContext("photo.png", content, config)).block());

        verify(service, never()).getUploadDomain(any());
        verify(service, never()).singleUpload(any(), anyString(), anyLong(), anyString(),
            anyBoolean(), any(), any(), any(), anyString(), anyString(), anyLong(), any());
    }

    @Test
    void uploadSmallFileContinuesCreatedTaskWithoutSingleUpload() {
        stubCredential();
        stubSmallFileUploadSuccess(555L);
        when(service.getDirectLinkUrl(CREDENTIAL, 555L, Pan123Properties.DirectLinkMode.shortLink))
            .thenReturn(Mono.just(DIRECT_URL));
        var content = "hello".getBytes(StandardCharsets.UTF_8);
        var config = """
            {"credentialSecret":"sec","rootFolderId":10,"randomFilenameMode":"none",
             "duplicateFilenameHandling":"overwrite","directLinkMode":"shortLink"}
            """;

        var attachment = handler.upload(uploadContext("photo.png", content, config)).block();

        assertNotNull(attachment);
        assertEquals("photo.png", attachment.getSpec().getDisplayName());
        assertEquals("image/png", attachment.getSpec().getMediaType());
        assertEquals(5L, attachment.getSpec().getSize());
        assertEquals(DIRECT_URL, attachment.getStatus().getPermalink());
        var annotations = attachment.getMetadata().getAnnotations();
        assertEquals("555", annotations.get(Pan123AttachmentHandler.ANNO_FILE_ID));
        assertEquals("photo.png", annotations.get(Pan123AttachmentHandler.ANNO_OBJECT_NAME));
        assertEquals(DIRECT_URL, annotations.get(Pan123AttachmentHandler.ANNO_DIRECT_URL));
        assertEquals(DIRECT_URL, annotations.get("storage.halo.run/external-link"));
        assertNull(annotations.get(Pan123AttachmentHandler.ANNO_PRE_EXISTING_FILE));
        assertEquals("555", attachment.getMetadata().getLabels()
            .get(Pan123AttachmentHandler.LABEL_FILE_ID));

        var md5 = DigestUtils.md5DigestAsHex(content);
        // 探测秒传时已创建上传任务，未命中时沿用它上传分片，避免遗留未使用的上传任务
        verify(service).createUpload(CREDENTIAL, 10L, "photo.png", false, 2L, null, md5, 5L);
        verify(service).uploadSlice(eq(CREDENTIAL), eq(UPLOAD_BASE), eq("pre-miss"), eq(1),
            any(byte[].class));
        verify(service).completeUpload(CREDENTIAL, "pre-miss");
        verify(service, never()).getUploadDomain(any());
        verify(service, never()).singleUpload(any(), anyString(), anyLong(), anyString(),
            anyBoolean(), any(), any(), any(), anyString(), anyString(), anyLong(), any());
        verify(service).getDirectLinkUrl(CREDENTIAL, 555L,
            Pan123Properties.DirectLinkMode.shortLink);
    }

    @Test
    void uploadWithLocationPassesLeadingSlashAndObjectName() {
        stubCredential();
        stubSmallFileUploadSuccess(556L);
        when(service.getDirectLinkUrl(CREDENTIAL, 556L, Pan123Properties.DirectLinkMode.shortLink))
            .thenReturn(Mono.just(DIRECT_URL));
        var config = """
            {"credentialSecret":"sec","rootFolderId":10,"location":"/halo/2026/",
             "randomFilenameMode":"none","duplicateFilenameHandling":"overwrite"}
            """;

        var attachment = handler.upload(uploadContext("photo.png",
            "x".getBytes(StandardCharsets.UTF_8), config)).block();

        assertNotNull(attachment);
        assertEquals("halo/2026/photo.png",
            attachment.getMetadata().getAnnotations().get(Pan123AttachmentHandler.ANNO_OBJECT_NAME));
        verify(service).createUpload(eq(CREDENTIAL), eq(10L), eq("/halo/2026/photo.png"),
            eq(true), eq(2L), isNull(), anyString(), eq(1L));
    }

    @Test
    void uploadRandomNameWithoutDuplicateKeepsExactRandomName() {
        stubCredential();
        stubSmallFileUploadSuccess(557L);
        when(service.findFolderIdByPath(CREDENTIAL, 10L, List.of(), null))
            .thenReturn(Mono.just(10L));
        when(service.findFileInFolder(eq(CREDENTIAL), eq(10L), anyString(), isNull()))
            .thenReturn(Mono.empty());
        when(service.getDirectLinkUrl(CREDENTIAL, 557L, Pan123Properties.DirectLinkMode.shortLink))
            .thenReturn(Mono.just(DIRECT_URL));
        var config = """
            {"credentialSecret":"sec","rootFolderId":10,"randomFilenameMode":"string",
             "randomStringLength":8,"duplicateFilenameHandling":"randomAlphanumeric"}
            """;

        var attachment = handler.upload(uploadContext("photo.png",
            "x".getBytes(StandardCharsets.UTF_8), config)).block();

        assertNotNull(attachment);
        assertTrue(attachment.getSpec().getDisplayName().matches("[a-z]{8}\\.png"),
            attachment.getSpec().getDisplayName());
        verify(service).createUpload(eq(CREDENTIAL), eq(10L),
            eq(attachment.getSpec().getDisplayName()), eq(false), eq(1L), isNull(), anyString(),
            eq(1L));
        // 非覆盖模式已由 resolveFinalFileName 确认无同名文件，不再额外全量列举目录做快照
        verify(service, never()).findExistingUploadFileIds(any(), anyLong(), anyString(),
            anyBoolean(), any());
    }

    @Test
    void uploadUsesLongLinkModeFromConfig() {
        stubCredential();
        stubSmallFileUploadSuccess(558L);
        when(service.getDirectLinkUrl(CREDENTIAL, 558L, Pan123Properties.DirectLinkMode.longLink))
            .thenReturn(Mono.just("https://1843810803.cdn.123clouddisk.com/1843810803/a.jpg#"));
        var config = """
            {"credentialSecret":"sec","rootFolderId":10,"randomFilenameMode":"none",
             "duplicateFilenameHandling":"overwrite","directLinkMode":"longLink"}
            """;

        var attachment = handler.upload(uploadContext("a.jpg",
            "x".getBytes(StandardCharsets.UTF_8), config)).block();

        assertNotNull(attachment);
        assertEquals("https://1843810803.cdn.123clouddisk.com/1843810803/a.jpg#",
            attachment.getStatus().getPermalink());
    }

    @Test
    void uploadDirectLinkFailureTrashesUploadedFile() {
        stubCredential();
        stubSmallFileUploadSuccess(600L);
        when(service.getDirectLinkUrl(CREDENTIAL, 600L,
            Pan123Properties.DirectLinkMode.shortLink))
            .thenReturn(Mono.error(new Pan123ApiException(5100, "no direct link", "trace")));
        when(service.trash(CREDENTIAL, List.of(600L))).thenReturn(Mono.empty());
        var config = """
            {"credentialSecret":"sec","rootFolderId":10,"randomFilenameMode":"none",
             "duplicateFilenameHandling":"overwrite"}
            """;

        var error = assertThrows(ServerWebInputException.class,
            () -> handler.upload(uploadContext("a.png",
                "x".getBytes(StandardCharsets.UTF_8), config)).block());

        assertTrue(error.getReason().contains("no direct link"), error.getReason());
        verify(service).trash(CREDENTIAL, List.of(600L));
    }

    @Test
    void uploadDirectLinkFailureKeepsOriginalErrorWhenTrashFails() {
        stubCredential();
        stubSmallFileUploadSuccess(601L);
        when(service.getDirectLinkUrl(CREDENTIAL, 601L,
            Pan123Properties.DirectLinkMode.shortLink))
            .thenReturn(Mono.error(new Pan123ApiException(5100, "no direct link", null)));
        when(service.trash(CREDENTIAL, List.of(601L)))
            .thenReturn(Mono.error(new IllegalStateException("trash failed")));
        var config = """
            {"credentialSecret":"sec","rootFolderId":10,"randomFilenameMode":"none",
             "duplicateFilenameHandling":"overwrite"}
            """;

        var error = assertThrows(ServerWebInputException.class,
            () -> handler.upload(uploadContext("a.png",
                "x".getBytes(StandardCharsets.UTF_8), config)).block());
        assertTrue(error.getReason().contains("no direct link"), error.getReason());
    }

    @Test
    void uploadRejectsEmptyFile() {
        stubCredential();
        var config = """
            {"credentialSecret":"sec","randomFilenameMode":"none",
             "duplicateFilenameHandling":"overwrite"}
            """;

        var error = assertThrows(ServerWebInputException.class,
            () -> handler.upload(uploadContext("empty.txt", new byte[0], config)).block());

        assertEquals("不支持上传空文件", error.getReason());
        verifyNoInteractions(service);
        verify(resolver).resolve("sec");
    }

    @Test
    void uploadRejectsOversizedFileAndCleansUp() {
        stubCredential();
        var config = """
            {"credentialSecret":"sec","randomFilenameMode":"none",
             "duplicateFilenameHandling":"overwrite","maxFileSizeMb":1}
            """;
        var tooLarge = new byte[1024 * 1024 + 1];

        var error = assertThrows(ServerWebInputException.class,
            () -> handler.upload(uploadContext("big.bin", tooLarge, config)).block());

        assertTrue(error.getReason().contains("超过配置上限 1MB"), error.getReason());
        verifyNoInteractions(service);
    }

    @Test
    void uploadIgnoresOtherPolicyTemplates() {
        var context = mock(Pan123AttachmentHandler.UploadContext.class);
        when(context.policy()).thenReturn(policy("s3"));
        assertNull(handler.upload(context).block());
        verifyNoInteractions(service, resolver);
    }

    @Test
    void uploadMapsCredentialResolutionFailure() {
        when(resolver.resolve("sec")).thenReturn(Mono.error(
            new IllegalArgumentException("未找到凭据 Secret: sec")));
        var config = """
            {"credentialSecret":"sec","randomFilenameMode":"none",
             "duplicateFilenameHandling":"overwrite"}
            """;

        var error = assertThrows(ServerWebInputException.class,
            () -> handler.upload(uploadContext("a.png",
                "x".getBytes(StandardCharsets.UTF_8), config)).block());
        assertEquals("未找到凭据 Secret: sec", error.getReason());
    }

    @Test
    void concurrentUploadOfSamePathIsRejectedWhileFirstIsRunning() throws Exception {
        stubCredential();
        var lookupStarted = new CountDownLatch(1);
        var uploadFinished = new CountDownLatch(1);
        when(service.findFolderIdByPath(CREDENTIAL, 10L, List.of(), null))
            .thenReturn(Mono.defer(() -> {
                lookupStarted.countDown();
                return Mono.delay(Duration.ofMillis(300)).thenReturn(10L);
            }));
        when(service.findFileInFolder(eq(CREDENTIAL), eq(10L), anyString(), isNull()))
            .thenReturn(Mono.empty());
        stubCreateReuseMiss();
        when(service.completeUpload(CREDENTIAL, "pre-miss")).thenAnswer(invocation -> {
            uploadFinished.countDown();
            return Mono.just(new Pan123Service.CompleteUploadResult(true, 700L));
        });
        when(service.getDirectLinkUrl(CREDENTIAL, 700L,
            Pan123Properties.DirectLinkMode.shortLink))
            .thenReturn(Mono.just(DIRECT_URL));
        var config = """
            {"credentialSecret":"sec","rootFolderId":10,"randomFilenameMode":"none",
             "duplicateFilenameHandling":"randomAlphanumeric"}
            """;

        var first = handler.upload(uploadContext("same.png",
            "x".getBytes(StandardCharsets.UTF_8), config)).subscribe();
        assertTrue(lookupStarted.await(2, TimeUnit.SECONDS));

        var error = assertThrows(ServerWebInputException.class,
            () -> handler.upload(uploadContext("same.png",
                "x".getBytes(StandardCharsets.UTF_8), config)).block());
        assertTrue(error.getReason().contains("正在上传中"), error.getReason());

        Thread.sleep(600);
        first.dispose();
        verify(service, times(1)).completeUpload(CREDENTIAL, "pre-miss");
        assertTrue(uploadFinished.await(1, TimeUnit.SECONDS));

        // 锁在首个上传结束后释放，后续上传可正常继续
        var third = handler.upload(uploadContext("same.png",
            "x".getBytes(StandardCharsets.UTF_8), config)).block();
        assertNotNull(third);
    }

    // ---------------------------------------------------------------- upload: multipart

    @Test
    void uploadAboveThresholdUsesMultipartSlicesAndCompletes() {
        stubCredential();
        var content = new byte[1_200_000];
        for (int i = 0; i < content.length; i++) {
            content[i] = (byte) (i % 251);
        }
        var config = """
            {"credentialSecret":"sec","rootFolderId":10,"randomFilenameMode":"none",
             "duplicateFilenameHandling":"overwrite","singleUploadThresholdMb":1,
             "maxFileSizeMb":10}
            """;
        var md5 = DigestUtils.md5DigestAsHex(content);
        when(service.createUpload(eq(CREDENTIAL), eq(10L), eq("big.bin"), eq(false), eq(2L),
            isNull(), eq(md5), eq((long) content.length)))
            .thenReturn(Mono.just(new Pan123Service.CreateUploadResult(false, 0L, "pre-1",
                524_288L, List.of("https://evil.example.com",
                    "https://openapi-upload.123242.com"))));
        when(service.uploadSlice(eq(CREDENTIAL), eq("https://openapi-upload.123242.com"),
            eq("pre-1"), anyInt(), any(byte[].class))).thenReturn(Mono.empty());
        when(service.completeUpload(CREDENTIAL, "pre-1"))
            .thenReturn(Mono.just(new Pan123Service.CompleteUploadResult(true, 777L)));
        when(service.getDirectLinkUrl(CREDENTIAL, 777L, Pan123Properties.DirectLinkMode.shortLink))
            .thenReturn(Mono.just(DIRECT_URL));

        var attachment = handler.upload(uploadContext("big.bin", content, config)).block();

        assertNotNull(attachment);
        assertEquals("777", attachment.getMetadata().getAnnotations()
            .get(Pan123AttachmentHandler.ANNO_FILE_ID));
        verify(service, never()).getUploadDomain(any());
        verify(service, never()).singleUpload(any(), anyString(), anyLong(), anyString(),
            anyBoolean(), any(), any(), any(), anyString(), anyString(), anyLong(), any());

        var sliceCaptor = ArgumentCaptor.forClass(byte[].class);
        var numberCaptor = ArgumentCaptor.forClass(Integer.class);
        verify(service, times(3)).uploadSlice(eq(CREDENTIAL),
            eq("https://openapi-upload.123242.com"), eq("pre-1"), numberCaptor.capture(),
            sliceCaptor.capture());
        assertEquals(List.of(1, 2, 3), numberCaptor.getAllValues());
        var reassembled = new byte[content.length];
        var slices = sliceCaptor.getAllValues();
        assertEquals(List.of(524_288, 524_288, 151_424),
            slices.stream().map(bytes -> bytes.length).toList());
        int offset = 0;
        for (var slice : slices) {
            System.arraycopy(slice, 0, reassembled, offset, slice.length);
            offset += slice.length;
        }
        assertArrayEquals(content, reassembled);
        verify(service).completeUpload(CREDENTIAL, "pre-1");
    }

    @Test
    void uploadMultipartRejectsInvalidSliceSize() {
        stubCredential();
        var content = new byte[1_100_000];
        var config = """
            {"credentialSecret":"sec","rootFolderId":10,"randomFilenameMode":"none",
             "duplicateFilenameHandling":"overwrite","singleUploadThresholdMb":1,
             "maxFileSizeMb":10}
            """;
        when(service.createUpload(eq(CREDENTIAL), eq(10L), eq("big.bin"), eq(false), eq(2L),
            isNull(), anyString(), eq((long) content.length)))
            .thenReturn(Mono.just(new Pan123Service.CreateUploadResult(false, 0L, "pre-1",
                3_000_000_000L, List.of(UPLOAD_BASE))));

        var error = assertThrows(ServerErrorException.class,
            () -> handler.upload(uploadContext("big.bin", content, config)).block());

        assertTrue(error.getReason().contains("分片信息"), error.getReason());
        verify(service, never()).uploadSlice(any(), anyString(), anyString(), anyInt(),
            any(byte[].class));
        verify(service, never()).singleUpload(any(), anyString(), anyLong(), anyString(),
            anyBoolean(), any(), any(), any(), anyString(), anyString(), anyLong(), any());
    }

    @Test
    void uploadMultipartReuseSkipsSlicesAndComplete() {
        stubCredential();
        var content = new byte[1_100_000];
        var config = """
            {"credentialSecret":"sec","rootFolderId":10,"randomFilenameMode":"none",
             "duplicateFilenameHandling":"overwrite","singleUploadThresholdMb":1,
             "maxFileSizeMb":10}
            """;
        var md5 = DigestUtils.md5DigestAsHex(content);
        when(service.createUpload(eq(CREDENTIAL), eq(10L), eq("big.bin"), eq(false), eq(2L),
            isNull(), eq(md5), eq((long) content.length)))
            .thenReturn(Mono.just(new Pan123Service.CreateUploadResult(true, 888L, "", 0L,
                List.of())));
        when(service.getDirectLinkUrl(CREDENTIAL, 888L, Pan123Properties.DirectLinkMode.shortLink))
            .thenReturn(Mono.just(DIRECT_URL));

        var attachment = handler.upload(uploadContext("big.bin", content, config)).block();

        assertNotNull(attachment);
        verify(service, never()).uploadSlice(any(), anyString(), anyString(), anyInt(),
            any(byte[].class));
        verify(service, never()).completeUpload(any(), anyString());
    }

    @Test
    void reusedMultipartFileIsTrashedWhenDirectLinkFails() {
        stubCredential();
        var content = new byte[1_100_000];
        var config = """
            {"credentialSecret":"sec","rootFolderId":10,"randomFilenameMode":"none",
             "duplicateFilenameHandling":"overwrite","singleUploadThresholdMb":1,
             "maxFileSizeMb":10}
            """;
        when(service.createUpload(eq(CREDENTIAL), eq(10L), eq("big.bin"), eq(false), eq(2L),
            isNull(), anyString(), eq((long) content.length)))
            .thenReturn(Mono.just(new Pan123Service.CreateUploadResult(true, 889L, "", 0L,
                List.of())));
        when(service.getDirectLinkUrl(CREDENTIAL, 889L, Pan123Properties.DirectLinkMode.shortLink))
            .thenReturn(Mono.error(new Pan123ApiException(5100, "no link", null)));
        when(service.trash(CREDENTIAL, List.of(889L))).thenReturn(Mono.empty());

        assertThrows(ServerWebInputException.class,
            () -> handler.upload(uploadContext("big.bin", content, config)).block());

        // 分片秒传返回的是新创建的独立 fileID，直链失败时应回收
        verify(service).trash(CREDENTIAL, List.of(889L));
    }

    @Test
    void uploadMultipartWithoutAllowedServerContinuesViaUploadDomain() {
        stubCredential();
        var content = new byte[1_100_000];
        var config = """
            {"credentialSecret":"sec","rootFolderId":10,"randomFilenameMode":"none",
             "duplicateFilenameHandling":"overwrite","singleUploadThresholdMb":1,
             "maxFileSizeMb":10}
            """;
        when(service.createUpload(eq(CREDENTIAL), eq(10L), eq("big.bin"), eq(false), eq(2L),
            isNull(), anyString(), eq((long) content.length)))
            .thenReturn(Mono.just(new Pan123Service.CreateUploadResult(false, 0L, "pre-1",
                524_288L, List.of("http://openapi-upload.123242.com"))));
        when(service.getUploadDomain(CREDENTIAL)).thenReturn(Mono.just(UPLOAD_BASE));
        when(service.uploadSlice(eq(CREDENTIAL), eq(UPLOAD_BASE), eq("pre-1"), anyInt(),
            any(byte[].class))).thenReturn(Mono.empty());
        when(service.completeUpload(CREDENTIAL, "pre-1"))
            .thenReturn(Mono.just(new Pan123Service.CompleteUploadResult(true, 779L)));
        when(service.getDirectLinkUrl(CREDENTIAL, 779L, Pan123Properties.DirectLinkMode.shortLink))
            .thenReturn(Mono.just(DIRECT_URL));

        var attachment = handler.upload(uploadContext("big.bin", content, config)).block();

        assertNotNull(attachment);
        verify(service, times(3)).uploadSlice(eq(CREDENTIAL), eq(UPLOAD_BASE), eq("pre-1"),
            anyInt(), any(byte[].class));
        verify(service).completeUpload(CREDENTIAL, "pre-1");
        verify(service, never()).singleUpload(any(), anyString(), anyLong(), anyString(),
            anyBoolean(), any(), any(), any(), anyString(), anyString(), anyLong(), any());
    }

    @Test
    void uploadMultipartReuseWithoutFileIdFails() {
        stubCredential();
        var content = new byte[1_100_000];
        var config = """
            {"credentialSecret":"sec","rootFolderId":10,"randomFilenameMode":"none",
             "duplicateFilenameHandling":"overwrite","singleUploadThresholdMb":1,
             "maxFileSizeMb":10}
            """;
        when(service.createUpload(eq(CREDENTIAL), eq(10L), eq("big.bin"), eq(false), eq(2L),
            isNull(), anyString(), eq((long) content.length)))
            .thenReturn(Mono.just(new Pan123Service.CreateUploadResult(true, 0L, "", 0L,
                List.of())));
        when(service.recoverUploadedFile(eq(CREDENTIAL), eq(10L), eq("big.bin"), eq(false),
            isNull(), anyString(), eq((long) content.length), anySet(), eq(2L)))
            .thenReturn(Mono.empty());

        var error = assertThrows(ServerErrorException.class,
            () -> handler.upload(uploadContext("big.bin", content, config)).block());
        assertTrue(error.getReason().contains("缺少 fileID"), error.getReason());
        verify(service, never()).singleUpload(any(), anyString(), anyLong(), anyString(),
            anyBoolean(), any(), any(), any(), anyString(), anyString(), anyLong(), any());
    }

    @Test
    void uploadMultipartSliceFailureIsRetried() {
        stubCredential();
        var content = new byte[1_100_000];
        var config = """
            {"credentialSecret":"sec","rootFolderId":10,"randomFilenameMode":"none",
             "duplicateFilenameHandling":"overwrite","singleUploadThresholdMb":1,
             "maxFileSizeMb":10}
            """;
        when(service.createUpload(eq(CREDENTIAL), eq(10L), eq("big.bin"), eq(false), eq(2L),
            isNull(), anyString(), eq((long) content.length)))
            .thenReturn(Mono.just(new Pan123Service.CreateUploadResult(false, 0L, "pre-1",
                10_000_000L, List.of("https://openapi-upload.123242.com"))));
        var sliceCalls = new int[] {0};
        when(service.uploadSlice(eq(CREDENTIAL), eq("https://openapi-upload.123242.com"),
            eq("pre-1"), eq(1), any(byte[].class))).thenAnswer(invocation -> {
                if (sliceCalls[0]++ == 0) {
                    return Mono.error(new Pan123ApiException(-1, "temporary", null));
                }
                return Mono.empty();
            });
        when(service.completeUpload(CREDENTIAL, "pre-1"))
            .thenReturn(Mono.just(new Pan123Service.CompleteUploadResult(true, 778L)));
        when(service.getDirectLinkUrl(CREDENTIAL, 778L, Pan123Properties.DirectLinkMode.shortLink))
            .thenReturn(Mono.just(DIRECT_URL));

        var attachment = handler.upload(uploadContext("big.bin", content, config)).block();

        assertNotNull(attachment);
        verify(service, times(2)).uploadSlice(eq(CREDENTIAL),
            eq("https://openapi-upload.123242.com"), eq("pre-1"), eq(1), any(byte[].class));
    }

    @Test
    void retryableSliceErrorPredicate() {
        assertTrue(Pan123UploadPipeline.isRetryableSliceError(
            new Pan123OutcomeUnknownException("x", null)));
        assertTrue(Pan123UploadPipeline.isRetryableSliceError(
            new Pan123RequestNotSentException("x", null)));
        assertTrue(Pan123UploadPipeline.isRetryableSliceError(
            new Pan123ApiException(-1, "x", null)));
        assertEquals(false, Pan123UploadPipeline.isRetryableSliceError(
            new Pan123ApiException(500, "x", null)));
        // token 获取失败被包装为 Pan123TokenException，不应触发分片重试
        assertEquals(false, Pan123UploadPipeline.isRetryableSliceError(
            new Pan123TokenException("token", new Pan123ApiException(401, "x", null))));
        assertEquals(false, Pan123UploadPipeline.isRetryableSliceError(
            new IllegalStateException("x")));
        assertEquals(false, Pan123UploadPipeline.isRetryableSliceError(
            new IllegalArgumentException("x")));
    }

    @Test
    void overwriteSnapshotUnavailableSuccessPathDoesNotTrashOnDirectLinkFailure() {
        stubCredential();
        var config = """
            {"credentialSecret":"sec","rootFolderId":10,"randomFilenameMode":"none",
             "duplicateFilenameHandling":"overwrite"}
            """;
        when(service.findExistingUploadFileIds(CREDENTIAL, 10L, "photo.png", false, null))
            .thenReturn(Mono.error(new IllegalStateException("list failed")));
        stubSmallFileUploadSuccess(123L);
        when(service.getDirectLinkUrl(CREDENTIAL, 123L, Pan123Properties.DirectLinkMode.shortLink))
            .thenReturn(Mono.error(new Pan123ApiException(5113, "flow", null)));

        var error = assertThrows(ServerWebInputException.class,
            () -> handler.upload(uploadContext("photo.png", "hello".getBytes(
                StandardCharsets.UTF_8), config)).block());

        assertTrue(error.getReason().contains("流量不足"), error.getReason());
        // 覆盖模式下快照不可用无法确认 fileID 归属，不得当作本次新建回收
        verify(service, never()).getDirectLinkUrlOrTrash(any(), anyLong(), any());
        verify(service, never()).trash(any(), anyList());
    }

    // ---------------------------------------------------------------- delete

    @Test
    void deleteTrashesRemoteFile() {
        stubCredential();
        when(service.trash(CREDENTIAL, List.of(123L))).thenReturn(Mono.empty());
        var attachment = attachment(Map.of(Pan123AttachmentHandler.ANNO_FILE_ID, " 123 "));

        var result = handler.delete(deleteContext(attachment,
            "{\"credentialSecret\":\"sec\"}")).block();

        assertNotNull(result);
        verify(service).trash(CREDENTIAL, List.of(123L));
    }

    @Test
    void deleteSkipsWhenAnnotationRequestsIt() {
        var attachment = attachment(Map.of(
            Pan123AttachmentHandler.ANNO_FILE_ID, "123",
            Pan123AttachmentHandler.ANNO_SKIP_REMOTE_DELETION, ""));
        var result = handler.delete(deleteContext(attachment,
            "{\"credentialSecret\":\"sec\"}")).block();
        assertNotNull(result);
        verifyNoInteractions(service, resolver);
    }

    @Test
    void deleteSkipsWhenSameFileIdReferencedByAnotherAttachment() {
        stubCredential();
        var other = attachment(Map.of(Pan123AttachmentHandler.ANNO_FILE_ID, "123"));
        other.getMetadata().setName("att-2");
        when(extensionClient.<Attachment>list(eq(Attachment.class), any(), any()))
            .thenReturn(Flux.just(other));
        var attachment = attachment(Map.of(Pan123AttachmentHandler.ANNO_FILE_ID, " 123 "));

        var result = handler.delete(deleteContext(attachment,
            "{\"credentialSecret\":\"sec\"}")).block();

        assertNotNull(result);
        verify(service, never()).trash(any(), anyList());
    }

    @Test
    void deleteTrashesWithoutScanningWhenLabelIndexedAndUnshared() {
        stubCredential();
        when(service.trash(CREDENTIAL, List.of(123L))).thenReturn(Mono.empty());
        when(extensionClient.<Attachment>listAll(eq(Attachment.class), any(), any()))
            .thenReturn(Flux.empty());
        var attachment = attachment("att-1",
            Map.of(Pan123AttachmentHandler.ANNO_FILE_ID, "123"),
            Map.of(Pan123AttachmentHandler.LABEL_FILE_ID, "123"), "policy-1");

        var result = handler.delete(deleteContext(attachment,
            "{\"credentialSecret\":\"sec\"}", "policy-1")).block();

        assertNotNull(result);
        verify(extensionClient).listAll(eq(Attachment.class), any(), any());
        verify(extensionClient, never()).list(eq(Attachment.class), any(), any());
        verify(service).trash(CREDENTIAL, List.of(123L));
    }

    @Test
    void deleteSkipsWhenLabelIndexedAttachmentShared() {
        stubCredential();
        var other = attachment("att-2",
            Map.of(Pan123AttachmentHandler.ANNO_FILE_ID, "123"),
            Map.of(Pan123AttachmentHandler.LABEL_FILE_ID, "123"), "policy-1");
        when(extensionClient.<Attachment>listAll(eq(Attachment.class), any(), any()))
            .thenReturn(Flux.just(other));
        var attachment = attachment("att-1",
            Map.of(Pan123AttachmentHandler.ANNO_FILE_ID, "123"),
            Map.of(Pan123AttachmentHandler.LABEL_FILE_ID, "123"), "policy-1");

        var result = handler.delete(deleteContext(attachment,
            "{\"credentialSecret\":\"sec\"}", "policy-1")).block();

        assertNotNull(result);
        verify(service, never()).trash(any(), anyList());
    }

    @Test
    void deleteIgnoresSameFileIdFromOtherPolicy() {
        stubCredential();
        when(service.trash(CREDENTIAL, List.of(123L))).thenReturn(Mono.empty());
        var other = attachment("att-2",
            Map.of(Pan123AttachmentHandler.ANNO_FILE_ID, "123"),
            Map.of(Pan123AttachmentHandler.LABEL_FILE_ID, "123"), "policy-2");
        when(extensionClient.<Attachment>listAll(eq(Attachment.class), any(), any()))
            .thenReturn(Flux.just(other));
        var attachment = attachment("att-1",
            Map.of(Pan123AttachmentHandler.ANNO_FILE_ID, "123"),
            Map.of(Pan123AttachmentHandler.LABEL_FILE_ID, "123"), "policy-1");

        var result = handler.delete(deleteContext(attachment,
            "{\"credentialSecret\":\"sec\"}", "policy-1")).block();

        assertNotNull(result);
        verify(service).trash(CREDENTIAL, List.of(123L));
    }

    @Test
    void deleteFailsWhenReferenceCheckFailsInsteadOfLeakingRemoteFile() {
        stubCredential();
        when(extensionClient.<Attachment>list(eq(Attachment.class), any(), any()))
            .thenReturn(Flux.error(new IllegalStateException("store unavailable")));
        var attachment = attachment(Map.of(Pan123AttachmentHandler.ANNO_FILE_ID, "123"));

        var error = assertThrows(ServerErrorException.class,
            () -> handler.delete(deleteContext(attachment,
                "{\"credentialSecret\":\"sec\"}")).block());

        assertTrue(error.getReason().contains("store unavailable"), error.getReason());
        verify(service, never()).trash(any(), anyList());
    }

    @Test
    void deleteSkipsWhenFileIdMissing() {
        var attachment = attachment(Map.of());
        var result = handler.delete(deleteContext(attachment,
            "{\"credentialSecret\":\"sec\"}")).block();
        assertNotNull(result);
        verifyNoInteractions(service, resolver);
    }

    @Test
    void deleteRejectsInvalidFileId() {
        var attachment = attachment(Map.of(Pan123AttachmentHandler.ANNO_FILE_ID, "abc"));
        var error = assertThrows(ServerWebInputException.class,
            () -> handler.delete(deleteContext(attachment,
                "{\"credentialSecret\":\"sec\"}")).block());
        assertTrue(error.getReason().contains("不合法"), error.getReason());
        verifyNoInteractions(service);
    }

    @Test
    void deleteMapsServiceFailure() {
        stubCredential();
        when(service.trash(CREDENTIAL, List.of(123L)))
            .thenReturn(Mono.error(new Pan123ApiException(5113, "flow", "t")));
        var attachment = attachment(Map.of(Pan123AttachmentHandler.ANNO_FILE_ID, "123"));
        var error = assertThrows(ServerWebInputException.class,
            () -> handler.delete(deleteContext(attachment,
                "{\"credentialSecret\":\"sec\"}")).block());
        assertTrue(error.getReason().contains("流量不足"), error.getReason());
    }

    @Test
    void deleteIgnoresOtherPolicyTemplates() {
        var context = mock(Pan123AttachmentHandler.DeleteContext.class);
        when(context.policy()).thenReturn(policy("s3"));
        assertNull(handler.delete(context).block());
        verifyNoInteractions(service, resolver);
    }

    // ---------------------------------------------------------------- permalink / shared / thumbnails

    @Test
    void permalinkUsesCachedDirectUrl() {
        var attachment = attachment(Map.of(
            Pan123AttachmentHandler.ANNO_FILE_ID, "123",
            Pan123AttachmentHandler.ANNO_DIRECT_URL, DIRECT_URL));
        var url = handler.getPermalink(attachment, policy("pan123"),
            configMap("{}")).block();
        assertEquals(URI.create(DIRECT_URL), url);
        verifyNoInteractions(service, resolver);
    }

    @Test
    void permalinkFetchesWhenCacheMissingWithConfiguredMode() {
        stubCredential();
        when(service.getDirectLinkUrl(CREDENTIAL, 123L, Pan123Properties.DirectLinkMode.longLink))
            .thenReturn(Mono.just("https://1843810803.cdn.123clouddisk.com/1843810803/a.png#"));
        var attachment = attachment(Map.of(Pan123AttachmentHandler.ANNO_FILE_ID, "123"));
        var url = handler.getPermalink(attachment, policy("pan123"),
            configMap("{\"credentialSecret\":\"sec\",\"directLinkMode\":\"longLink\"}")).block();
        assertEquals(URI.create(
            "https://1843810803.cdn.123clouddisk.com/1843810803/a.png#"), url);
    }

    @Test
    void permalinkReturnsEmptyWithoutFileIdOrForOtherPolicy() {
        assertNull(handler.getPermalink(attachment(Map.of()), policy("pan123"),
            configMap("{}")).block());
        assertNull(handler.getPermalink(attachment(Map.of(
                Pan123AttachmentHandler.ANNO_FILE_ID, "123")), policy("s3"),
            configMap("{}")).block());
    }

    @Test
    void permalinkRejectsInvalidFileId() {
        assertThrows(IllegalArgumentException.class,
            () -> handler.getPermalink(attachment(Map.of(
                Pan123AttachmentHandler.ANNO_FILE_ID, "not-a-number")), policy("pan123"),
                configMap("{}")).block());
    }

    @Test
    void permalinkMapsLookupFailure() {
        stubCredential();
        when(service.getDirectLinkUrl(CREDENTIAL, 123L, Pan123Properties.DirectLinkMode.shortLink))
            .thenReturn(Mono.error(new Pan123ApiException(5100, "no direct link", null)));
        var attachment = attachment(Map.of(Pan123AttachmentHandler.ANNO_FILE_ID, "123"));
        var error = assertThrows(ServerWebInputException.class,
            () -> handler.getPermalink(attachment, policy("pan123"),
                configMap("{\"credentialSecret\":\"sec\"}")).block());
        assertTrue(error.getReason().contains("no direct link"), error.getReason());
    }

    @Test
    void sharedUrlReusesPermalinkAndIgnoresTtl() {
        var attachment = attachment(Map.of(
            Pan123AttachmentHandler.ANNO_FILE_ID, "123",
            Pan123AttachmentHandler.ANNO_DIRECT_URL, DIRECT_URL));
        var url = handler.getSharedURL(attachment, policy("pan123"), configMap("{}"),
            Duration.ofMinutes(5)).block();
        assertEquals(URI.create(DIRECT_URL), url);
    }

    @Test
    void thumbnailsAreEmptyForPan123AndOtherPolicies() {
        var thumbnails = handler.getThumbnailLinks(attachment(Map.of()), policy("pan123"),
            configMap("{}")).block();
        assertNotNull(thumbnails);
        assertTrue(thumbnails.isEmpty());
        assertNull(handler.getThumbnailLinks(attachment(Map.of()), policy("s3"),
            configMap("{}")).block());
    }

    @Test
    void shouldHandleChecksTemplateNameSafely() {
        assertTrue(handler.shouldHandle(policy("pan123")));
        assertEquals(false, handler.shouldHandle(null));
        var noSpec = new Policy();
        assertEquals(false, handler.shouldHandle(noSpec));
        assertEquals(false, handler.shouldHandle(policy(null)));
        assertEquals(false, handler.shouldHandle(policy("local")));
    }

    @Test
    void concurrentLockIsReleasedAfterFailure() {
        stubCredential();
        stubSmallFileUploadSuccess(800L);
        when(service.getDirectLinkUrl(CREDENTIAL, 800L,
            Pan123Properties.DirectLinkMode.shortLink))
            .thenReturn(Mono.error(new Pan123ApiException(5100, "no link", null)))
            .thenReturn(Mono.just(DIRECT_URL));
        when(service.trash(CREDENTIAL, List.of(800L))).thenReturn(Mono.empty());
        var config = """
            {"credentialSecret":"sec","rootFolderId":10,"randomFilenameMode":"none",
             "duplicateFilenameHandling":"overwrite"}
            """;

        assertThrows(ServerWebInputException.class,
            () -> handler.upload(uploadContext("a.png",
                "x".getBytes(StandardCharsets.UTF_8), config)).block());
        var second = handler.upload(uploadContext("a.png",
            "x".getBytes(StandardCharsets.UTF_8), config)).block();
        assertNotNull(second);
    }

    @Test
    void attachmentFromUploadHasRandomMetadataName() {
        stubCredential();
        stubSmallFileUploadSuccess(901L);
        when(service.getDirectLinkUrl(CREDENTIAL, 901L, Pan123Properties.DirectLinkMode.shortLink))
            .thenReturn(Mono.just(DIRECT_URL));
        var config = """
            {"credentialSecret":"sec","rootFolderId":10,"randomFilenameMode":"none",
             "duplicateFilenameHandling":"overwrite"}
            """;
        var attachment = handler.upload(uploadContext("a.unknownext",
            "x".getBytes(StandardCharsets.UTF_8), config)).block();
        assertNotNull(attachment);
        var name = new AtomicReference<>(attachment.getMetadata().getName());
        assertTrue(name.get().matches("[0-9a-f-]{36}"), name.get());
        assertEquals("application/octet-stream", attachment.getSpec().getMediaType());
    }

    // ---------------------------------------------------------------- extra edge cases

    @Test
    void uploadExceptionDuplicateModePassesNullDuplicate() {
        stubCredential();
        stubSmallFileUploadSuccess(950L);
        when(service.getDirectLinkUrl(CREDENTIAL, 950L,
            Pan123Properties.DirectLinkMode.shortLink)).thenReturn(Mono.just(DIRECT_URL));
        when(service.findFolderIdByPath(CREDENTIAL, 10L, List.of(), null))
            .thenReturn(Mono.just(10L));
        when(service.findFileInFolder(CREDENTIAL, 10L, "photo.png", null))
            .thenReturn(Mono.empty());
        var config = """
            {"credentialSecret":"sec","rootFolderId":10,"randomFilenameMode":"none",
             "duplicateFilenameHandling":"exception"}
            """;

        var attachment = handler.upload(uploadContext("photo.png",
            "hello".getBytes(StandardCharsets.UTF_8), config)).block();

        assertNotNull(attachment);
        verify(service).createUpload(CREDENTIAL, 10L, "photo.png", false, null, null,
            "5d41402abc4b2a76b9719d911017c592", 5L);
    }

    @Test
    void uploadEmptyFilenameFallsBackToFile() {
        stubCredential();
        stubSmallFileUploadSuccess(951L);
        when(service.getDirectLinkUrl(CREDENTIAL, 951L,
            Pan123Properties.DirectLinkMode.shortLink)).thenReturn(Mono.just(DIRECT_URL));
        var config = """
            {"credentialSecret":"sec","rootFolderId":10,"randomFilenameMode":"none",
             "duplicateFilenameHandling":"overwrite"}
            """;

        var attachment = handler.upload(uploadContext("",
            "hello".getBytes(StandardCharsets.UTF_8), config)).block();

        assertNotNull(attachment);
        assertEquals("file", attachment.getSpec().getDisplayName());
        verify(service).createUpload(CREDENTIAL, 10L, "file", false, 2L, null,
            "5d41402abc4b2a76b9719d911017c592", 5L);
    }

    @Test
    void createUploadBusinessCodeOneDoesNotFallBackToSingleUpload() {
        stubCredential();
        var content = "hello".getBytes(StandardCharsets.UTF_8);
        var config = """
            {"credentialSecret":"sec","rootFolderId":10,"randomFilenameMode":"none",
             "duplicateFilenameHandling":"overwrite"}
            """;
        when(service.createUpload(CREDENTIAL, 10L, "photo.png", false, 2L, null,
            "5d41402abc4b2a76b9719d911017c592", 5L))
            .thenReturn(Mono.error(new Pan123ApiException(1, "invalid client", null)));

        var error = assertThrows(ServerWebInputException.class,
            () -> handler.upload(uploadContext("photo.png", content, config)).block());

        assertTrue(error.getReason().contains("请检查凭据"), error.getReason());
        verify(service, never()).getUploadDomain(any());
        verify(service, never()).singleUpload(any(), anyString(), anyLong(), anyString(),
            anyBoolean(), any(), any(), any(), anyString(), anyString(), anyLong(), any());
    }

    @Test
    void createUploadTokenFailureDoesNotFallBackToSingleUpload() {
        stubCredential();
        var content = "hello".getBytes(StandardCharsets.UTF_8);
        var config = """
            {"credentialSecret":"sec","rootFolderId":10,"randomFilenameMode":"none",
             "duplicateFilenameHandling":"overwrite"}
            """;
        when(service.createUpload(CREDENTIAL, 10L, "photo.png", false, 2L, null,
            "5d41402abc4b2a76b9719d911017c592", 5L))
            .thenReturn(Mono.error(new Pan123TokenException("123 云盘凭据无效",
                new Pan123ApiException(401, "invalid token", "trace-token"))));

        var error = assertThrows(ServerWebInputException.class,
            () -> handler.upload(uploadContext("photo.png", content, config)).block());

        assertTrue(error.getReason().contains("凭据无效"), error.getReason());
        verify(service, never()).getUploadDomain(any());
        verify(service, never()).singleUpload(any(), anyString(), anyLong(), anyString(),
            anyBoolean(), any(), any(), any(), anyString(), anyString(), anyLong(), any());
        verify(service, never()).recoverUploadedFile(any(), anyLong(), anyString(),
            anyBoolean(), any(), anyString(), anyLong(), anySet(), any());
    }

    @Test
    void createUploadInvalidTokenCode40140116DoesNotFallBackToSingleUpload() {
        stubCredential();
        var content = "hello".getBytes(StandardCharsets.UTF_8);
        var config = """
            {"credentialSecret":"sec","rootFolderId":10,"randomFilenameMode":"none",
             "duplicateFilenameHandling":"overwrite"}
            """;
        when(service.createUpload(CREDENTIAL, 10L, "photo.png", false, 2L, null,
            "5d41402abc4b2a76b9719d911017c592", 5L))
            .thenReturn(Mono.error(new Pan123ApiException(40140116, "token invalid", null)));

        var error = assertThrows(ServerWebInputException.class,
            () -> handler.upload(uploadContext("photo.png", content, config)).block());

        assertTrue(error.getReason().contains("凭据无效"), error.getReason());
        verify(service, never()).getUploadDomain(any());
        verify(service, never()).singleUpload(any(), anyString(), anyLong(), anyString(),
            anyBoolean(), any(), any(), any(), anyString(), anyString(), anyLong(), any());
    }

    @Test
    void createUploadUnknownOutcomeRecoveryErrorKeepsOriginalError() {
        stubCredential();
        var content = "hello".getBytes(StandardCharsets.UTF_8);
        var config = """
            {"credentialSecret":"sec","rootFolderId":10,"randomFilenameMode":"none",
             "duplicateFilenameHandling":"overwrite"}
            """;
        when(service.createUpload(CREDENTIAL, 10L, "photo.png", false, 2L, null,
            "5d41402abc4b2a76b9719d911017c592", 5L))
            .thenReturn(Mono.error(new Pan123OutcomeUnknownException("timeout", null)));
        when(service.recoverUploadedFile(CREDENTIAL, 10L, "photo.png", false, null,
            "5d41402abc4b2a76b9719d911017c592", 5L, Set.of(), 2L))
            .thenReturn(Mono.error(new Pan123ApiException(-1, "list broken", null)));

        var error = assertThrows(ServerErrorException.class,
            () -> handler.upload(uploadContext("photo.png", content, config)).block());

        assertTrue(error.getReason().contains("timeout"), error.getReason());
        verify(service, never()).getUploadDomain(any());
        verify(service, never()).singleUpload(any(), anyString(), anyLong(), anyString(),
            anyBoolean(), any(), any(), any(), anyString(), anyString(), anyLong(), any());
        verify(service, never()).trash(any(), anyList());
    }

    @Test
    void createUploadReuseWithoutFileIdWithoutSnapshotFails() {
        stubCredential();
        var content = "hello".getBytes(StandardCharsets.UTF_8);
        var config = """
            {"credentialSecret":"sec","rootFolderId":10,"randomFilenameMode":"none",
             "duplicateFilenameHandling":"overwrite"}
            """;
        when(service.findExistingUploadFileIds(CREDENTIAL, 10L, "photo.png", false, null))
            .thenReturn(Mono.error(new IllegalStateException("list failed")));
        when(service.createUpload(CREDENTIAL, 10L, "photo.png", false, 2L, null,
            "5d41402abc4b2a76b9719d911017c592", 5L))
            .thenReturn(Mono.just(new Pan123Service.CreateUploadResult(true, 0L, "", 0L,
                List.of())));

        var error = assertThrows(ServerErrorException.class,
            () -> handler.upload(uploadContext("photo.png", content, config)).block());

        assertTrue(error.getReason().contains("缺少 fileID"), error.getReason());
        verify(service, never()).recoverUploadedFile(any(), anyLong(), anyString(),
            anyBoolean(), any(), anyString(), anyLong(), anySet(), any());
        verify(service, never()).getUploadDomain(any());
        verify(service, never()).singleUpload(any(), anyString(), anyLong(), anyString(),
            anyBoolean(), any(), any(), any(), anyString(), anyString(), anyLong(), any());
    }

    @Test
    void permalinkHandlesNullAttachmentAndMissingMetadata() {
        assertNull(handler.getPermalink(null, policy("pan123"), configMap("{}")).block());
        assertNull(handler.getPermalink(new Attachment(), policy("pan123"),
            configMap("{}")).block());
        var noAnnotations = new Attachment();
        var metadata = new Metadata();
        noAnnotations.setMetadata(metadata);
        assertNull(handler.getPermalink(noAnnotations, policy("pan123"),
            configMap("{}")).block());
        verifyNoInteractions(service, resolver);
    }

    @Test
    void deleteScanIgnoresMalformedAndUnrelatedAttachments() {
        stubCredential();
        when(service.trash(CREDENTIAL, List.of(123L))).thenReturn(Mono.empty());
        var nullMetadata = new Attachment();
        var sameName = attachment("att-1",
            Map.of(Pan123AttachmentHandler.ANNO_FILE_ID, "999"), null, "policy-1");
        var noFileId = attachment("att-3", Map.of(), null, "policy-1");
        var otherFileId = attachment("att-4",
            Map.of(Pan123AttachmentHandler.ANNO_FILE_ID, "999"), null, "policy-1");
        var noSpec = attachment("att-5",
            Map.of(Pan123AttachmentHandler.ANNO_FILE_ID, "123"), null, null);
        when(extensionClient.<Attachment>list(eq(Attachment.class), any(), any()))
            .thenAnswer(invocation -> {
                java.util.function.Predicate<Attachment> predicate = invocation.getArgument(1);
                return Flux.fromIterable(List.of(nullMetadata, sameName, noFileId, otherFileId,
                    noSpec)).filter(predicate);
            });
        var attachment = attachment("att-1",
            Map.of(Pan123AttachmentHandler.ANNO_FILE_ID, "123"), null, "policy-1");

        var result = handler.delete(deleteContext(attachment,
            "{\"credentialSecret\":\"sec\"}", "policy-1")).block();

        assertNotNull(result);
        verify(service).trash(CREDENTIAL, List.of(123L));
    }
}