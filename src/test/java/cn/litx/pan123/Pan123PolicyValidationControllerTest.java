package cn.litx.pan123;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.web.server.ServerWebInputException;
import reactor.core.publisher.Mono;

class Pan123PolicyValidationControllerTest {

    private static final Pan123Credential CREDENTIAL = new Pan123Credential("cid", "csecret");
    private static final String DOMAIN = "https://openapi-upload.123242.com";
    private static final String DIRECT_URL =
        "https://1843810803.cdn.123clouddisk.com/1843810803/321#";
    private static final String PREUPLOAD_ID = "pre-validation";

    private final Pan123Service service = mock(Pan123Service.class);
    private final Pan123CredentialResolver resolver = mock(Pan123CredentialResolver.class);
    private final Pan123PolicyValidationController controller =
        new Pan123PolicyValidationController(service, resolver);

    private Pan123Properties properties(String mode) {
        var properties = new Pan123Properties();
        properties.setCredentialSecret("sec");
        properties.setRootFolderId(10L);
        properties.setDirectLinkMode(Pan123Properties.DirectLinkMode.valueOf(mode));
        return properties;
    }

    private void stubListOk() {
        when(resolver.resolve("sec")).thenReturn(Mono.just(CREDENTIAL));
        when(service.listFiles(CREDENTIAL, 10L, 1, null, null, null))
            .thenReturn(Mono.just(new Pan123Service.FileListResult(-1L, List.of())));
        when(service.findExistingUploadFileIds(any(), anyLong(), anyString(), anyBoolean(), any()))
            .thenReturn(Mono.just(List.of()));
        when(service.getDirectLinkUrlOrTrash(any(), anyLong(), any())).thenCallRealMethod();
    }

    private void stubCreatedUpload(long fileId, Integer spaceType) {
        when(service.createUpload(eq(CREDENTIAL), eq(10L), anyString(), eq(false), isNull(),
            eq(spaceType), anyString(), anyLong()))
            .thenReturn(Mono.just(new Pan123Service.CreateUploadResult(false, 0L, PREUPLOAD_ID,
                16_777_216L, List.of(DOMAIN))));
        when(service.uploadSlice(eq(CREDENTIAL), eq(DOMAIN), eq(PREUPLOAD_ID), eq(1),
            any(byte[].class))).thenReturn(Mono.empty());
        when(service.completeUpload(CREDENTIAL, PREUPLOAD_ID))
            .thenReturn(Mono.just(new Pan123Service.CompleteUploadResult(true, fileId)));
    }

    @Test
    void validationUploadsTestFileViaCreateUploadChecksDirectLinkAndCleansUp() {
        stubListOk();
        stubCreatedUpload(321L, null);
        when(service.getDirectLinkUrl(CREDENTIAL, 321L,
            Pan123Properties.DirectLinkMode.longLink))
            .thenReturn(Mono.just(DIRECT_URL));
        when(service.trash(CREDENTIAL, List.of(321L))).thenReturn(Mono.empty());

        assertNull(controller.validatePolicyConfig(properties("longLink")).block());

        var filenameCaptor = ArgumentCaptor.forClass(String.class);
        var etagCaptor = ArgumentCaptor.forClass(String.class);
        var sizeCaptor = ArgumentCaptor.forClass(Long.class);
        verify(service).createUpload(eq(CREDENTIAL), eq(10L), filenameCaptor.capture(),
            eq(false), isNull(), isNull(), etagCaptor.capture(), sizeCaptor.capture());
        assertTrue(filenameCaptor.getValue()
            .matches("halo-pan123-validation-\\d+\\.txt"), filenameCaptor.getValue());
        assertTrue(etagCaptor.getValue().matches("[0-9a-f]{32}"), etagCaptor.getValue());
        assertTrue(sizeCaptor.getValue() > 0);
        verify(service).uploadSlice(eq(CREDENTIAL), eq(DOMAIN), eq(PREUPLOAD_ID), eq(1),
            any(byte[].class));
        verify(service).completeUpload(CREDENTIAL, PREUPLOAD_ID);
        verify(service).getDirectLinkUrl(CREDENTIAL, 321L,
            Pan123Properties.DirectLinkMode.longLink);
        verify(service).trash(CREDENTIAL, List.of(321L));
        // 校验文件名唯一，无需为恢复快照额外列举目录
        verify(service, never()).findExistingUploadFileIds(any(), anyLong(), anyString(),
            anyBoolean(), any());
    }

    @Test
    void validationHandlesReuseWithoutSliceUpload() {
        stubListOk();
        when(service.createUpload(eq(CREDENTIAL), eq(10L), anyString(), eq(false), isNull(),
            isNull(), anyString(), anyLong()))
            .thenReturn(Mono.just(new Pan123Service.CreateUploadResult(true, 322L, "", 0L,
                List.of())));
        when(service.getDirectLinkUrl(CREDENTIAL, 322L,
            Pan123Properties.DirectLinkMode.shortLink))
            .thenReturn(Mono.just(DIRECT_URL));
        when(service.trash(CREDENTIAL, List.of(322L))).thenReturn(Mono.empty());

        assertNull(controller.validatePolicyConfig(properties("shortLink")).block());

        verify(service, never()).uploadSlice(any(), anyString(), anyString(), anyInt(),
            any(byte[].class));
        verify(service, never()).completeUpload(any(), anyString());
        verify(service).trash(CREDENTIAL, List.of(322L));
    }

    @Test
    void validationContinuesTaskViaUploadDomainWhenResponseHasNoAllowedServer() {
        stubListOk();
        when(service.createUpload(eq(CREDENTIAL), eq(10L), anyString(), eq(false), isNull(),
            isNull(), anyString(), anyLong()))
            .thenReturn(Mono.just(new Pan123Service.CreateUploadResult(false, 0L, PREUPLOAD_ID,
                16_777_216L, List.of("http://openapi-upload.123242.com"))));
        when(service.getUploadDomain(CREDENTIAL)).thenReturn(Mono.just(DOMAIN));
        when(service.uploadSlice(eq(CREDENTIAL), eq(DOMAIN), eq(PREUPLOAD_ID), eq(1),
            any(byte[].class))).thenReturn(Mono.empty());
        when(service.completeUpload(CREDENTIAL, PREUPLOAD_ID))
            .thenReturn(Mono.just(new Pan123Service.CompleteUploadResult(true, 321L)));
        when(service.getDirectLinkUrl(CREDENTIAL, 321L,
            Pan123Properties.DirectLinkMode.shortLink))
            .thenReturn(Mono.just(DIRECT_URL));
        when(service.trash(CREDENTIAL, List.of(321L))).thenReturn(Mono.empty());

        assertNull(controller.validatePolicyConfig(properties("shortLink")).block());

        verify(service).uploadSlice(eq(CREDENTIAL), eq(DOMAIN), eq(PREUPLOAD_ID), eq(1),
            any(byte[].class));
        verify(service).completeUpload(CREDENTIAL, PREUPLOAD_ID);
        verify(service, never()).singleUploadBytes(any(), anyString(), anyLong(), anyString(),
            anyBoolean(), any(), any(), any(), anyString(), anyString(), anyLong(), any());
    }

    @Test
    void validationRetriesSliceFailure() {
        stubListOk();
        when(service.createUpload(eq(CREDENTIAL), eq(10L), anyString(), eq(false), isNull(),
            isNull(), anyString(), anyLong()))
            .thenReturn(Mono.just(new Pan123Service.CreateUploadResult(false, 0L, PREUPLOAD_ID,
                16_777_216L, List.of(DOMAIN))));
        var sliceCalls = new int[] {0};
        when(service.uploadSlice(eq(CREDENTIAL), eq(DOMAIN), eq(PREUPLOAD_ID), eq(1),
            any(byte[].class))).thenAnswer(invocation -> {
                if (sliceCalls[0]++ == 0) {
                    return Mono.error(new Pan123ApiException(-1, "temporary", null));
                }
                return Mono.empty();
            });
        when(service.completeUpload(CREDENTIAL, PREUPLOAD_ID))
            .thenReturn(Mono.just(new Pan123Service.CompleteUploadResult(true, 321L)));
        when(service.getDirectLinkUrl(CREDENTIAL, 321L,
            Pan123Properties.DirectLinkMode.shortLink))
            .thenReturn(Mono.just(DIRECT_URL));
        when(service.trash(CREDENTIAL, List.of(321L))).thenReturn(Mono.empty());

        assertNull(controller.validatePolicyConfig(properties("shortLink")).block());

        verify(service, times(2)).uploadSlice(eq(CREDENTIAL), eq(DOMAIN), eq(PREUPLOAD_ID),
            eq(1), any(byte[].class));
    }

    @Test
    void validationFallsBackToSingleUploadWhenCreateRejected() {
        stubListOk();
        when(service.createUpload(eq(CREDENTIAL), eq(10L), anyString(), eq(false), isNull(),
            isNull(), anyString(), anyLong()))
            .thenReturn(Mono.error(new Pan123ApiException(500, "temporary", null)));
        when(service.getUploadDomain(CREDENTIAL)).thenReturn(Mono.just(DOMAIN));
        when(service.singleUploadBytes(eq(CREDENTIAL), eq(DOMAIN), eq(10L), anyString(),
            eq(false), isNull(), isNull(), any(byte[].class), anyString(), anyString(),
            anyLong(), any()))
            .thenReturn(Mono.just(new Pan123Service.UploadedFile(323L, false)));
        when(service.getDirectLinkUrl(CREDENTIAL, 323L,
            Pan123Properties.DirectLinkMode.shortLink))
            .thenReturn(Mono.just(DIRECT_URL));
        when(service.trash(CREDENTIAL, List.of(323L))).thenReturn(Mono.empty());

        assertNull(controller.validatePolicyConfig(properties("shortLink")).block());

        verify(service).singleUploadBytes(eq(CREDENTIAL), eq(DOMAIN), eq(10L), anyString(),
            eq(false), isNull(), isNull(), any(byte[].class), anyString(), anyString(),
            anyLong(), any());
        verify(service, never()).uploadSlice(any(), anyString(), anyString(), anyInt(),
            any(byte[].class));
        verify(service).trash(CREDENTIAL, List.of(323L));
    }

    @Test
    void validationTrashesTestFileWhenDirectLinkFails() {
        stubListOk();
        stubCreatedUpload(321L, null);
        when(service.getDirectLinkUrl(CREDENTIAL, 321L,
            Pan123Properties.DirectLinkMode.shortLink))
            .thenReturn(Mono.error(new Pan123ApiException(5100, "no direct link", null)));
        var trashSubscriptions = new java.util.concurrent.atomic.AtomicInteger();
        when(service.trash(CREDENTIAL, List.of(321L))).thenReturn(
            Mono.defer(() -> {
                trashSubscriptions.incrementAndGet();
                return Mono.empty();
            }));

        var error = assertThrows(ServerWebInputException.class,
            () -> controller.validatePolicyConfig(properties("shortLink")).block());

        assertTrue(error.getReason().contains("no direct link"), error.getReason());
        // 仅失败分支里实际订阅的那次 trash 执行，后续清理分支不会执行
        assertEquals(1, trashSubscriptions.get());
    }

    @Test
    void validationKeepsOriginalErrorWhenCleanupAlsoFails() {
        stubListOk();
        stubCreatedUpload(321L, null);
        when(service.getDirectLinkUrl(CREDENTIAL, 321L,
            Pan123Properties.DirectLinkMode.shortLink))
            .thenReturn(Mono.error(new Pan123ApiException(5100, "no direct link", null)));
        when(service.trash(CREDENTIAL, List.of(321L)))
            .thenReturn(Mono.error(new IllegalStateException("cleanup failed")));

        var error = assertThrows(ServerWebInputException.class,
            () -> controller.validatePolicyConfig(properties("shortLink")).block());
        assertTrue(error.getReason().contains("no direct link"), error.getReason());
    }

    @Test
    void validationSucceedsEvenWhenFinalCleanupFails() {
        stubListOk();
        stubCreatedUpload(321L, null);
        when(service.getDirectLinkUrl(CREDENTIAL, 321L,
            Pan123Properties.DirectLinkMode.shortLink))
            .thenReturn(Mono.just(DIRECT_URL));
        when(service.trash(CREDENTIAL, List.of(321L)))
            .thenReturn(Mono.error(new IllegalStateException("cleanup failed")));

        assertNull(controller.validatePolicyConfig(properties("shortLink")).block());
        verify(service).trash(CREDENTIAL, List.of(321L));
    }

    @Test
    void validationFailsBeforeUploadWhenRootFolderUnreadable() {
        when(resolver.resolve("sec")).thenReturn(Mono.just(CREDENTIAL));
        when(service.listFiles(CREDENTIAL, 10L, 1, null, null, null))
            .thenReturn(Mono.error(new Pan123ApiException(1, "folder not found", "trace")));

        var error = assertThrows(ServerWebInputException.class,
            () -> controller.validatePolicyConfig(properties("shortLink")).block());
        assertTrue(error.getReason().contains("folder not found"), error.getReason());
        verify(service, never()).createUpload(any(), anyLong(), anyString(), anyBoolean(), any(),
            any(), anyString(), anyLong());
    }

    @Test
    void validationFailsWhenUploadFails() {
        stubListOk();
        when(service.createUpload(eq(CREDENTIAL), eq(10L), anyString(), eq(false), isNull(),
            isNull(), anyString(), anyLong()))
            .thenReturn(Mono.error(new Pan123ApiException(-1, "upload failed", null)));
        when(service.getUploadDomain(CREDENTIAL)).thenReturn(Mono.just(DOMAIN));
        when(service.singleUploadBytes(eq(CREDENTIAL), eq(DOMAIN), eq(10L), anyString(),
            eq(false), isNull(), isNull(), any(byte[].class), anyString(), anyString(),
            anyLong(), any()))
            .thenReturn(Mono.error(new Pan123ApiException(-1, "upload failed", null)));

        var error = assertThrows(ServerWebInputException.class,
            () -> controller.validatePolicyConfig(properties("shortLink")).block());
        assertEquals("upload failed", error.getReason());
        verify(service, never()).getDirectLinkUrl(any(), anyLong(), any());
        verify(service, never()).trash(any(), any());
    }

    @Test
    void validationHandlesNullPropertiesAsCredentialError() {
        when(resolver.resolve(null)).thenReturn(Mono.error(
            new IllegalArgumentException("未配置 123 云盘开放平台凭据 Secret")));

        var error = assertThrows(ServerWebInputException.class,
            () -> controller.validatePolicyConfig(null).block());
        assertEquals("未配置 123 云盘开放平台凭据 Secret", error.getReason());
        verifyNoInteractions(service);
    }

    @Test
    void validationRejectsRootFolderIdZeroBeforeListing() {
        when(resolver.resolve("sec")).thenReturn(Mono.just(CREDENTIAL));
        var properties = properties("shortLink");
        properties.setRootFolderId(0L);

        var error = assertThrows(ServerWebInputException.class,
            () -> controller.validatePolicyConfig(properties).block());
        assertTrue(error.getReason().contains("不支持启用直链空间"), error.getReason());
        assertTrue(error.getReason().contains("0"), error.getReason());
        verifyNoInteractions(service);
    }

    @Test
    void validationPassesSpaceTypeWhenConfigured() {
        when(resolver.resolve("sec")).thenReturn(Mono.just(CREDENTIAL));
        when(service.listFiles(CREDENTIAL, 10L, 1, null, null, 3))
            .thenReturn(Mono.just(new Pan123Service.FileListResult(-1L, List.of())));
        when(service.findExistingUploadFileIds(any(), anyLong(), anyString(), anyBoolean(), any()))
            .thenReturn(Mono.just(List.of()));
        when(service.getDirectLinkUrlOrTrash(any(), anyLong(), any())).thenCallRealMethod();
        stubCreatedUpload(321L, 3);
        when(service.getDirectLinkUrl(CREDENTIAL, 321L,
            Pan123Properties.DirectLinkMode.shortLink))
            .thenReturn(Mono.just(DIRECT_URL));
        when(service.trash(CREDENTIAL, List.of(321L))).thenReturn(Mono.empty());
        var properties = properties("shortLink");
        properties.setSpaceType(Pan123Properties.SpaceType.commercial);

        assertNull(controller.validatePolicyConfig(properties).block());
        verify(service).listFiles(CREDENTIAL, 10L, 1, null, null, 3);
        verify(service, times(1)).createUpload(eq(CREDENTIAL), eq(10L), anyString(), eq(false),
            isNull(), eq(3), anyString(), anyLong());
    }

    @Test
    void validationUploadsBytesAcrossMultipleSlices() {
        stubListOk();
        when(service.createUpload(eq(CREDENTIAL), eq(10L), anyString(), eq(false), isNull(),
            isNull(), anyString(), anyLong()))
            .thenReturn(Mono.just(new Pan123Service.CreateUploadResult(false, 0L, PREUPLOAD_ID,
                16L, List.of(DOMAIN))));
        var slices = new java.util.concurrent.ConcurrentHashMap<Integer, byte[]>();
        when(service.uploadSlice(eq(CREDENTIAL), eq(DOMAIN), eq(PREUPLOAD_ID), anyInt(),
            any(byte[].class))).thenAnswer(invocation -> {
                slices.put(invocation.getArgument(3), invocation.getArgument(4));
                return Mono.empty();
            });
        when(service.completeUpload(CREDENTIAL, PREUPLOAD_ID))
            .thenReturn(Mono.just(new Pan123Service.CompleteUploadResult(true, 321L)));
        when(service.getDirectLinkUrl(CREDENTIAL, 321L,
            Pan123Properties.DirectLinkMode.shortLink))
            .thenReturn(Mono.just(DIRECT_URL));
        when(service.trash(CREDENTIAL, List.of(321L))).thenReturn(Mono.empty());

        assertNull(controller.validatePolicyConfig(properties("shortLink")).block());

        assertTrue(slices.size() >= 2, "expected multiple slices, got " + slices.size());
        var sliceNumbers = new java.util.ArrayList<>(slices.keySet());
        java.util.Collections.sort(sliceNumbers);
        for (int i = 0; i < sliceNumbers.size(); i++) {
            assertEquals(i + 1, sliceNumbers.get(i));
        }
        verify(service, times(slices.size())).uploadSlice(eq(CREDENTIAL), eq(DOMAIN),
            eq(PREUPLOAD_ID), anyInt(), any(byte[].class));
        verify(service).completeUpload(CREDENTIAL, PREUPLOAD_ID);
    }
}
