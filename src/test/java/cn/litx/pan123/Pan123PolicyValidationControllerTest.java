package cn.litx.pan123;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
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

import java.nio.file.Files;
import java.nio.file.Path;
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
        when(service.getUploadDomain(CREDENTIAL)).thenReturn(Mono.just(DOMAIN));
    }

    @Test
    void validationUploadsTestFileChecksDirectLinkAndCleansUp() {
        stubListOk();
        when(service.singleUpload(eq(CREDENTIAL), eq(DOMAIN), eq(10L), anyString(), eq(false),
            isNull(), isNull(), any(Path.class), anyString(), anyString(), anyLong()))
            .thenReturn(Mono.just(new Pan123Service.SingleUploadResult(321L, true)));
        when(service.getDirectLinkUrl(CREDENTIAL, 321L,
            Pan123Properties.DirectLinkMode.longLink))
            .thenReturn(Mono.just(DIRECT_URL));
        when(service.trash(CREDENTIAL, List.of(321L))).thenReturn(Mono.empty());

        assertNull(controller.validatePolicyConfig(properties("longLink")).block());

        var pathCaptor = ArgumentCaptor.forClass(Path.class);
        var filenameCaptor = ArgumentCaptor.forClass(String.class);
        var etagCaptor = ArgumentCaptor.forClass(String.class);
        var sizeCaptor = ArgumentCaptor.forClass(Long.class);
        verify(service).singleUpload(eq(CREDENTIAL), eq(DOMAIN), eq(10L),
            filenameCaptor.capture(), eq(false), isNull(), isNull(), pathCaptor.capture(),
            anyString(), etagCaptor.capture(), sizeCaptor.capture());
        assertTrue(filenameCaptor.getValue()
            .matches("halo-pan123-validation-\\d+\\.txt"), filenameCaptor.getValue());
        assertTrue(etagCaptor.getValue().matches("[0-9a-f]{32}"), etagCaptor.getValue());
        assertTrue(sizeCaptor.getValue() > 0);
        assertFalse(Files.exists(pathCaptor.getValue()));
        verify(service).getDirectLinkUrl(CREDENTIAL, 321L,
            Pan123Properties.DirectLinkMode.longLink);
        verify(service).trash(CREDENTIAL, List.of(321L));
    }

    @Test
    void validationTrashesTestFileWhenDirectLinkFails() {
        stubListOk();
        when(service.singleUpload(eq(CREDENTIAL), eq(DOMAIN), eq(10L), anyString(), eq(false),
            isNull(), isNull(), any(Path.class), anyString(), anyString(), anyLong()))
            .thenReturn(Mono.just(new Pan123Service.SingleUploadResult(321L, true)));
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
        when(service.singleUpload(eq(CREDENTIAL), eq(DOMAIN), eq(10L), anyString(), eq(false),
            isNull(), isNull(), any(Path.class), anyString(), anyString(), anyLong()))
            .thenReturn(Mono.just(new Pan123Service.SingleUploadResult(321L, true)));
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
        when(service.singleUpload(eq(CREDENTIAL), eq(DOMAIN), eq(10L), anyString(), eq(false),
            isNull(), isNull(), any(Path.class), anyString(), anyString(), anyLong()))
            .thenReturn(Mono.just(new Pan123Service.SingleUploadResult(321L, true)));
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
        verify(service, never()).getUploadDomain(any());
        verify(service, never()).singleUpload(any(), anyString(), anyLong(), anyString(),
            anyBoolean(), any(), any(), any(), anyString(), anyString(), anyLong());
    }

    @Test
    void validationFailsWhenUploadFails() {
        stubListOk();
        when(service.singleUpload(eq(CREDENTIAL), eq(DOMAIN), eq(10L), anyString(), eq(false),
            isNull(), isNull(), any(Path.class), anyString(), anyString(), anyLong()))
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
        when(service.getUploadDomain(CREDENTIAL)).thenReturn(Mono.just(DOMAIN));
        when(service.singleUpload(eq(CREDENTIAL), eq(DOMAIN), eq(10L), anyString(), eq(false),
            isNull(), eq(3), any(Path.class), anyString(), anyString(), anyLong()))
            .thenReturn(Mono.just(new Pan123Service.SingleUploadResult(321L, true)));
        when(service.getDirectLinkUrl(CREDENTIAL, 321L,
            Pan123Properties.DirectLinkMode.shortLink))
            .thenReturn(Mono.just(DIRECT_URL));
        when(service.trash(CREDENTIAL, List.of(321L))).thenReturn(Mono.empty());
        var properties = properties("shortLink");
        properties.setSpaceType(Pan123Properties.SpaceType.commercial);

        assertNull(controller.validatePolicyConfig(properties).block());
        verify(service).listFiles(CREDENTIAL, 10L, 1, null, null, 3);
        verify(service, times(1)).singleUpload(eq(CREDENTIAL), eq(DOMAIN), eq(10L),
            anyString(), eq(false), isNull(), eq(3), any(Path.class), anyString(), anyString(),
            anyLong());
    }
}