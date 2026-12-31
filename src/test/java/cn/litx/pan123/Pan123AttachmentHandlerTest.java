package cn.litx.pan123;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.util.List;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import run.halo.app.extension.ReactiveExtensionClient;

class Pan123AttachmentHandlerTest {

    private final Pan123Service service = mock(Pan123Service.class);
    private final Pan123AttachmentHandler handler =
        new Pan123AttachmentHandler(service, mock(Pan123CredentialResolver.class),
            mock(ReactiveExtensionClient.class));
    private final Pan123Credential credential = new Pan123Credential("client-id", "secret");

    @Test
    void randomFilenameKeptWhenNoDuplicateExists() {
        var properties = new Pan123Properties();
        properties.setDuplicateFilenameHandling(
            Pan123Properties.DuplicateFilenameHandling.randomAlphanumeric);
        when(service.findFolderIdByPath(credential, 10L, List.of("dir"), null))
            .thenReturn(Mono.just(100L));
        when(service.findFileInFolder(credential, 100L, "adqyacsx.mp4", null))
            .thenReturn(Mono.empty());

        var result = handler.resolveFinalFileName(credential, 10L, List.of("dir"),
            "adqyacsx.mp4", properties).block();

        assertEquals("adqyacsx.mp4", result);
    }

    @Test
    void randomSuffixAppendedOnlyWhenDuplicateExists() {
        var properties = new Pan123Properties();
        properties.setDuplicateFilenameHandling(
            Pan123Properties.DuplicateFilenameHandling.randomAlphabetic);
        var existing = new Pan123Service.FileItem(1L, "photo.png", 0, 1L, "", 0, 100L);
        when(service.findFolderIdByPath(credential, 10L, List.of(), null))
            .thenReturn(Mono.just(10L));
        when(service.findFileInFolder(credential, 10L, "photo.png", null))
            .thenReturn(Mono.just(existing));

        var result = handler.resolveFinalFileName(credential, 10L, List.of(), "photo.png",
            properties).block();

        assertTrue(result.matches("photo-[a-z]{4}\\.png"), result);
    }

    @Test
    void missingTargetFolderMeansNoDuplicate() {
        var properties = new Pan123Properties();
        when(service.findFolderIdByPath(credential, 10L, List.of("new-dir"), null))
            .thenReturn(Mono.empty());

        var result = handler.resolveFinalFileName(credential, 10L, List.of("new-dir"),
            "adqyacsx.mp4", properties).block();

        assertEquals("adqyacsx.mp4", result);
    }

    @Test
    void exceptionHandlingRejectsExistingFile() {
        var properties = new Pan123Properties();
        properties.setDuplicateFilenameHandling(
            Pan123Properties.DuplicateFilenameHandling.exception);
        var existing = new Pan123Service.FileItem(1L, "photo.png", 0, 1L, "", 0, 10L);
        when(service.findFolderIdByPath(credential, 10L, List.of(), null))
            .thenReturn(Mono.just(10L));
        when(service.findFileInFolder(credential, 10L, "photo.png", null))
            .thenReturn(Mono.just(existing));

        var error = assertThrows(IllegalArgumentException.class,
            () -> handler.resolveFinalFileName(credential, 10L, List.of(), "photo.png",
                properties).block());
        assertEquals("Duplicate filename: photo.png", error.getMessage());
    }

    @Test
    void overwriteSkipsDuplicateLookup() {
        var properties = new Pan123Properties();
        properties.setDuplicateFilenameHandling(
            Pan123Properties.DuplicateFilenameHandling.overwrite);

        var result = handler.resolveFinalFileName(credential, 10L, List.of("dir"),
            "photo.png", properties).block();

        assertEquals("photo.png", result);
        verifyNoInteractions(service);
    }

    @Test
    void describeErrorIncludesApiCodeTraceAndFallbackName() {
        assertEquals("code=429, traceId=trace-1, message=too many",
            Pan123Service.describeError(
                new Pan123ApiException(429, "too many", "trace-1")));
        assertEquals("code=500, message=123 云盘接口调用失败",
            Pan123Service.describeError(new Pan123ApiException(500, null, null)));
        assertEquals("IllegalStateException: boom",
            Pan123Service.describeError(new IllegalStateException("boom")));
        assertEquals("IllegalStateException",
            Pan123Service.describeError(new IllegalStateException()));
    }
}