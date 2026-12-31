package cn.litx.pan123;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;
import org.junit.jupiter.api.Test;
import run.halo.app.extension.ConfigMap;

class Pan123PropertiesTest {

    private static ConfigMap configMap(String json) {
        var configMap = new ConfigMap();
        configMap.setData(Map.of("default", json));
        return configMap;
    }

    @Test
    void parsesAndNormalizesValues() {
        var properties = Pan123Properties.fromConfigMap(configMap("""
            {
              "credentialSecret": "pan123-cred",
              "rootFolderId": 47294154,
              "location": "/halo/${year}/${month}/",
              "randomFilenameMode": "custom",
              "customTemplate": "${origin-filename}-x",
              "randomStringLength": 99,
              "duplicateFilenameHandling": "overwrite",
              "spaceType": "commercial",
              "directLinkMode": "longLink",
              "singleUploadThresholdMb": 2000,
              "maxFileSizeMb": 20000
            }
            """));

        assertEquals("pan123-cred", properties.getCredentialSecret());
        assertEquals(47294154L, properties.resolvedRootFolderId());
        assertEquals("halo/${year}/${month}", properties.getLocation());
        assertEquals(8, properties.getRandomStringLength());
        assertEquals(1024L * 1024 * 1024, properties.singleUploadThresholdBytes());
        assertEquals(10240L * 1024 * 1024, properties.maxFileSizeBytes());
        assertEquals(3, properties.spaceTypeValue());
        assertEquals(Pan123Properties.DirectLinkMode.longLink, properties.getDirectLinkMode());
        assertEquals(3, properties.rawLocationSegments().size());
    }

    @Test
    void defaultsAreSafe() {
        var properties = Pan123Properties.fromConfigMap(configMap("{}"));
        assertEquals(0L, properties.resolvedRootFolderId());
        assertEquals("", properties.getLocation());
        assertEquals(Pan123Properties.RandomFilenameMode.uuid, properties.getRandomFilenameMode());
        assertEquals(Pan123Properties.DuplicateFilenameHandling.randomAlphanumeric,
            properties.getDuplicateFilenameHandling());
        assertNull(properties.spaceTypeValue());
        assertEquals(Pan123Properties.DirectLinkMode.shortLink,
            properties.getDirectLinkMode());
        assertEquals(50L * 1024 * 1024, properties.singleUploadThresholdBytes());
        assertEquals(10240L * 1024 * 1024, properties.maxFileSizeBytes());
    }

    @Test
    void handlesNullConfigMap() {
        var properties = Pan123Properties.fromConfigMap(null);
        assertEquals(0L, properties.resolvedRootFolderId());
    }

    @Test
    void handlesConfigMapWithoutDataOrDefaultKey() {
        var empty = new ConfigMap();
        assertEquals(0L, Pan123Properties.fromConfigMap(empty).resolvedRootFolderId());

        var noDefault = new ConfigMap();
        noDefault.setData(Map.of("other", "{}"));
        assertEquals(0L, Pan123Properties.fromConfigMap(noDefault).resolvedRootFolderId());
    }

    @Test
    void rejectsMalformedJson() {
        var error = org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
            () -> Pan123Properties.fromConfigMap(configMap("{not-json")));
        assertTrue(error.getMessage().startsWith("无法解析 123 云盘存储策略配置"),
            error.getMessage());
    }

    @Test
    void normalizesOutOfRangeAndNullValues() {
        var properties = Pan123Properties.fromConfigMap(configMap("""
            {
              "rootFolderId": -5,
              "location": null,
              "randomFilenameMode": null,
              "randomStringLength": 2,
              "duplicateFilenameHandling": null,
              "spaceType": null,
              "directLinkMode": null,
              "singleUploadThresholdMb": 0,
              "maxFileSizeMb": 0,
              "customTemplate": null
            }
            """));
        assertEquals(0L, properties.resolvedRootFolderId());
        assertEquals("", properties.getLocation());
        assertEquals(Pan123Properties.RandomFilenameMode.uuid, properties.getRandomFilenameMode());
        assertEquals(8, properties.getRandomStringLength());
        assertEquals(Pan123Properties.DuplicateFilenameHandling.randomAlphanumeric,
            properties.getDuplicateFilenameHandling());
        assertEquals(Pan123Properties.SpaceType.personal, properties.getSpaceType());
        assertNull(properties.spaceTypeValue());
        assertEquals(Pan123Properties.DirectLinkMode.shortLink,
            properties.getDirectLinkMode());
        assertEquals(50L * 1024 * 1024, properties.singleUploadThresholdBytes());
        assertEquals(10240L * 1024 * 1024, properties.maxFileSizeBytes());
        assertEquals("${origin-filename}", properties.getCustomTemplate());
    }

    @Test
    void acceptsStringEncodedNumbersFromConfigMap() {
        var properties = Pan123Properties.fromConfigMap(configMap("""
            {
              "rootFolderId": "47294154",
              "singleUploadThresholdMb": "10",
              "maxFileSizeMb": "5000",
              "randomStringLength": "12"
            }
            """));
        assertEquals(47294154L, properties.resolvedRootFolderId());
        assertEquals(10L * 1024 * 1024, properties.singleUploadThresholdBytes());
        assertEquals(5000L * 1024 * 1024, properties.maxFileSizeBytes());
        assertEquals(12, properties.getRandomStringLength());
    }

    @Test
    void acceptsEmptyStringsAsDefaults() {
        var properties = Pan123Properties.fromConfigMap(configMap("""
            {
              "singleUploadThresholdMb": "",
              "maxFileSizeMb": ""
            }
            """));
        assertEquals(50L * 1024 * 1024, properties.singleUploadThresholdBytes());
        assertEquals(10240L * 1024 * 1024, properties.maxFileSizeBytes());
    }

    @Test
    void locationSlashesAndWhitespaceAreTrimmed() {
        var properties = Pan123Properties.fromConfigMap(configMap("""
            {"location": "  ///halo/${year}/${month}//  "}
            """));
        assertEquals("halo/${year}/${month}", properties.getLocation());
        var segments = properties.rawLocationSegments();
        assertEquals(3, segments.size());
        assertEquals("halo", segments.getFirst());

        properties.setLocation("   ");
        assertTrue(properties.rawLocationSegments().isEmpty());
    }

    @Test
    void spaceTypePersonalReturnsNullAndCommercialReturnsThree() {
        var properties = new Pan123Properties();
        assertNull(properties.spaceTypeValue());
        properties.setSpaceType(Pan123Properties.SpaceType.commercial);
        assertEquals(3, properties.spaceTypeValue());
    }

    @Test
    void jsonNullConfigFallsBackToDefaults() {
        var properties = Pan123Properties.fromConfigMap(configMap("null"));
        assertEquals(0L, properties.resolvedRootFolderId());
        assertEquals("", properties.getLocation());
        assertEquals(Pan123Properties.RandomFilenameMode.uuid, properties.getRandomFilenameMode());
        assertEquals(50L * 1024 * 1024, properties.singleUploadThresholdBytes());
    }

    @Test
    void gettersSettersAndNullSafeComputedValues() {
        var properties = new Pan123Properties();
        properties.setRootFolderId(123L);
        assertEquals(123L, properties.getRootFolderId());
        properties.setSingleUploadThresholdMb(5L);
        assertEquals(5L, properties.getSingleUploadThresholdMb());

        properties.setRootFolderId(null);
        properties.setSingleUploadThresholdMb(null);
        properties.setMaxFileSizeMb(null);
        assertEquals(0L, properties.resolvedRootFolderId());
        assertEquals(50L * 1024 * 1024, properties.singleUploadThresholdBytes());
        assertEquals(10240L * 1024 * 1024, properties.maxFileSizeBytes());

        properties.setRootFolderId(-7L);
        assertEquals(0L, properties.resolvedRootFolderId());
    }

    @Test
    void onlySlashesLocationBecomesEmpty() {
        var properties = Pan123Properties.fromConfigMap(configMap("{\"location\":\"///\"}"));
        assertEquals("", properties.getLocation());
        assertTrue(properties.rawLocationSegments().isEmpty());
        assertEquals(8, Pan123Properties.fromConfigMap(
            configMap("{\"randomStringLength\":null}")).getRandomStringLength());
    }
}