package cn.litx.pan123;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.List;
import org.springframework.util.StringUtils;
import run.halo.app.extension.ConfigMap;

/**
 * 存储策略配置模型，对应 PolicyTemplate {@code pan123} 的表单数据。
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public class Pan123Properties {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static final long DEFAULT_SINGLE_UPLOAD_MB = 50L;
    private static final long MAX_SINGLE_UPLOAD_MB = 1024L;
    private static final long MAX_FILE_SIZE_MB = 10240L;
    private static final long ONE_MB = 1024L * 1024L;

    /**
     * 保存 clientId / clientSecret 的 Halo Secret 名称。
     */
    private String credentialSecret;

    /**
     * 上传根目录的 123 云盘文件夹 ID。0 表示 123 云盘根目录，但根目录不支持启用直链空间，
     * 实际使用必须填写已启用直链空间的非 0 文件夹 ID。
     */
    private Long rootFolderId = 0L;

    /**
     * 上传目录模板，支持占位符。
     */
    private String location = "";

    private RandomFilenameMode randomFilenameMode = RandomFilenameMode.uuid;

    private String customTemplate = "${origin-filename}";

    private Integer randomStringLength = 8;

    private DuplicateFilenameHandling duplicateFilenameHandling =
        DuplicateFilenameHandling.randomAlphanumeric;

    private SpaceType spaceType = SpaceType.personal;

    private DirectLinkMode directLinkMode = DirectLinkMode.shortLink;

    private Long singleUploadThresholdMb = DEFAULT_SINGLE_UPLOAD_MB;

    private Long maxFileSizeMb = MAX_FILE_SIZE_MB;

    public enum RandomFilenameMode {
        none, custom, uuid, timestampMs, dateWithString, datetimeWithString, withString, string
    }

    public enum DuplicateFilenameHandling {
        randomAlphanumeric, randomAlphabetic, overwrite, exception
    }

    public enum SpaceType {
        personal, commercial
    }

    public enum DirectLinkMode {
        shortLink, longLink
    }

    public static Pan123Properties fromConfigMap(ConfigMap configMap) {
        if (configMap == null || configMap.getData() == null) {
            return new Pan123Properties();
        }
        var json = configMap.getData().getOrDefault("default", "{}");
        try {
            var properties = MAPPER.readValue(json, Pan123Properties.class);
            return properties == null ? new Pan123Properties() : properties.normalize();
        } catch (Exception e) {
            throw new IllegalArgumentException("无法解析 123 云盘存储策略配置: " + e.getMessage(), e);
        }
    }

    public Pan123Properties normalize() {
        if (rootFolderId == null || rootFolderId < 0) {
            rootFolderId = 0L;
        }
        if (location == null) {
            location = "";
        } else {
            location = location.trim();
            while (location.startsWith("/")) {
                location = location.substring(1);
            }
            while (location.endsWith("/")) {
                location = location.substring(0, location.length() - 1);
            }
        }
        if (randomStringLength == null || randomStringLength < 4 || randomStringLength > 16) {
            randomStringLength = 8;
        }
        if (randomFilenameMode == null) {
            randomFilenameMode = RandomFilenameMode.uuid;
        }
        if (duplicateFilenameHandling == null) {
            duplicateFilenameHandling = DuplicateFilenameHandling.randomAlphanumeric;
        }
        if (spaceType == null) {
            spaceType = SpaceType.personal;
        }
        if (directLinkMode == null) {
            directLinkMode = DirectLinkMode.shortLink;
        }
        if (singleUploadThresholdMb == null || singleUploadThresholdMb < 1) {
            singleUploadThresholdMb = DEFAULT_SINGLE_UPLOAD_MB;
        } else if (singleUploadThresholdMb > MAX_SINGLE_UPLOAD_MB) {
            singleUploadThresholdMb = MAX_SINGLE_UPLOAD_MB;
        }
        if (maxFileSizeMb == null || maxFileSizeMb < 1) {
            maxFileSizeMb = MAX_FILE_SIZE_MB;
        } else if (maxFileSizeMb > MAX_FILE_SIZE_MB) {
            maxFileSizeMb = MAX_FILE_SIZE_MB;
        }
        if (customTemplate == null) {
            customTemplate = "${origin-filename}";
        }
        return this;
    }

    public long resolvedRootFolderId() {
        return rootFolderId == null ? 0L : Math.max(0L, rootFolderId);
    }

    public long singleUploadThresholdBytes() {
        long mb = singleUploadThresholdMb == null ? DEFAULT_SINGLE_UPLOAD_MB
            : singleUploadThresholdMb;
        return Math.min(mb, MAX_SINGLE_UPLOAD_MB) * ONE_MB;
    }

    public long maxFileSizeBytes() {
        long mb = maxFileSizeMb == null ? MAX_FILE_SIZE_MB : maxFileSizeMb;
        return Math.min(mb, MAX_FILE_SIZE_MB) * ONE_MB;
    }

    public Integer spaceTypeValue() {
        return spaceType == SpaceType.commercial ? 3 : null;
    }

    /**
     * 逻辑目录分段（尚未渲染占位符）。
     */
    public List<String> rawLocationSegments() {
        if (!StringUtils.hasText(location)) {
            return List.of();
        }
        return List.of(location.split("/")).stream()
            .filter(StringUtils::hasText)
            .toList();
    }

    public String getCredentialSecret() {
        return credentialSecret;
    }

    public void setCredentialSecret(String credentialSecret) {
        this.credentialSecret = credentialSecret;
    }

    public Long getRootFolderId() {
        return rootFolderId;
    }

    public void setRootFolderId(Long rootFolderId) {
        this.rootFolderId = rootFolderId;
    }

    public String getLocation() {
        return location;
    }

    public void setLocation(String location) {
        this.location = location;
    }

    public RandomFilenameMode getRandomFilenameMode() {
        return randomFilenameMode;
    }

    public void setRandomFilenameMode(RandomFilenameMode randomFilenameMode) {
        this.randomFilenameMode = randomFilenameMode;
    }

    public String getCustomTemplate() {
        return customTemplate;
    }

    public void setCustomTemplate(String customTemplate) {
        this.customTemplate = customTemplate;
    }

    public Integer getRandomStringLength() {
        return randomStringLength;
    }

    public void setRandomStringLength(Integer randomStringLength) {
        this.randomStringLength = randomStringLength;
    }

    public DuplicateFilenameHandling getDuplicateFilenameHandling() {
        return duplicateFilenameHandling;
    }

    public void setDuplicateFilenameHandling(DuplicateFilenameHandling duplicateFilenameHandling) {
        this.duplicateFilenameHandling = duplicateFilenameHandling;
    }

    public SpaceType getSpaceType() {
        return spaceType;
    }

    public void setSpaceType(SpaceType spaceType) {
        this.spaceType = spaceType;
    }

    public DirectLinkMode getDirectLinkMode() {
        return directLinkMode;
    }

    public void setDirectLinkMode(DirectLinkMode directLinkMode) {
        this.directLinkMode = directLinkMode;
    }

    public Long getSingleUploadThresholdMb() {
        return singleUploadThresholdMb;
    }

    public void setSingleUploadThresholdMb(Long singleUploadThresholdMb) {
        this.singleUploadThresholdMb = singleUploadThresholdMb;
    }

    public Long getMaxFileSizeMb() {
        return maxFileSizeMb;
    }

    public void setMaxFileSizeMb(Long maxFileSizeMb) {
        this.maxFileSizeMb = maxFileSizeMb;
    }
}