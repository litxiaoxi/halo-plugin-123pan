package cn.litx.pan123;

import cn.litx.pan123.Pan123Properties.DuplicateFilenameHandling;
import cn.litx.pan123.Pan123Properties.RandomFilenameMode;
import java.security.SecureRandom;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;
import org.springframework.util.StringUtils;

/**
 * 文件名与逻辑路径处理，适配 123 云盘文件名规则。
 */
public final class FileNameUtils {

    /** 123 云盘禁止的字符：\"\/:*?|>< 以及控制字符。 */
    private static final Pattern ILLEGAL_CHARS = Pattern.compile("[\\\\/:*?\"|<>\\x00-\\x1F]");
    private static final int MAX_FILENAME_LENGTH = 255;
    private static final String DUPLICATE_ALPHABETIC = "abcdefghijklmnopqrstuvwxyz";
    private static final String DUPLICATE_ALPHANUMERIC = DUPLICATE_ALPHABETIC + "0123456789";
    private static final SecureRandom RANDOM = new SecureRandom();

    private FileNameUtils() {
    }

    /**
     * 去掉可能由浏览器携带的目录路径。
     */
    public static String stripPath(String filename) {
        if (filename == null) {
            return "";
        }
        var normalized = filename.replace('\\', '/');
        var index = normalized.lastIndexOf('/');
        return index >= 0 ? normalized.substring(index + 1) : normalized;
    }

    public static String extractExtension(String filename) {
        if (filename == null) {
            return "";
        }
        var index = filename.lastIndexOf('.');
        if (index <= 0 || index == filename.length() - 1) {
            return "";
        }
        return filename.substring(index + 1);
    }

    public static String baseName(String filename) {
        if (filename == null) {
            return "";
        }
        var index = filename.lastIndexOf('.');
        if (index <= 0) {
            return filename;
        }
        return filename.substring(0, index);
    }

    /**
     * 清洗单个文件名/路径分段：替换非法字符、去首尾空白、限制长度。
     */
    public static String sanitizeSegment(String raw) {
        if (raw == null) {
            return "";
        }
        var cleaned = ILLEGAL_CHARS.matcher(raw).replaceAll("_").trim();
        cleaned = cleaned.replaceAll("\\s+", " ");
        if (cleaned.length() > MAX_FILENAME_LENGTH) {
            cleaned = cleaned.substring(0, MAX_FILENAME_LENGTH).trim();
        }
        return cleaned;
    }

    /**
     * 按重命名模式生成最终文件名（保留扩展名）。
     */
    public static String generateFileName(String originalFilename, RandomFilenameMode mode,
                                          Integer randomStringLength, String customTemplate) {
        var filename = stripPath(originalFilename);
        var extension = extractExtension(filename);
        var base = baseName(filename);
        var length = randomStringLength == null ? 8 : Math.max(4, Math.min(16, randomStringLength));
        var now = LocalDateTime.now();

        var template = switch (mode == null ? RandomFilenameMode.none : mode) {
            case none -> "${origin-filename}";
            case custom -> {
                if (!StringUtils.hasText(customTemplate)) {
                    yield "${origin-filename}";
                }
                yield customTemplate;
            }
            case uuid -> "${uuid-with-dash}";
            case timestampMs -> "${timestamp-ms}";
            case dateWithString -> "${year}-${month}-${day}-${random-alphabetic:" + length + "}";
            case datetimeWithString ->
                "${year}-${month}-${day}-${hour}-${minute}-${second}-${random-alphabetic:"
                    + length + "}";
            case withString -> "${origin-filename}-${random-alphabetic:" + length + "}";
            case string -> "${random-alphabetic:" + length + "}";
        };

        var rendered = PlaceholderReplacer.replace(template, base, now);
        var safeBase = sanitizeSegment(rendered);
        if (!StringUtils.hasText(safeBase)) {
            safeBase = PlaceholderReplacer.replace("${uuid-with-dash}", base, now);
        }
        var safeExtension = sanitizeSegment(extension).replace(" ", "");
        return truncateWithExtension(safeBase, safeExtension);
    }

    /**
     * 本地追加重复文件名后缀。
     */
    public static String appendDuplicateSuffix(String filename,
                                               DuplicateFilenameHandling handling) {
        if (handling == null) {
            handling = DuplicateFilenameHandling.randomAlphanumeric;
        }
        var extension = extractExtension(filename);
        var base = baseName(filename);
        String suffix = switch (handling) {
            case randomAlphabetic -> randomString(DUPLICATE_ALPHABETIC, 4);
            case randomAlphanumeric -> randomString(DUPLICATE_ALPHANUMERIC, 4);
            case overwrite, exception -> "";
        };
        if (suffix.isEmpty()) {
            return filename;
        }
        return truncateWithExtension(base + "-" + suffix, extension);
    }

    /**
     * 渲染上传目录并生成最终逻辑路径（相对路径，不带前导斜杠）。
     */
    public static String buildLogicalPath(String locationTemplate, String originBaseName,
                                          String finalFileName) {
        var segments = renderLocationSegments(locationTemplate, originBaseName);
        if (segments.isEmpty()) {
            return finalFileName;
        }
        return String.join("/", segments) + "/" + finalFileName;
    }

    public static List<String> renderLocationSegments(String locationTemplate,
                                                      String originBaseName) {
        var segments = new ArrayList<String>();
        if (!StringUtils.hasText(locationTemplate)) {
            return segments;
        }
        var rendered = PlaceholderReplacer.replace(locationTemplate, originBaseName);
        for (var raw : rendered.split("/")) {
            var segment = sanitizeSegment(raw.replace("/", "_"));
            if (StringUtils.hasText(segment)) {
                segments.add(segment);
            }
        }
        return segments;
    }

    /**
     * 传给 123 云盘接口的 filename：containDir=true 时需要以 "/" 开头的路径+文件名。
     */
    public static String toApiFilename(String logicalPath, boolean containDir) {
        if (!containDir || !StringUtils.hasText(logicalPath)) {
            return logicalPath;
        }
        return logicalPath.startsWith("/") ? logicalPath : "/" + logicalPath;
    }

    private static String truncateWithExtension(String base, String extension) {
        var ext = StringUtils.hasText(extension) ? "." + extension : "";
        var maxBaseLength = MAX_FILENAME_LENGTH - ext.length();
        var safeBase = base;
        if (maxBaseLength < 1) {
            // 扩展名本身过长，放弃扩展名约束
            ext = "";
            maxBaseLength = MAX_FILENAME_LENGTH;
        }
        if (safeBase.length() > maxBaseLength) {
            safeBase = safeBase.substring(0, maxBaseLength).trim();
        }
        return safeBase + ext;
    }

    private static String randomString(String charset, int length) {
        var builder = new StringBuilder(length);
        for (int i = 0; i < length; i++) {
            builder.append(charset.charAt(RANDOM.nextInt(charset.length())));
        }
        return builder.toString();
    }
}