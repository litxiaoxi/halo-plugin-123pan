package cn.litx.pan123;

import java.net.URI;
import java.util.Locale;
import java.util.Optional;
import org.springframework.util.StringUtils;

/**
 * 123 云盘直链地址转换：短链（用户 ID + 文件 ID）与长链（用户 ID + 空间路径）。
 */
public final class DirectLinkUtils {

    private static final String CDN_HOST_SUFFIX = ".cdn.123clouddisk.com";

    private DirectLinkUtils() {
    }

    /**
     * 将 123 云盘直链接口返回的长链转换为短链；返回地址不是标准 CDN 域名时返回空。
     */
    public static Optional<String> tryShortLink(String apiDirectUrl, long fileId) {
        if (!StringUtils.hasText(apiDirectUrl) || fileId <= 0) {
            return Optional.empty();
        }
        URI uri;
        try {
            uri = URI.create(apiDirectUrl.trim());
        } catch (IllegalArgumentException e) {
            return Optional.empty();
        }
        var scheme = uri.getScheme();
        var host = uri.getHost();
        var rawPath = uri.getRawPath();
        if (!"https".equalsIgnoreCase(scheme) || uri.getUserInfo() != null
            || (uri.getPort() != -1 && uri.getPort() != 443)
            || host == null || rawPath == null) {
            return Optional.empty();
        }
        host = host.toLowerCase(Locale.ROOT);
        if (!host.endsWith(CDN_HOST_SUFFIX)) {
            return Optional.empty();
        }
        var hostUid = host.substring(0, host.length() - CDN_HOST_SUFFIX.length());
        if (!hostUid.matches("\\d+")) {
            return Optional.empty();
        }
        if (!hostUid.equals(firstPathSegment(rawPath))) {
            return Optional.empty();
        }
        return Optional.of("https://" + host + "/" + hostUid + "/" + fileId + "#");
    }

    /**
     * 长链（直链接口返回值）末尾补 #，与 123 云盘直链格式保持一致。
     */
    public static String longLink(String apiDirectUrl) {
        if (apiDirectUrl == null) {
            return null;
        }
        var trimmed = apiDirectUrl.trim();
        if (trimmed.isEmpty()) {
            return trimmed;
        }
        try {
            if (URI.create(trimmed).getRawFragment() != null) {
                return trimmed;
            }
        } catch (IllegalArgumentException ignored) {
            // 非标准 URI 时仍按原始字符串补 #
        }
        return trimmed + "#";
    }

    private static String firstPathSegment(String rawPath) {
        var path = rawPath.startsWith("/") ? rawPath.substring(1) : rawPath;
        var slash = path.indexOf('/');
        return slash < 0 ? path : path.substring(0, slash);
    }
}