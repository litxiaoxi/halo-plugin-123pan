package cn.litx.pan123;

import java.security.SecureRandom;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 文件名/目录模板占位符替换。
 *
 * <p>支持的占位符：{@code origin-filename}、{@code uuid-with-dash}、{@code uuid-no-dash}、
 * {@code timestamp-sec}、{@code timestamp-ms}、{@code year}、{@code month}、{@code day}、
 * {@code weekday}、{@code hour}、{@code minute}、{@code second}、{@code millisecond}、
 * {@code random-alphabetic[:len]}、{@code random-num[:len]}、
 * {@code random-alphanumeric[:len]}。
 */
public final class PlaceholderReplacer {

    private static final Pattern PLACEHOLDER = Pattern.compile("\\$\\{([^}]+)}");
    private static final String ALPHABETIC = "abcdefghijklmnopqrstuvwxyz";
    private static final String DIGITS = "0123456789";
    private static final String ALPHANUMERIC = ALPHABETIC + DIGITS;
    private static final SecureRandom RANDOM = new SecureRandom();
    private static final int MAX_RANDOM_LENGTH = 255;

    private PlaceholderReplacer() {
    }

    public static String replace(String template, String originFilename) {
        return replace(template, originFilename, LocalDateTime.now());
    }

    public static String replace(String template, String originFilename, LocalDateTime now) {
        if (template == null || template.isEmpty()) {
            return originFilename == null ? "" : originFilename;
        }
        var matcher = PLACEHOLDER.matcher(template);
        var result = new StringBuilder();
        while (matcher.find()) {
            var token = matcher.group(1);
            var replacement = resolve(token, originFilename, now);
            if (replacement == null) {
                replacement = matcher.group(0);
            }
            matcher.appendReplacement(result, Matcher.quoteReplacement(replacement));
        }
        matcher.appendTail(result);
        return result.toString();
    }

    private static String resolve(String token, String originFilename, LocalDateTime now) {
        var parts = token.split(":");
        var name = parts[0];
        var param = parts.length > 1 ? parts[1] : null;
        return switch (name) {
            case "origin-filename" -> originFilename == null ? "" : originFilename;
            case "uuid-with-dash" -> UUID.randomUUID().toString();
            case "uuid-no-dash" -> UUID.randomUUID().toString().replace("-", "");
            case "timestamp-sec" -> String.valueOf(
                now.atZone(ZoneId.systemDefault()).toEpochSecond());
            case "timestamp-ms" -> String.valueOf(
                now.atZone(ZoneId.systemDefault()).toInstant().toEpochMilli());
            case "year" -> String.format("%04d", now.getYear());
            case "month" -> String.format("%02d", now.getMonthValue());
            case "day" -> String.format("%02d", now.getDayOfMonth());
            case "weekday" -> String.valueOf(now.getDayOfWeek().getValue());
            case "hour" -> String.format("%02d", now.getHour());
            case "minute" -> String.format("%02d", now.getMinute());
            case "second" -> String.format("%02d", now.getSecond());
            case "millisecond" -> String.format("%03d", now.getNano() / 1_000_000);
            case "random-alphabetic" -> randomString(ALPHABETIC, parseLength(param));
            case "random-num" -> randomString(DIGITS, parseLength(param));
            case "random-alphanumeric" -> randomString(ALPHANUMERIC, parseLength(param));
            default -> null;
        };
    }

    private static int parseLength(String param) {
        if (param == null) {
            return 8;
        }
        try {
            int length = Integer.parseInt(param.trim());
            return length > 0 ? Math.min(length, MAX_RANDOM_LENGTH) : 8;
        } catch (NumberFormatException e) {
            return 8;
        }
    }

    private static String randomString(String charset, int length) {
        var builder = new StringBuilder(length);
        for (int i = 0; i < length; i++) {
            builder.append(charset.charAt(RANDOM.nextInt(charset.length())));
        }
        return builder.toString();
    }
}