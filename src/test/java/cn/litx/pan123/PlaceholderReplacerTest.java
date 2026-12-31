package cn.litx.pan123;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.LocalDateTime;
import org.junit.jupiter.api.Test;

class PlaceholderReplacerTest {

    private static final LocalDateTime TIME = LocalDateTime.of(2026, 12, 20, 9, 8, 7, 123_456_789);

    @Test
    void replacesDateAndTimePlaceholders() {
        var result = PlaceholderReplacer.replace(
            "${year}-${month}-${day} ${hour}:${minute}:${second}.${millisecond} w${weekday}",
            null, TIME);
        assertEquals("2026-12-20 09:08:07.123 w7", result);
    }

    @Test
    void replacesOriginFilenameAndUnknownIsKept() {
        assertEquals("halo-origin-x-${unknown}",
            PlaceholderReplacer.replace("halo-${origin-filename}-x-${unknown}", "origin", TIME));
    }

    @Test
    void replacesUuidPlaceholders() {
        var dashed = PlaceholderReplacer.replace("${uuid-with-dash}", null, TIME);
        assertTrue(dashed.matches("[0-9a-f-]{36}"), dashed);
        var noDash = PlaceholderReplacer.replace("${uuid-no-dash}", null, TIME);
        assertTrue(noDash.matches("[0-9a-f]{32}"), noDash);
    }

    @Test
    void replacesRandomPlaceholdersWithRequestedLength() {
        var alphabetic = PlaceholderReplacer.replace("${random-alphabetic:12}", null, TIME);
        assertTrue(alphabetic.matches("[a-z]{12}"), alphabetic);
        var numeric = PlaceholderReplacer.replace("${random-num:5}", null, TIME);
        assertTrue(numeric.matches("[0-9]{5}"), numeric);
        var alphanumeric = PlaceholderReplacer.replace("${random-alphanumeric}", null, TIME);
        assertTrue(alphanumeric.matches("[a-z0-9]{8}"), alphanumeric);
    }

    @Test
    void blankTemplateReturnsOriginFilename() {
        assertEquals("photo", PlaceholderReplacer.replace(null, "photo", TIME));
        assertEquals("photo", PlaceholderReplacer.replace("", "photo", TIME));
        assertEquals("", PlaceholderReplacer.replace(null, null, TIME));
    }

    @Test
    void replacesTimestampPlaceholders() {
        var zone = java.time.ZoneId.systemDefault();
        var seconds = String.valueOf(TIME.atZone(zone).toEpochSecond());
        var millis = String.valueOf(TIME.atZone(zone).toInstant().toEpochMilli());
        assertEquals(seconds, PlaceholderReplacer.replace("${timestamp-sec}", null, TIME));
        assertEquals(millis, PlaceholderReplacer.replace("${timestamp-ms}", null, TIME));
    }

    @Test
    void invalidRandomLengthsFallBackToDefaultLength() {
        assertTrue(PlaceholderReplacer.replace("${random-alphabetic:abc}", null, TIME)
            .matches("[a-z]{8}"));
        assertTrue(PlaceholderReplacer.replace("${random-num:0}", null, TIME)
            .matches("[0-9]{8}"));
        assertTrue(PlaceholderReplacer.replace("${random-alphanumeric:-3}", null, TIME)
            .matches("[a-z0-9]{8}"));
        assertTrue(PlaceholderReplacer.replace("${random-alphabetic:4}", null, TIME)
            .matches("[a-z]{4}"));
    }

    @Test
    void randomLengthIsCappedAtFilenameLimit() {
        var result = PlaceholderReplacer.replace("${random-num:500000000}", null, TIME);
        assertEquals(255, result.length());
        assertTrue(result.matches("[0-9]{255}"));
    }

    @Test
    void replacesRepeatedAndAdjacentPlaceholders() {
        var result = PlaceholderReplacer.replace(
            "${origin-filename}-${origin-filename}-${year}${month}${day}${unclosed",
            "img", TIME);
        assertEquals("img-img-20261220${unclosed", result);
        assertEquals(PlaceholderReplacer.replace("${year}", null, TIME),
            PlaceholderReplacer.replace("${year}", null, TIME));
    }

    @Test
    void nullOriginFilenameIsReplacedWithEmptyString() {
        assertEquals("ab", PlaceholderReplacer.replace("a${origin-filename}b", null, TIME));
    }
}