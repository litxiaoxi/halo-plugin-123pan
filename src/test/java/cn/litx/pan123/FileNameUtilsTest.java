package cn.litx.pan123;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import cn.litx.pan123.Pan123Properties.DuplicateFilenameHandling;
import cn.litx.pan123.Pan123Properties.RandomFilenameMode;
import org.junit.jupiter.api.Test;

class FileNameUtilsTest {

    @Test
    void stripPathRemovesBrowserDirectories() {
        assertEquals("a.png", FileNameUtils.stripPath("C:\\Users\\x\\a.png"));
        assertEquals("a.png", FileNameUtils.stripPath("folder/sub/a.png"));
        assertEquals("a.png", FileNameUtils.stripPath("a.png"));
        assertEquals("", FileNameUtils.stripPath(null));
    }

    @Test
    void extractExtensionAndBaseName() {
        assertEquals("PNG", FileNameUtils.extractExtension("photo.PNG"));
        assertEquals("photo", FileNameUtils.baseName("photo.PNG"));
        assertEquals("", FileNameUtils.extractExtension("noext"));
        assertEquals("noext", FileNameUtils.baseName("noext"));
        assertEquals("", FileNameUtils.extractExtension(".hidden"));
    }

    @Test
    void sanitizeReplacesIllegalCharacters() {
        assertEquals("a_b_c_d_e_f_g", FileNameUtils.sanitizeSegment("a/b:c*d?e\"f<g"));
        assertEquals("name", FileNameUtils.sanitizeSegment("  name  "));
        assertEquals("", FileNameUtils.sanitizeSegment("   "));
        assertEquals("a_b", FileNameUtils.sanitizeSegment("a<b"));
    }

    @Test
    void noneModeKeepsOriginalBaseAndExtension() {
        var result = FileNameUtils.generateFileName("photo.PNG",
            RandomFilenameMode.none, 8, "${origin-filename}");
        assertEquals("photo.PNG", result);
    }

    @Test
    void uuidModeKeepsExtension() {
        var result = FileNameUtils.generateFileName("photo.PNG",
            RandomFilenameMode.uuid, 8, "${origin-filename}");
        assertTrue(result.matches("[0-9a-f-]{36}\\.PNG"), result);
    }

    @Test
    void customTemplateSupportsOriginFilename() {
        var result = FileNameUtils.generateFileName("my photo.jpg",
            RandomFilenameMode.custom, 8, "halo_${origin-filename}_${random-num:3}");
        assertTrue(result.matches("halo_my photo_[0-9]{3}\\.jpg"), result);
    }

    @Test
    void datetimeTemplateDoesNotContainColon() {
        var result = FileNameUtils.generateFileName("photo.jpg",
            RandomFilenameMode.datetimeWithString, 6, null);
        assertFalse(result.contains(":"), result);
        assertTrue(result.matches("\\d{4}-\\d{2}-\\d{2}-\\d{2}-\\d{2}-\\d{2}-[a-z]{6}\\.jpg"), result);
    }

    @Test
    void duplicateSuffixIsAppendedBeforeExtension() {
        var alphanumeric = FileNameUtils.appendDuplicateSuffix("photo.png",
            DuplicateFilenameHandling.randomAlphanumeric);
        assertTrue(alphanumeric.matches("photo-[a-z0-9]{4}\\.png"), alphanumeric);

        var alphabetic = FileNameUtils.appendDuplicateSuffix("photo.png",
            DuplicateFilenameHandling.randomAlphabetic);
        assertTrue(alphabetic.matches("photo-[a-z]{4}\\.png"), alphabetic);

        assertEquals("photo.png",
            FileNameUtils.appendDuplicateSuffix("photo.png", DuplicateFilenameHandling.overwrite));
        assertEquals("photo.png",
            FileNameUtils.appendDuplicateSuffix("photo.png", DuplicateFilenameHandling.exception));
    }

    @Test
    void logicalPathRendersLocationSegmentsAndSanitizesThem() {
        var segments = FileNameUtils.renderLocationSegments("halo/${year}/bad:dir", "photo");
        assertEquals(3, segments.size());
        assertEquals("halo", segments.get(0));
        assertTrue(segments.get(1).matches("\\d{4}"), segments.toString());
        assertEquals("bad_dir", segments.get(2));

        var segmentsWithYear = FileNameUtils.renderLocationSegments("halo/${year}/${month}", "photo");
        assertEquals("halo", segmentsWithYear.get(0));
        assertTrue(segmentsWithYear.get(1).matches("\\d{4}"));
        assertTrue(segmentsWithYear.get(2).matches("\\d{2}"));

        var path = FileNameUtils.buildLogicalPath("halo/${year}", "photo", "abc.png");
        assertTrue(path.matches("halo/\\d{4}/abc\\.png"), path);
        assertEquals("abc.png", FileNameUtils.buildLogicalPath("", "photo", "abc.png"));
    }

    @Test
    void apiFilenameHasLeadingSlashOnlyWhenContainDir() {
        assertEquals("/halo/abc.png", FileNameUtils.toApiFilename("halo/abc.png", true));
        assertEquals("halo/abc.png", FileNameUtils.toApiFilename("halo/abc.png", false));
        assertEquals("/abc.png", FileNameUtils.toApiFilename("abc.png", true));
    }

    @Test
    void longFileNameIsTruncatedKeepingExtension() {
        var longName = "a".repeat(300) + ".png";
        var result = FileNameUtils.generateFileName(longName, RandomFilenameMode.none, 8, null);
        assertTrue(result.length() <= 255, String.valueOf(result.length()));
        assertTrue(result.endsWith(".png"));
    }

    @Test
    void allRenameModesProduceExpectedShapes() {
        var timestamp = FileNameUtils.generateFileName("photo.jpg",
            RandomFilenameMode.timestampMs, 8, null);
        assertTrue(timestamp.matches("\\d{13}\\.jpg"), timestamp);

        var date = FileNameUtils.generateFileName("photo.jpg",
            RandomFilenameMode.dateWithString, 6, null);
        assertTrue(date.matches("\\d{4}-\\d{2}-\\d{2}-[a-z]{6}\\.jpg"), date);

        var withString = FileNameUtils.generateFileName("photo.jpg",
            RandomFilenameMode.withString, 6, null);
        assertTrue(withString.matches("photo-[a-z]{6}\\.jpg"), withString);

        var random = FileNameUtils.generateFileName("photo.jpg",
            RandomFilenameMode.string, 4, null);
        assertTrue(random.matches("[a-z]{4}\\.jpg"), random);
    }

    @Test
    void randomStringLengthIsClampedInGeneration() {
        var shortName = FileNameUtils.generateFileName("a.png",
            RandomFilenameMode.string, 1, null);
        assertTrue(shortName.matches("[a-z]{4}\\.png"), shortName);

        var longName = FileNameUtils.generateFileName("a.png",
            RandomFilenameMode.string, 99, null);
        assertTrue(longName.matches("[a-z]{16}\\.png"), longName);
    }

    @Test
    void customTemplateFallbackAndIllegalCharacters() {
        var blank = FileNameUtils.generateFileName("photo.png",
            RandomFilenameMode.custom, 8, "   ");
        assertEquals("photo.png", blank);

        var illegal = FileNameUtils.generateFileName("photo.png",
            RandomFilenameMode.custom, 8, "a:b*c?d");
        assertEquals("a_b_c_d.png", illegal);

        var emptyBase = FileNameUtils.generateFileName("   .png",
            RandomFilenameMode.none, 8, null);
        assertTrue(emptyBase.matches("[0-9a-f-]{36}\\.png"), emptyBase);

        var nullMode = FileNameUtils.generateFileName("photo.png", null, 8, null);
        assertEquals("photo.png", nullMode);
    }

    @Test
    void sanitizeHandlesControlCharactersWhitespaceAndLength() {
        assertEquals("a_b", FileNameUtils.sanitizeSegment("a\u0001b"));
        assertEquals("__", FileNameUtils.sanitizeSegment("\t\n"));
        assertEquals("a b__c", FileNameUtils.sanitizeSegment("a   b\t\tc"));
        assertEquals("", FileNameUtils.sanitizeSegment(null));
        var longSegment = FileNameUtils.sanitizeSegment("x".repeat(300));
        assertEquals(255, longSegment.length());
    }

    @Test
    void extensionLongerThanLimitIsDropped() {
        var result = FileNameUtils.generateFileName("a." + "b".repeat(300),
            RandomFilenameMode.none, 8, null);
        assertTrue(result.length() <= 255, String.valueOf(result.length()));
        assertEquals("a", result);
    }

    @Test
    void duplicateSuffixHandlesNullModeNoExtensionAndLengthLimit() {
        var defaulted = FileNameUtils.appendDuplicateSuffix("name", null);
        assertTrue(defaulted.matches("name-[a-z0-9]{4}"), defaulted);

        var longBase = "x".repeat(254) + ".txt";
        var truncated = FileNameUtils.appendDuplicateSuffix(longBase,
            DuplicateFilenameHandling.randomAlphanumeric);
        assertTrue(truncated.length() <= 255, String.valueOf(truncated.length()));
        assertTrue(truncated.endsWith(".txt"), truncated);
    }

    @Test
    void locationRenderingHandlesSlashesEmptySegmentsAndPlaceholders() {
        assertTrue(FileNameUtils.renderLocationSegments(null, "photo").isEmpty());
        assertTrue(FileNameUtils.renderLocationSegments("   ", "photo").isEmpty());
        assertEquals(java.util.List.of("a", "b"),
            FileNameUtils.renderLocationSegments("/a//b/", "photo"));
        assertEquals(java.util.List.of("photo", "dir"),
            FileNameUtils.renderLocationSegments("${origin-filename}/dir", "photo"));
        assertEquals("a_b/c d",
            String.join("/", FileNameUtils.renderLocationSegments("a:b/c   d", "photo")));
    }

    @Test
    void apiFilenameHandlesEdgeCases() {
        assertEquals("", FileNameUtils.toApiFilename("", true));
        assertEquals("/abc.png", FileNameUtils.toApiFilename("abc.png", true));
        assertEquals("/halo/abc.png", FileNameUtils.toApiFilename("/halo/abc.png", true));
        assertEquals("halo/abc.png", FileNameUtils.toApiFilename("halo/abc.png", false));
    }

    @Test
    void nullAndBoundaryInputsAreHandled() {
        assertEquals("", FileNameUtils.extractExtension(null));
        assertEquals("", FileNameUtils.baseName(null));
        assertEquals("", FileNameUtils.extractExtension("trailing."));
        assertEquals(".bashrc", FileNameUtils.baseName(".bashrc"));
        var defaultLength = FileNameUtils.generateFileName("a.png",
            RandomFilenameMode.string, null, null);
        assertTrue(defaultLength.matches("[a-z]{8}\\.png"), defaultLength);
    }
}