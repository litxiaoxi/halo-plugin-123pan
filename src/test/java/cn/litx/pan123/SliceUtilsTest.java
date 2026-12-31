package cn.litx.pan123;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import org.junit.jupiter.api.Test;

class SliceUtilsTest {

    @Test
    void readsFirstMiddleAndPartialLastSlice() throws Exception {
        var file = Files.createTempFile("pan123-slice-test-", ".bin");
        try {
            Files.write(file, "abcdefghij".getBytes(StandardCharsets.UTF_8));

            assertArrayEquals("abcd".getBytes(StandardCharsets.UTF_8),
                SliceUtils.readSlice(file, 4, 0));
            assertArrayEquals("efgh".getBytes(StandardCharsets.UTF_8),
                SliceUtils.readSlice(file, 4, 1));
            assertArrayEquals("ij".getBytes(StandardCharsets.UTF_8),
                SliceUtils.readSlice(file, 4, 2));
            assertArrayEquals("abcdefghij".getBytes(StandardCharsets.UTF_8),
                SliceUtils.readSlice(file, 100, 0));
        } finally {
            Files.deleteIfExists(file);
        }
    }

    @Test
    void rejectsInvalidSliceSize() throws Exception {
        var file = Files.createTempFile("pan123-slice-test-", ".bin");
        try {
            Files.writeString(file, "abc");
            assertThrows(IOException.class, () -> SliceUtils.readSlice(file, 0, 0));
            assertThrows(IOException.class, () -> SliceUtils.readSlice(file, -1, 0));
            assertThrows(IOException.class,
                () -> SliceUtils.readSlice(file, (long) Integer.MAX_VALUE + 1, 0));
        } finally {
            Files.deleteIfExists(file);
        }
    }
}
