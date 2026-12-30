package cn.litx.pan123;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Path;

/**
 * 分片上传文件切片读取工具。
 */
final class SliceUtils {

    private SliceUtils() {
    }

    /**
     * 读取从 0 开始的第 {@code index} 个分片（每个分片大小 {@code sliceSize} 字节）。
     */
    static byte[] readSlice(Path file, long sliceSize, int index) throws IOException {
        if (sliceSize <= 0 || sliceSize > Integer.MAX_VALUE) {
            throw new IOException("非法的分片大小: " + sliceSize);
        }
        try (var raf = new RandomAccessFile(file.toFile(), "r")) {
            long offset = index * sliceSize;
            long remaining = raf.length() - offset;
            int length = (int) Math.min(sliceSize, remaining);
            var buffer = new byte[length];
            raf.seek(offset);
            raf.readFully(buffer);
            return buffer;
        }
    }
}
