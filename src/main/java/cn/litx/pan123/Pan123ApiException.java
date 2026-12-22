package cn.litx.pan123;

/**
 * 123 云盘 API 业务异常。
 */
public class Pan123ApiException extends RuntimeException {

    private final int code;
    private final String traceId;

    public Pan123ApiException(int code, String message, String traceId) {
        super(message);
        this.code = code;
        this.traceId = traceId;
    }

    public int getCode() {
        return code;
    }

    public String getTraceId() {
        return traceId;
    }
}