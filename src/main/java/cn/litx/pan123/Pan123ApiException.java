package cn.litx.pan123;

/**
 * 123 云盘 API 业务异常。
 */
public class Pan123ApiException extends RuntimeException {

    private final int code;
    private final String traceId;
    private final boolean outcomeUnknown;

    public Pan123ApiException(int code, String message, String traceId) {
        this(code, message, traceId, false);
    }

    public Pan123ApiException(int code, String message, String traceId, boolean outcomeUnknown) {
        super(message);
        this.code = code;
        this.traceId = traceId;
        this.outcomeUnknown = outcomeUnknown;
    }

    public int getCode() {
        return code;
    }

    public String getTraceId() {
        return traceId;
    }

    /**
     * 请求结果是否未知（如网关 5xx 空响应/非 JSON 响应），远端可能已执行该请求。
     */
    public boolean isOutcomeUnknown() {
        return outcomeUnknown;
    }
}
