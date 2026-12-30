package cn.litx.pan123;

import com.fasterxml.jackson.databind.JsonNode;

/**
 * 123 云盘统一响应结构。
 *
 * <p>{@code outcomeUnknown} 表示请求结果未知（如网关 5xx、408、响应体损坏）：
 * 远端可能已执行该请求，不能当作明确拒绝处理。
 */
public record Pan123Response(int code, String message, JsonNode data, String traceId,
                             boolean outcomeUnknown) {

    public Pan123Response(int code, String message, JsonNode data, String traceId) {
        this(code, message, data, traceId, false);
    }

    public boolean success() {
        return code == 0;
    }

    public boolean tokenInvalid() {
        return code == 401 || code == 40140116;
    }

    public boolean rateLimited() {
        return code == 429;
    }
}
