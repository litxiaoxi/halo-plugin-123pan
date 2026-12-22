package cn.litx.pan123;

import com.fasterxml.jackson.databind.JsonNode;

/**
 * 123 云盘统一响应结构。
 */
public record Pan123Response(int code, String message, JsonNode data, String traceId) {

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