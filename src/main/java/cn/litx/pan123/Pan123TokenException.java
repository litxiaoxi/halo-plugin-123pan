package cn.litx.pan123;

/**
 * 获取或刷新 access_token 失败。token 请求失败说明业务请求未发出，不属于“结果未知”，
 * 也不能触发上传恢复或回退；但需要保留原始异常（如带业务码与 traceId 的
 * {@link Pan123ApiException}）用于友好错误映射。
 */
public class Pan123TokenException extends IllegalStateException {

    public Pan123TokenException(String message, Throwable cause) {
        super(message, cause);
    }

    /**
     * 原始 token 请求失败异常（可能是 {@link Pan123ApiException} 或网络异常）。
     */
    public Throwable getOriginalError() {
        return getCause();
    }
}
