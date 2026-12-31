package cn.litx.pan123;

/**
 * 请求已发出但结果未知（超时、响应丢失、收到响应头后连接中断等），远端可能已产生副作用。
 * 与 {@link Pan123RequestNotSentException}（请求确定未发出）区分，便于决定是否按文件列表恢复。
 */
public class Pan123OutcomeUnknownException extends IllegalStateException {

    public Pan123OutcomeUnknownException(String message, Throwable cause) {
        super(message, cause);
    }
}
