package cn.litx.pan123;

/**
 * 请求在发出前即失败的异常（连接被拒绝、DNS 解析失败、连接超时、TLS 握手失败），
 * 可安全判定远端未收到请求。
 */
public class Pan123RequestNotSentException extends IllegalStateException {

    public Pan123RequestNotSentException(String message, Throwable cause) {
        super(message, cause);
    }
}
