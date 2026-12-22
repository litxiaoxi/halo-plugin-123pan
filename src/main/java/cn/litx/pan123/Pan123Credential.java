package cn.litx.pan123;

/**
 * 123 云盘开放平台凭据。
 */
public record Pan123Credential(String clientId, String clientSecret) {

    @Override
    public String toString() {
        // 避免凭据被意外打印到日志。
        return "Pan123Credential[clientId=***, clientSecret=***]";
    }
}