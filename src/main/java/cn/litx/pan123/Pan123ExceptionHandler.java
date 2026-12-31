package cn.litx.pan123;

import org.springframework.util.StringUtils;
import org.springframework.web.server.ServerErrorException;
import org.springframework.web.server.ServerWebInputException;

/**
 * 将 123 云盘异常映射为对 Halo 友好的错误信息。
 */
public final class Pan123ExceptionHandler {

    private Pan123ExceptionHandler() {
    }

    public static Throwable map(Throwable throwable) {
        if (throwable instanceof Pan123TokenException e) {
            if (e.getOriginalError() instanceof Pan123ApiException apiError) {
                return new ServerWebInputException(describe(apiError));
            }
            return new ServerErrorException(e.getMessage(), e);
        }
        if (throwable instanceof Pan123ApiException e) {
            return new ServerWebInputException(describe(e));
        }
        if (throwable instanceof IllegalArgumentException e) {
            return new ServerWebInputException(e.getMessage());
        }
        if (throwable instanceof IllegalStateException e) {
            return new ServerErrorException(e.getMessage(), e);
        }
        return throwable;
    }

    static String describe(Pan123ApiException e) {
        var message = switch (e.getCode()) {
            case 429 -> "123 云盘请求过于频繁，请稍后重试";
            case 5113 -> "123 云盘下载流量不足，请检查账号流量或会员权益";
            case 5066 -> "123 云盘文件不存在";
            case 401, 40140116 -> "123 云盘凭据无效或 access_token 已失效，请重新校验存储策略";
            case 1 -> "123 云盘返回错误: " + e.getMessage()
                + "（请检查凭据是否正确、是否已开通开放平台权限）";
            default -> StringUtils.hasText(e.getMessage()) ? e.getMessage() : "123 云盘接口调用失败";
        };
        if (StringUtils.hasText(e.getTraceId())) {
            message = message + " (traceId: " + e.getTraceId() + ")";
        }
        return message;
    }
}