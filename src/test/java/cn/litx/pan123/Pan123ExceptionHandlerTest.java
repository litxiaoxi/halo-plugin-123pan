package cn.litx.pan123;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.springframework.web.server.ServerErrorException;
import org.springframework.web.server.ServerWebInputException;

class Pan123ExceptionHandlerTest {

    private static String describe(int code, String message, String traceId) {
        return Pan123ExceptionHandler.describe(
            new Pan123ApiException(code, message, traceId));
    }

    @Test
    void mapsKnownBusinessCodesToFriendlyMessages() {
        assertEquals("123 云盘请求过于频繁，请稍后重试", describe(429, "rate", null));
        assertEquals("123 云盘下载流量不足，请检查账号流量或会员权益", describe(5113, "flow", null));
        assertEquals("123 云盘文件不存在", describe(5066, "missing", null));
        assertEquals("123 云盘凭据无效或 access_token 已失效，请重新校验存储策略",
            describe(401, "token", null));
        assertEquals("123 云盘凭据无效或 access_token 已失效，请重新校验存储策略",
            describe(40140116, "token", null));
        assertTrue(describe(1, "invalid client", null).startsWith("123 云盘返回错误: invalid client"));
    }

    @Test
    void keepsMessageForOtherCodesAndAppendsTraceId() {
        assertEquals("some failure", describe(5000, "some failure", null));
        assertEquals("123 云盘接口调用失败", describe(5000, "", null));
        assertEquals("some failure (traceId: trace-1)", describe(5000, "some failure", "trace-1"));
        assertEquals("123 云盘文件不存在 (traceId: t-9)", describe(5066, "", "t-9"));
    }

    @Test
    void mapsArgumentAndStateExceptions() {
        var input = Pan123ExceptionHandler.map(
            new IllegalArgumentException("bad input"));
        assertInstanceOf(ServerWebInputException.class, input);
        assertEquals("bad input", ((ServerWebInputException) input).getReason());

        var state = Pan123ExceptionHandler.map(new IllegalStateException("broken"));
        assertInstanceOf(ServerErrorException.class, state);
        assertEquals("broken", ((ServerErrorException) state).getReason());

        var api = Pan123ExceptionHandler.map(new Pan123ApiException(5113, "flow", "t"));
        assertInstanceOf(ServerWebInputException.class, api);
        assertEquals("123 云盘下载流量不足，请检查账号流量或会员权益 (traceId: t)",
            ((ServerWebInputException) api).getReason());
    }

    @Test
    void mapsTokenFailurePreservingApiCodeAndTraceId() {
        var tokenFailure = new Pan123TokenException("获取 access_token 失败",
            new Pan123ApiException(401, "invalid client", "trace-token"));
        var mapped = Pan123ExceptionHandler.map(tokenFailure);
        assertInstanceOf(ServerWebInputException.class, mapped);
        assertEquals("123 云盘凭据无效或 access_token 已失效，请重新校验存储策略 "
                + "(traceId: trace-token)",
            ((ServerWebInputException) mapped).getReason());

        var networkFailure = new Pan123TokenException("无法连接 123 云盘服务",
            new Pan123OutcomeUnknownException("timeout", null));
        var state = Pan123ExceptionHandler.map(networkFailure);
        assertInstanceOf(ServerErrorException.class, state);
        assertEquals("无法连接 123 云盘服务", ((ServerErrorException) state).getReason());
    }

    @Test
    void passesThroughUnknownExceptions() {
        var unknown = new RuntimeException("unknown");
        assertSame(unknown, Pan123ExceptionHandler.map(unknown));
    }
}