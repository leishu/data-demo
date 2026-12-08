package com.demo.lake.server.exception;

import com.demo.lake.server.query.service.InvalidQueryException;
import com.demo.lake.server.query.service.QueryQuotaExceededException;
import com.demo.lake.server.query.service.TrinoUnavailableException;
import org.junit.jupiter.api.Test;
import org.springframework.core.MethodParameter;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.server.ServerWebInputException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 异常 → 错误码的映射：5xx 脱敏、领域异常带 details、通用状态码兜底 */
class ErrorMapperTest {

    @Test
    void 领域异常直接给出错误码与原文() {
        ErrorMapper.Mapped mapped = ErrorMapper.map(new InvalidQueryException("SQL 为空"));

        assertEquals(ErrorCode.QUERY_SQL_INVALID, mapped.code());
        assertEquals(HttpStatus.BAD_REQUEST, mapped.status());
        assertEquals("SQL 为空", mapped.message());
    }

    @Test
    void 配额超限映射429而不是503() {
        ErrorMapper.Mapped mapped = ErrorMapper.map(new QueryQuotaExceededException("并发查询已达上限"));

        assertEquals(ErrorCode.QUOTA_EXCEEDED, mapped.code());
        assertEquals(HttpStatus.TOO_MANY_REQUESTS, mapped.status());
        assertEquals("并发查询已达上限", mapped.message());
    }

    @Test
    void 依赖不可用时对外脱敏运维提示只进日志() {
        TrinoUnavailableException e = new TrinoUnavailableException(
                "连不上 Trino，确认 coordinator 已启动（bin/infra.sh up trino）");

        ErrorMapper.Mapped mapped = ErrorMapper.map(e);

        assertEquals(ErrorCode.QUERY_ENGINE_UNAVAILABLE, mapped.code());
        assertEquals(HttpStatus.SERVICE_UNAVAILABLE, mapped.status());
        assertEquals(ErrorCode.QUERY_ENGINE_UNAVAILABLE.message(), mapped.message());
        assertFalse(mapped.message().contains("bin/"), "对外文案不能出现内部命令");
        assertTrue(mapped.operatorHint().contains("bin/infra.sh up trino"),
                "内部命令要留在运维提示里：" + mapped.operatorHint());
    }

    @Test
    void 原因链上的领域异常也能识别() {
        ErrorMapper.Mapped mapped = ErrorMapper.map(
                new RuntimeException("查询失败", new InvalidQueryException("只允许 select")));

        assertEquals(ErrorCode.QUERY_SQL_INVALID, mapped.code());
        assertEquals("只允许 select", mapped.message());
    }

    @Test
    void 未归类的状态异常按状态给通用码() {
        ErrorMapper.Mapped mapped = ErrorMapper.map(
                new ResponseStatusException(HttpStatus.CONFLICT, "同一作业已在运行"));

        assertEquals(ErrorCode.REQUEST_CONFLICT, mapped.code());
        assertEquals(HttpStatus.CONFLICT, mapped.status());
        assertEquals(ErrorCode.REQUEST_CONFLICT.message(), mapped.message());
        assertTrue(mapped.operatorHint().contains("同一作业已在运行"),
                "框架给的原因要留在日志里：" + mapped.operatorHint());
    }

    @Test
    void 框架的英文原因不对外() {
        ErrorMapper.Mapped mapped = ErrorMapper.map(new ResponseStatusException(
                HttpStatus.UNSUPPORTED_MEDIA_TYPE,
                "Content type 'text/plain' not supported for bodyType=QueryRequest"));

        assertEquals(ErrorCode.CLIENT_UNSUPPORTED_MEDIA_TYPE, mapped.code());
        assertFalse(mapped.message().contains("QueryRequest"), "不能泄露内部类型名");
        assertTrue(mapped.operatorHint().contains("QueryRequest"), mapped.operatorHint());
    }

    @Test
    void 查询参数类型错误不算JSON错误() {
        ErrorMapper.Mapped mapped = ErrorMapper.map(
                new ServerWebInputException("Type mismatch for parameter 'limit'"));

        assertEquals(ErrorCode.CLIENT_BAD_REQUEST, mapped.code());
        assertEquals(ErrorCode.CLIENT_BAD_REQUEST.message(), mapped.message());
    }

    @Test
    void 请求体解析失败仍是JSON错误() throws NoSuchMethodException {
        MethodParameter parameter = new MethodParameter(
                ErrorMapperTest.class.getDeclaredMethod("bodySample", SampleRequest.class), 0);
        ErrorMapper.Mapped mapped = ErrorMapper.map(
                new ServerWebInputException("Failed to read HTTP message", parameter));

        assertEquals(ErrorCode.CLIENT_BAD_JSON, mapped.code());
        assertEquals(ErrorCode.CLIENT_BAD_JSON.message(), mapped.message());
    }

    private record SampleRequest(String sql) {
    }

    @SuppressWarnings("unused")
    private static void bodySample(@RequestBody SampleRequest request) {
    }

    @Test
    void 完全未知的异常落到SYS_UNEXPECTED() {
        ErrorMapper.Mapped mapped = ErrorMapper.map(new IllegalStateException("boom"));

        assertEquals(ErrorCode.SYS_UNEXPECTED, mapped.code());
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, mapped.status());
        assertFalse(mapped.message().contains("boom"));
    }
}
