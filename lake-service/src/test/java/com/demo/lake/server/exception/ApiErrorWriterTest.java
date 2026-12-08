package com.demo.lake.server.exception;

import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 错误体只有这一处序列化：转义、details 类型、字段顺序都在这里守。 */
class ApiErrorWriterTest {

    @Test
    void 文案里的引号与换行按JSON转义() {
        ApiError error = new ApiError(
                "CLIENT_BAD_JSON", 400, "a\"b\\c\n下一行", null, Map.of(), "trace-1");

        String json = ApiErrorWriter.json(error);

        assertTrue(json.contains("\"message\":\"a\\\"b\\\\c\\n下一行\""), json);
        assertTrue(json.contains("\"hint\":null"), json);
        assertTrue(json.startsWith("{\"code\":\"CLIENT_BAD_JSON\",\"status\":400,"), json);
        assertFalse(json.contains("\"error\":"), "冗余的 HTTP reason phrase 已经删除：" + json);
    }

    @Test
    void details里数字与布尔保持原生类型键按字典序() {
        ApiError error = new ApiError(
                "QUERY_SQL_FAILED", 400, "SQL 执行失败", "修正 SQL",
                Map.of("sqlState", "42S02", "errorCode", 1003, "truncated", true), "trace-2");

        String json = ApiErrorWriter.json(error);

        assertTrue(json.contains("\"details\":{\"errorCode\":1003,\"sqlState\":\"42S02\",\"truncated\":true}"), json);
    }

    @Test
    void details为空时写空对象() {
        ApiError error = new ApiError(
                "SYS_UNEXPECTED", 500, "服务内部错误", "带 traceId", null, "trace-3");

        assertEquals("{}", ApiErrorWriter.json(error).split("\"details\":")[1].split(",\"traceId\"")[0]);
    }
}
