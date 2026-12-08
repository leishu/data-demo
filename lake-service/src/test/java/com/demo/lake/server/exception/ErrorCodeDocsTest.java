package com.demo.lake.server.exception;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * docs/ERROR_CODES.md 由枚举生成，CI 比对不一致即失败。
 *
 * <p>新增/修改 code 后先在仓库根目录跑
 * {@code ERROR_CODES_GENERATE=true mvn -pl lake-service test -Dtest=ErrorCodeDocsTest}
 * 重新生成文档，再正常跑一次测试确认一致。</p>
 */
class ErrorCodeDocsTest {

    @Test
    void 文档与枚举一致() throws IOException {
        String generated = generate();
        Path doc = ErrorCodeTest.projectRoot().resolve("docs/ERROR_CODES.md");

        if ("true".equalsIgnoreCase(System.getenv("ERROR_CODES_GENERATE"))) {
            Files.writeString(doc, generated);
            return;
        }

        assertTrue(Files.exists(doc), "缺少 docs/ERROR_CODES.md，请用 ERROR_CODES_GENERATE=true 生成");
        assertEquals(generated, Files.readString(doc),
                "错误码文档与枚举不一致，请用 ERROR_CODES_GENERATE=true 重新生成");
    }

    private static String generate() {
        StringBuilder out = new StringBuilder();
        out.append("# 对外错误码\n\n");
        out.append("> 本文件由 `lake-service/src/main/java/com/demo/lake/server/exception/ErrorCode.java` 生成，"
                + "不要手工编辑。\n");
        out.append("> 重新生成（仓库根目录）："
                + "`ERROR_CODES_GENERATE=true mvn -pl lake-service test -Dtest=ErrorCodeDocsTest`。\n");
        out.append("> CI 会比对枚举与本文，不一致即失败。\n\n");
        out.append("## 契约\n\n");
        out.append("- `code` 是契约：发布后只增不改不删；调用方只按它分支，不匹配中文文案。\n");
        out.append("- `status` 保留给网关、缓存、重试与监控；同一个 code 永远对应一个 HTTP 状态。\n");
        out.append("- `message` / `hint` 给人看，随时可改；5xx 的 message 是脱敏后的固定文案。\n");
        out.append("- `details` 给机器用（如 `runId` / `limit` / `sqlState`），空时为 `{}`。\n");
        out.append("- `traceId` 与 `X-Request-Id` 响应头、访问日志一致；排障时直接报这个值。\n");
        out.append("- 429 / 503 的退避看 HTTP 原生 `Retry-After`，错误体里没有 `retryable` 字段。\n");
        out.append("- `error` 字段（HTTP reason phrase）保留兼容，已废弃，不要作为判断依据。\n\n");
        out.append("## HTTP 出口\n\n");
        out.append("JSON 异常、鉴权短路、静态资源 404、SSE 首帧前失败都走同一个 "
                + "`ApiErrorWriter`；SSE 流已提交后只发一条 error 事件，字段与下表一致。\n\n");
        out.append("## 码表\n\n");
        out.append("| code | HTTP | message | hint | 运维提示（不对外） |\n");
        out.append("| --- | --- | --- | --- | --- |\n");
        for (ErrorCode code : ErrorCode.values()) {
            out.append("| `").append(code.name()).append("` | ").append(code.status().value())
                    .append(" | ").append(cell(code.message()))
                    .append(" | ").append(cell(code.hint()))
                    .append(" | ").append(cell(code.operatorHint())).append(" |\n");
        }
        out.append("\n## 前端本地伪码（服务端不会返回）\n\n");
        out.append("| code | 场景 |\n");
        out.append("| --- | --- |\n");
        out.append("| `CLIENT_NETWORK` | fetch 失败：服务不可达 / 断开 / CORS |\n");
        out.append("| `CLIENT_STREAM_ERROR` | SSE error 帧缺少 code（兼容旧服务） |\n");
        out.append("| `CLIENT_UNKNOWN` | 前端拿到没有 code 的错误对象时的展示兜底 |\n\n");
        out.append("## 变更纪律\n\n");
        out.append("新错误只在满足以下任一条件时才加码：调用方会因此做不同动作，或运维要分开统计。\n");
        out.append("否则复用现有 code，把差异放进 `details`。5xx 只保留 `SYS_UNEXPECTED` 与"
                + "少数 `*_UNAVAILABLE`，异常原文与部署命令只进日志。\n");
        return out.toString();
    }

    private static String cell(String value) {
        return value.replace("|", "\\|").replace("\n", " ");
    }
}
