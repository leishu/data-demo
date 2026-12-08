package com.demo.lake.server.query.model;

import com.demo.lake.server.exception.ApiError;

import java.util.List;
import java.util.Map;

/**
 * 查询 SSE 流的事件载荷。
 *
 * <p>{@link #type()} 既是 SSE 的 event 名，也随 JSON 一起下发：EventSource 只能按事件名监听，
 * 而用 fetch 手工解帧的客户端看字段判断，两种用法都能对上。</p>
 */
public sealed interface QueryEvent {

    String type();

    /** 列定义：连接一建立就先发，前端可以先画出表头 */
    record Meta(List<Column> columns) implements QueryEvent {
        @Override
        public String type() {
            return "meta";
        }
    }

    /** 一批数据行，会来多次；前端收到就追加渲染 */
    record Rows(List<List<String>> rows) implements QueryEvent {
        @Override
        public String type() {
            return "rows";
        }
    }

    /** 收尾：总行数、是否截断、耗时、QueryStats */
    record Done(int rowCount, boolean truncated, long elapsedMs, String stats) implements QueryEvent {
        @Override
        public String type() {
            return "done";
        }
    }

    /**
     * 失败：SSE 的响应头在第一个事件发出时就已经 200 了，错误只能在流里报。
     *
     * <p>字段与 JSON 接口的 {@link ApiError} 对齐（不含已废弃的 {@code error}），前端只按 {@code code} 分支；
     * 第一个事件前失败仍由统一异常处理返回真实 HTTP 状态码，不会走到这里。</p>
     */
    record Error(String code, int status, String message, String hint,
                 Map<String, Object> details, String traceId) implements QueryEvent {

        public static Error of(ApiError error) {
            return new Error(
                    error.code(),
                    error.status(),
                    error.message(),
                    error.hint(),
                    error.details(),
                    error.traceId());
        }

        @Override
        public String type() {
            return "error";
        }
    }
}
