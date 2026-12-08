package com.demo.lake.server.exception;

import com.demo.lake.server.filter.RequestIdFilter;
import lombok.extern.slf4j.Slf4j;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

/** 把异常翻译成统一错误体（错误码与状态码语义见 {@link ErrorMapper}，序列化见 {@link ApiErrorWriter}） */
@RestControllerAdvice
@Slf4j
public class ApiExceptionHandler {

    @ExceptionHandler(Exception.class)
    public Mono<Void> onError(
            Exception e,
            ServerWebExchange exchange) {
        ErrorMapper.Mapped mapped = ErrorMapper.map(e);
        String traceId = RequestIdFilter.requestId(exchange);
        if (mapped.status().is5xxServerError()) {
            // 5xx：对外只有固定文案 + traceId，异常细节（含 operatorHint）只落日志
            log.error(
                    "未处理异常 code={} traceId={} 运维提示={}",
                    mapped.code(),
                    traceId,
                    mapped.operatorHint(),
                    e);
        } else {
            // 4xx 不打堆栈：SQL 写错、记录不存在都会走到这里，刷屏没有价值；
            // 但原因（框架英文原文 / 被拒绝的路径）要默认可见，否则排障只能靠猜
            log.info(
                    "请求失败({}) code={} traceId={} 运维提示={}",
                    mapped.status().value(),
                    mapped.code(),
                    traceId,
                    mapped.operatorHint());
        }
        return ApiErrorWriter.write(exchange, mapped, traceId);
    }
}
