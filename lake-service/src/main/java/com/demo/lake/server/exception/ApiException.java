package com.demo.lake.server.exception;

import java.util.Map;

/**
 * HTTP 入口可以直接抛的异常：自带对外错误码与结构化 details。
 *
 * <p>领域异常仍留在自己的包里实现 {@link CodedException}（例如 {@code QueryFailedException}
 * 要保留 sqlState），这里给不适合再建一个领域类的场景使用——控制器、鉴权过滤器与编排服务。
 * 两者走同一条 {@link ErrorMapper} → {@link ApiErrorWriter} 链路。</p>
 */
public class ApiException extends RuntimeException implements CodedException {

    private final ErrorCode errorCode;
    private final Map<String, Object> details;

    public ApiException(ErrorCode errorCode, String message) {
        this(errorCode, message, Map.of());
    }

    public ApiException(
            ErrorCode errorCode,
            String message,
            Map<String, Object> details) {
        super(message);
        this.errorCode = errorCode;
        this.details = details == null ? Map.of() : Map.copyOf(details);
    }

    public ApiException(
            ErrorCode errorCode,
            String message,
            Map<String, Object> details,
            Throwable cause) {
        super(message, cause);
        this.errorCode = errorCode;
        this.details = details == null ? Map.of() : Map.copyOf(details);
    }

    @Override
    public ErrorCode code() {
        return errorCode;
    }

    @Override
    public Map<String, Object> details() {
        return details;
    }
}
