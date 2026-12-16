package com.demo.lake.server.exception;

import org.springframework.core.MethodParameter;
import org.springframework.http.HttpStatus;
import org.springframework.validation.FieldError;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.support.WebExchangeBindException;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.server.ServerWebInputException;

import java.time.LocalDate;
import java.util.Map;
import java.util.Set;

/**
 * 异常 → (HTTP 状态, 错误码, 文案, 提示, details, 运维提示) 的统一映射。
 *
 * <p>为什么单独抽出来：JSON 接口交给 {@link ApiExceptionHandler}；SSE 接口在第一个事件发出前
 * 仍可走统一异常处理返回真实状态码，但响应头一旦提交就是 200，之后的错误只能自己翻成一条 error 事件。</p>
 *
 * <p>两条硬规则：</p>
 * <ul>
 *   <li>返回值里的 {@code status} 永远来自 {@link ErrorCode#status()}，同一个 code 不会出现两种状态；</li>
 *   <li>5xx 的 {@code message} 固定用错误码文案，异常原文只进 {@code operatorHint}（只写日志）。</li>
 * </ul>
 */
public final class ErrorMapper {

    /** 日期字段名（与 docs/CODING_STANDARDS.md §2.3 的约定一致）：绑定失败按 BATCH_KEY_INVALID 口径报错 */
    private static final Set<String> DATE_FIELDS = Set.of("from", "to", "date", "logicalDate");

    public record Mapped(
            HttpStatus status,
            ErrorCode code,
            String message,
            String hint,
            Map<String, Object> details,
            String operatorHint) {

        public ApiError body(String traceId) {
            return new ApiError(
                    code.name(),
                    status.value(),
                    message,
                    hint,
                    details,
                    traceId);
        }
    }

    private ErrorMapper() {
    }

    public static Mapped map(Throwable error) {
        // 领域异常（自带错误码）优先：Jackson/WebFlux 常把绑定阶段的 ApiException 包进
        // ServerWebInputException，若按 cause 链从外到内匹配会先命中框架的通用 400，
        // 丢掉 BATCH_KEY_INVALID 这种业务码。先单独扫一遍领域异常，再走框架兜底。
        for (Throwable cause = error; cause != null; cause = cause.getCause() == cause ? null : cause.getCause()) {
            if (cause instanceof CodedException coded) {
                return mapped(coded.code(), cause.getMessage(), coded.details(), null);
            }
        }
        for (Throwable cause = error; cause != null; cause = cause.getCause() == cause ? null : cause.getCause()) {
            Mapped mapped = direct(cause);
            if (mapped != null) {
                return mapped;
            }
        }
        return unexpected(error);
    }

    private static Mapped direct(Throwable current) {
        // 领域异常自己带码：sqlState 等结构化信息由 details() 提供，不再拼进中文文案
        if (current instanceof CodedException coded) {
            return mapped(coded.code(), current.getMessage(), coded.details(), null);
        }
        // ServerWebInputException 是 ResponseStatusException 的子类，必须排在它前面
        if (current instanceof ServerWebInputException inputException) {
            Mapped dateFailure = dateBindingFailure(inputException);
            if (dateFailure != null) {
                return dateFailure;
            }
            ErrorCode code = isBodyDecodeFailure(inputException)
                    ? ErrorCode.CLIENT_BAD_JSON
                    : ErrorCode.CLIENT_BAD_REQUEST;
            return mapped(code, null, Map.of(), text(inputException));
        }
        if (current instanceof ResponseStatusException statusException) {
            return fromStatus(statusException);
        }
        return null;
    }

    /**
     * {@code @ModelAttribute} 绑定失败：日期字段（from / to / date / logicalDate）类型不符时
     * 按约定的 {@code ApiDates} 口径返回 BATCH_KEY_INVALID，而不是通用的 CLIENT_BAD_REQUEST。
     *
     * <p>{@code WebExchangeBindException} 是 {@code ServerWebInputException} 的子类且不保留
     * 原始异常（转换器抛的 ApiException 会被 WebDataBinder 吞成 FieldError），所以只能按字段名判定。</p>
     */
    private static Mapped dateBindingFailure(ServerWebInputException inputException) {
        // @RequestParam / @PathVariable 的日期参数：绑定失败时方法参数类型就是 LocalDate
        MethodParameter parameter = inputException.getMethodParameter();
        if (parameter != null && parameter.getParameterType() == LocalDate.class) {
            String name = parameter.getParameterName() == null ? "date" : parameter.getParameterName();
            return mapped(ErrorCode.BATCH_KEY_INVALID, name + " 必须是 YYYY-MM-DD",
                    Map.of("field", name), text(inputException));
        }
        if (!(inputException instanceof WebExchangeBindException bind)) {
            return null;
        }
        for (FieldError fieldError : bind.getFieldErrors()) {
            if (!fieldError.isBindingFailure()) {
                continue;
            }
            String field = fieldError.getField();
            if (DATE_FIELDS.contains(field)) {
                return mapped(ErrorCode.BATCH_KEY_INVALID, field + " 必须是 YYYY-MM-DD",
                        Map.of("field", field), text(inputException));
            }
        }
        return null;
    }

    private static Mapped fromStatus(ResponseStatusException statusException) {
        HttpStatus status = HttpStatus.resolve(statusException.getStatusCode().value());
        if (status == null) {
            return unexpected(statusException);
        }
        ErrorCode code = genericFor(status);
        // 框架给的原因是英文，还可能带内部类名、URL；只进日志，对外一律用码表里的固定中文
        return mapped(code, null, Map.of(), statusException.getReason());
    }

    /**
     * 只有 {@code @RequestBody} 解析失败才算 JSON 错误。
     *
     * <p>缺参数、查询参数类型不符（{@code ?limit=abc}）同样是 {@link ServerWebInputException}，
     * 文案不能写成“请求体不是合法 JSON”。</p>
     */
    private static boolean isBodyDecodeFailure(ServerWebInputException inputException) {
        MethodParameter parameter = inputException.getMethodParameter();
        return parameter != null && parameter.hasParameterAnnotation(RequestBody.class);
    }

    /** 按状态分组的兜底码；新增业务错误时应直接给具体 code，而不是往这里加分支 */
    private static ErrorCode genericFor(HttpStatus status) {
        return switch (status.value()) {
            case 400 -> ErrorCode.CLIENT_BAD_REQUEST;
            case 401 -> ErrorCode.AUTH_MISSING_CREDENTIALS;
            case 403 -> ErrorCode.AUTH_INSUFFICIENT_ROLE;
            case 404 -> ErrorCode.CLIENT_NOT_FOUND;
            case 405 -> ErrorCode.CLIENT_METHOD_NOT_ALLOWED;
            case 409 -> ErrorCode.REQUEST_CONFLICT;
            case 415 -> ErrorCode.CLIENT_UNSUPPORTED_MEDIA_TYPE;
            case 429 -> ErrorCode.REQUEST_RATE_LIMITED;
            case 503 -> ErrorCode.SYS_UNAVAILABLE;
            default -> status.is5xxServerError() ? ErrorCode.SYS_UNEXPECTED : ErrorCode.CLIENT_BAD_REQUEST;
        };
    }

    private static Mapped unexpected(Throwable error) {
        ErrorCode code = ErrorCode.SYS_UNEXPECTED;
        String operatorHint = error.getClass().getSimpleName() + ": " + text(error);
        return new Mapped(
                code.status(),
                code,
                code.message(),
                code.hint(),
                Map.of(),
                operatorHint);
    }

    private static Mapped mapped(
            ErrorCode code,
            String message,
            Map<String, Object> details,
            String extraOperatorHint) {
        boolean isServerError = code.status().is5xxServerError();
        // 5xx 不把异常原文和内部细节交给调用方，只留固定文案 + traceId
        String effectiveMessage = isServerError || message == null || message.isBlank()
                ? code.message()
                : message;
        String operatorHint = join(
                isServerError ? message : null,
                extraOperatorHint,
                code.operatorHint());
        return new Mapped(
                code.status(),
                code,
                effectiveMessage,
                code.hint(),
                details,
                operatorHint);
    }

    private static String text(Throwable error) {
        return error.getMessage() == null ? error.toString() : error.getMessage();
    }

    private static String join(String... parts) {
        StringBuilder joined = new StringBuilder();
        for (String part : parts) {
            if (part == null || part.isBlank()) {
                continue;
            }
            if (joined.length() > 0) {
                joined.append('；');
            }
            joined.append(part);
        }
        return joined.length() == 0 ? null : joined.toString();
    }
}
