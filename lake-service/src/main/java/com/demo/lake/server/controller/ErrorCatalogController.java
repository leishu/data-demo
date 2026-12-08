package com.demo.lake.server.controller;

import com.demo.lake.server.exception.ErrorCode;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Arrays;
import java.util.List;

/**
 * 对外错误码表：调用方从接口取码表，不必手抄文档。
 *
 * <p>只暴露对调用方有用的四个字段；{@code operatorHint} 只留在服务端日志里。</p>
 */
@RestController
@RequestMapping("/api/errors")
@Tag(name = "错误码", description = "对外错误码表（code / status / message / hint），code 是唯一契约")
public class ErrorCatalogController {

    /** 一条错误码说明；与 docs/ERROR_CODES.md 由同一个枚举生成。 */
    public record ErrorCodeView(String code, int status, String message, String hint) {
    }

    @Operation(summary = "错误码表",
            description = "按 code 分支处理错误；每个 code 固定一个 HTTP 状态。5xx 的 message 是脱敏后的固定文案")
    @GetMapping
    public List<ErrorCodeView> list() {
        return Arrays.stream(ErrorCode.values())
                .map(code -> new ErrorCodeView(
                        code.name(),
                        code.status().value(),
                        code.message(),
                        code.hint()))
                .toList();
    }
}
