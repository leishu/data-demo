package com.demo.lake.server.exception;

import java.util.Map;

/**
 * 自带对外错误码的异常。领域异常实现它，{@link ErrorMapper} 沿 cause 链取第一个命中项。
 *
 * <p>这样做的好处：领域异常继续留在自己的包里（分层不被打破），又能把
 * {@code sqlState} 这类结构化信息放进 {@code details}，而不是拼进中文 message 让调用方去解析。</p>
 */
public interface CodedException {

    /** 该异常对应的对外错误码 */
    ErrorCode code();

    /** 给机器用的结构化字段，键名由错误码文档约定；没有就返回空 Map */
    default Map<String, Object> details() {
        return Map.of();
    }
}
