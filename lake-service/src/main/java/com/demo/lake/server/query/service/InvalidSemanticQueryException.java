package com.demo.lake.server.query.service;

import com.demo.lake.server.exception.CodedException;
import com.demo.lake.server.exception.ErrorCode;

/** 语义层请求非法（指标/维度/过滤不在白名单里），映射成 400 */
public class InvalidSemanticQueryException extends RuntimeException implements CodedException {

    public InvalidSemanticQueryException(String message) {
        super(message);
    }

    @Override
    public ErrorCode code() {
        return ErrorCode.SEMANTIC_QUERY_INVALID;
    }
}
