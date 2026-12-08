package com.demo.lake.server.query.service;

import com.demo.lake.server.exception.CodedException;
import com.demo.lake.server.exception.ErrorCode;

/** 查询配额耗尽：映射成 429，而不是伪装成 Trino 不可用（503） */
public class QueryQuotaExceededException extends RuntimeException implements CodedException {

    public QueryQuotaExceededException(String message) {
        super(message);
    }

    @Override
    public ErrorCode code() {
        return ErrorCode.QUOTA_EXCEEDED;
    }
}
