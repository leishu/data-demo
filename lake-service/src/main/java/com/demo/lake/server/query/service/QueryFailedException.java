package com.demo.lake.server.query.service;

import com.demo.lake.server.exception.CodedException;
import com.demo.lake.server.exception.ErrorCode;
import lombok.Getter;

import java.util.LinkedHashMap;
import java.util.Map;

/** Trino 拒绝了这条 SQL（语法错、表不存在等）—— 属于调用方问题，映射 400 */
@Getter
public class QueryFailedException extends RuntimeException implements CodedException {

    private final String sqlState;
    private final Integer errorCode;

    public QueryFailedException(
            String message,
            String sqlState,
            Integer errorCode,
            Throwable cause) {
        super(message, cause);
        this.sqlState = sqlState;
        this.errorCode = errorCode;
    }

    @Override
    public ErrorCode code() {
        return ErrorCode.QUERY_SQL_FAILED;
    }

    /** sqlState / errorCode 放结构化字段，调用方不必再从中文文案里抠 */
    @Override
    public Map<String, Object> details() {
        Map<String, Object> details = new LinkedHashMap<>();
        if (sqlState != null) {
            details.put("sqlState", sqlState);
        }
        if (errorCode != null) {
            details.put("errorCode", errorCode);
        }
        return details;
    }
}
