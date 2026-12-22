package com.demo.lake.server.query.service;

import com.demo.lake.server.exception.CodedException;
import com.demo.lake.server.exception.ErrorCode;

/** 报表查询区间非法（from > to、跨度 > 366 天、只传一端、与 rangeDays 冲突等），映射成 400 */
public class InvalidReportRangeException extends RuntimeException implements CodedException {

    public InvalidReportRangeException(String message) {
        super(message);
    }

    @Override
    public ErrorCode code() {
        return ErrorCode.REPORT_RANGE_INVALID;
    }
}
