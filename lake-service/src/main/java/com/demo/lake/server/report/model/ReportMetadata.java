package com.demo.lake.server.report.model;

import java.time.LocalDate;

/** 报表元数据：最新业务日与最新分区更新时间（UTC ISO-8601，表空时都为 null） */
public record ReportMetadata(LocalDate latestDt, String dataUpdatedAt) {
}
