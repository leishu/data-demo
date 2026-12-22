package com.demo.lake.server.report.model;

import java.util.List;

/** 品类下拉响应：items + hasMore（查询 limit+1 行判定） */
public record CategoryListView(List<CategoryItem> items, boolean hasMore) {
}
