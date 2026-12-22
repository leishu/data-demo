package com.demo.lake.server.report.model;

import java.util.List;

/** 商户下拉响应：items + hasMore（查询 limit+1 行判定） */
public record MerchantListView(List<MerchantItem> items, boolean hasMore) {
}
