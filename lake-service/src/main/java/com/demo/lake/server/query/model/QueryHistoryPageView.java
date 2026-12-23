package com.demo.lake.server.query.model;

import java.util.List;

/**
 * 查询历史分页视图（当前 actor 隔离）。
 *
 * @param source   db / buffer：审计库读失败时降级到本实例内存缓冲
 * @param degraded 是否降级读取（仅含本实例最近 200 条）
 */
public record QueryHistoryPageView(
        List<QueryHistoryItemView> items,
        String nextCursor,
        String source,
        boolean degraded) {
}
