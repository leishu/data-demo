package com.demo.lake.server.query.model;

/**
 * 查询历史条目：当前 actor 的一条 query.execute 审计聚合。
 *
 * <p>sql 仅在原文保险箱开启、且原文归属人就是当前 actor 时才有值；默认只给指纹与长度，
 * 绝不返回他人 SQL 原文。favoriteId 为当前 actor 自己的收藏 ID（自增数字），未收藏为 null。</p>
 */
public record QueryHistoryItemView(
        String eventId,
        long atMs,
        String sqlFp,
        int sqlLen,
        String outcome,
        int rows,
        String sql,
        Long favoriteId) {
}
