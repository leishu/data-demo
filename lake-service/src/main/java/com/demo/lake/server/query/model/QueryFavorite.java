package com.demo.lake.server.query.model;

/** 持久化的个人收藏行：actor 为归属人，SQL 原文只对本人可见；id 为自增数字主键 */
public record QueryFavorite(
        long id,
        String actor,
        String name,
        String sqlFp,
        String sql,
        long createdMs) {

    /** 对外视图不暴露 actor，避免把归属信息带出接口 */
    public QueryFavoriteView toView() {
        return new QueryFavoriteView(id, name, sqlFp, sql, createdMs);
    }
}
