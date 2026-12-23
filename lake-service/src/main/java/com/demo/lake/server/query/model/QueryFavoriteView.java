package com.demo.lake.server.query.model;

/** 个人收藏接口响应：只包含当前 actor 自己的收藏 */
public record QueryFavoriteView(
        long id,
        String name,
        String sqlFp,
        String sql,
        long createdMs) {
}
