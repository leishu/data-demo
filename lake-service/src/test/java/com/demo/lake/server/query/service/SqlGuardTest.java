package com.demo.lake.server.query.service;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SqlGuardTest {

    @Test
    void 只读语句放行并去掉结尾分号() {
        assertEquals("select 1", SqlGuard.requireReadOnly("  select 1 ;  ", false));
        assertEquals("with t as (select 1) select * from t",
                SqlGuard.requireReadOnly("with t as (select 1) select * from t", false));
        assertEquals("show tables", SqlGuard.requireReadOnly("show tables", false));
    }

    @Test
    void 注释不影响首关键字判断() {
        String sql = "-- 每日营收\n/* 测试 */\nselect count(*) from gold";
        assertEquals("select count(*) from gold", SqlGuard.requireReadOnly(sql, false));
    }

    @Test
    void 字符串字面量里的注释标记不能被剥掉() {
        assertEquals("select 'a--b' as x, 'c/* d */e' as y",
                SqlGuard.stripComments("select 'a--b' as x, 'c/* d */e' as y"));
        assertEquals("select \"odd--name\" from t",
                SqlGuard.requireReadOnly("select \"odd--name\" from t", false));
        assertEquals("select 'it''s -- fine'",
                SqlGuard.requireReadOnly("select 'it''s -- fine'", false));
        // 真正的注释仍然要被剥掉
        assertEquals("select 1", SqlGuard.requireReadOnly("/* a */ select 1 -- b", false).strip());
    }

    @Test
    void 引号内的分号不能被当成多语句() {
        assertEquals("select 'a;b'", SqlGuard.requireReadOnly("select 'a;b'", false));
        assertEquals("select url from t where url = 'x?p=1;q=2'",
                SqlGuard.requireReadOnly("select url from t where url = 'x?p=1;q=2'", false));
        assertEquals("select '{\"k\":\"v;w\"}'", SqlGuard.requireReadOnly("select '{\"k\":\"v;w\"}'", false));
        assertEquals("select \"odd;name\" from t", SqlGuard.requireReadOnly("select \"odd;name\" from t", false));
        assertEquals("select 'it''s; fine'", SqlGuard.requireReadOnly("select 'it''s; fine'", false));
        assertEquals("delete from t where note = 'a;b'",
                SqlGuard.requireReadOnly("delete from t where note = 'a;b'", true));

        // 引号外的结尾分号照旧去掉，真正分隔语句的分号照旧拒绝
        assertEquals("select 'a;b'", SqlGuard.requireReadOnly("select 'a;b';", false));
        assertThrows(InvalidQueryException.class,
                () -> SqlGuard.requireReadOnly("select 'a;b'; select 2", false));
        // 注释里的分号先被剥掉
        assertEquals("select 1", SqlGuard.requireReadOnly("-- a;b\nselect 1", false));
        assertEquals("select 1", SqlGuard.requireReadOnly("select 1 /* a;b */", false));
    }

    @Test
    void 写入语句默认拒绝() {
        InvalidQueryException e = assertThrows(InvalidQueryException.class,
                () -> SqlGuard.requireReadOnly("insert into t values (1)", false));
        assertTrue(e.getMessage().contains("只读"));
    }

    @Test
    void 允许写入时放行并且注释掉的写入不误判() {
        assertEquals("delete from t", SqlGuard.requireReadOnly("delete from t", true));
        // 注释里的 delete 先被剥掉，剩下的 select 仍是只读语句
        assertEquals("select 1", SqlGuard.requireReadOnly("-- delete from t\nselect 1", false));
    }

    @Test
    void 多语句拒绝() {
        assertThrows(InvalidQueryException.class,
                () -> SqlGuard.requireReadOnly("select 1; select 2", false));
    }

    @Test
    void 空语句拒绝() {
        assertThrows(InvalidQueryException.class, () -> SqlGuard.requireReadOnly("   ", false));
        assertThrows(InvalidQueryException.class, () -> SqlGuard.requireReadOnly("-- 只有注释", false));
    }

    @Test
    void 只读模式下EXPLAIN_ANALYZE的内层语句也要校验() {
        // ANALYZE 会真实执行内层语句，写入必须被拦下
        assertThrows(InvalidQueryException.class,
                () -> SqlGuard.requireReadOnly("explain analyze insert into t values (1)", false));
        assertThrows(InvalidQueryException.class,
                () -> SqlGuard.requireReadOnly("EXPLAIN (ANALYZE, FORMAT JSON) delete from t", false));
        assertThrows(InvalidQueryException.class,
                () -> SqlGuard.requireReadOnly("explain analyze verbose merge into t using s on t.id = s.id", false));

        // 内层仍是只读语句则放行；普通 EXPLAIN（只出计划、不执行）也不受影响
        assertEquals("explain analyze select 1",
                SqlGuard.requireReadOnly("explain analyze select 1", false));
        assertEquals("explain insert into t values (1)",
                SqlGuard.requireReadOnly("explain insert into t values (1)", false));

        // 显式允许写入时不必再拆内层
        assertEquals("explain analyze insert into t values (1)",
                SqlGuard.requireReadOnly("explain analyze insert into t values (1)", true));
    }

    @Test
    void 首关键字提取() {
        assertEquals("select", SqlGuard.firstKeyword("SELECT * from t"));
        assertEquals("describe", SqlGuard.firstKeyword("\n\t describe iceberg.lake.t"));
    }
}
