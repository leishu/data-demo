package com.demo.lake.server.query.service;

import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.exception.ApiException;
import com.demo.lake.server.exception.ErrorCode;
import com.demo.lake.server.observability.model.AuditCursor;
import com.demo.lake.server.observability.model.AuditEvent;
import com.demo.lake.server.observability.model.AuditEventRow;
import com.demo.lake.server.observability.model.AuditQueryRequest;
import com.demo.lake.server.observability.service.AuditService;
import com.demo.lake.server.observability.store.AuditBuffer;
import com.demo.lake.server.observability.store.AuditEventStore;
import com.demo.lake.server.observability.store.AuditTextStore;
import com.demo.lake.server.query.model.QueryFavorite;
import com.demo.lake.server.query.model.QueryFavoriteView;
import com.demo.lake.server.query.model.QueryHistoryItemView;
import com.demo.lake.server.query.model.QueryHistoryPageView;
import com.demo.lake.server.query.store.JdbcQueryFavoriteStore;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 自助查询门户的查询历史与个人收藏。
 *
 * <p>隔离约束：历史只聚合当前 actor 的 {@code query.execute} 审计事件，收藏读写都带 actor 条件；
 * SQL 原文只在原文保险箱开启且原文归属人就是当前 actor 时返回，绝不展示他人原文。</p>
 *
 * <p>历史读取失败（审计库不可用）时降级到本实例内存缓冲并标记 {@code degraded=true}；
 * 收藏属于写路径，存储不可用时明确返回 503，不假装成功。</p>
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class QueryHistoryService {

    private static final int DEFAULT_LIMIT = 20;
    private static final int MAX_LIMIT = 100;
    private static final int MAX_STORED_SQL_LENGTH = 20_000;
    private static final int MAX_NAME_LENGTH = 200;
    private static final int DERIVED_NAME_LENGTH = 80;

    private final AuditEventStore auditEventStore;
    private final AuditBuffer auditBuffer;
    private final AuditTextStore auditTextStore;
    private final JdbcQueryFavoriteStore favoriteStore;
    private final LakeProperties properties;

    /** 当前 actor 的最近查询（按 query.execute 审计事件分页，按 sql_fp 匹配收藏 ID） */
    public QueryHistoryPageView history(
            String actor,
            int limit,
            String cursor) {
        int cappedLimit = resolveLimit(limit);
        Map<String, Long> favoriteIdsByFingerprint = favoriteIds(actor);
        AuditCursor decodedCursor = AuditCursor.decode(cursor);
        try {
            AuditQueryRequest request = new AuditQueryRequest(cappedLimit + 1, null, actor,
                    "query.execute", null, null, null, null);
            List<AuditEventRow> rows = auditEventStore.query(request, decodedCursor, null, null, cappedLimit + 1);
            boolean hasMore = rows.size() > cappedLimit;
            List<AuditEventRow> kept = hasMore ? rows.subList(0, cappedLimit) : rows;
            List<QueryHistoryItemView> items = new ArrayList<>(kept.size());
            for (AuditEventRow row : kept) {
                items.add(toItem(actor, row, favoriteIdsByFingerprint));
            }
            String nextCursor = hasMore && !kept.isEmpty()
                    ? new AuditCursor(kept.getLast().atMs(), kept.getLast().eventId()).encode()
                    : null;
            return new QueryHistoryPageView(List.copyOf(items), nextCursor, "db", false);
        } catch (DataAccessException e) {
            log.warn("查询历史读库失败，降级到内存缓冲: {}", e.getMessage());
            return fallbackHistory(actor, cappedLimit, decodedCursor, favoriteIdsByFingerprint);
        }
    }

    public List<QueryFavoriteView> favorites(String actor) {
        try {
            return favoriteStore.listByActor(actor).stream()
                    .map(QueryFavorite::toView)
                    .toList();
        } catch (DataAccessException e) {
            throw favoriteStoreUnavailable(e);
        }
    }

    /** 收藏一条本人 SQL：只读守卫校验后入库，同一用户重复收藏同一条 SQL 幂等 */
    public QueryFavoriteView addFavorite(
            String actor,
            String sql,
            String name) {
        String normalized = SqlGuard.requireReadOnly(sql, properties.getQuery().isAllowWrites());
        if (normalized.length() > MAX_STORED_SQL_LENGTH) {
            throw new InvalidQueryException("收藏的 SQL 过长（上限 " + MAX_STORED_SQL_LENGTH + " 字符）");
        }
        String favoriteName = resolveName(name, normalized);
        String sqlFp = AuditService.fingerprint(normalized);
        try {
            return favoriteStore.add(actor, favoriteName, sqlFp, normalized, System.currentTimeMillis()).toView();
        } catch (DataAccessException e) {
            throw favoriteStoreUnavailable(e);
        }
    }

    /** 删除当前 actor 自己的收藏；不存在或不属于当前用户都按 404 处理，不泄露他人收藏是否存在 */
    public void removeFavorite(
            String actor,
            long id) {
        try {
            boolean removed = favoriteStore.deleteByIdAndActor(actor, id);
            if (!removed) {
                throw new ApiException(ErrorCode.CLIENT_NOT_FOUND, "没有这个收藏",
                        Map.of("favoriteId", String.valueOf(id)));
            }
        } catch (DataAccessException e) {
            throw favoriteStoreUnavailable(e);
        }
    }

    private static int resolveLimit(int requested) {
        if (requested <= 0) {
            return DEFAULT_LIMIT;
        }
        return Math.min(requested, MAX_LIMIT);
    }

    private Map<String, Long> favoriteIds(String actor) {
        try {
            Map<String, Long> ids = new HashMap<>();
            for (QueryFavorite favorite : favoriteStore.listByActor(actor)) {
                ids.put(favorite.sqlFp(), favorite.id());
            }
            return ids;
        } catch (DataAccessException e) {
            // 收藏表挂了不该挡住历史列表：只是没有收藏星标
            log.debug("读查询收藏失败（历史列表忽略收藏标记）: {}", e.getMessage());
            return Map.of();
        }
    }

    private QueryHistoryItemView toItem(
            String actor,
            AuditEventRow row,
            Map<String, Long> favoriteIdsByFingerprint) {
        Map<String, String> fields = AuditEventStore.parseFields(row.fieldsJson());
        String sqlFp = row.sqlFp() != null ? row.sqlFp() : fields.get("sql_fp");
        String outcome = row.outcome() != null ? row.outcome() : fields.get("outcome");
        return new QueryHistoryItemView(
                row.eventId(),
                row.atMs(),
                sqlFp,
                parseInt(fields.get("sql_len")),
                outcome,
                parseInt(fields.get("rows")),
                ownSql(actor, row.eventId()),
                sqlFp == null ? null : favoriteIdsByFingerprint.get(sqlFp));
    }

    private QueryHistoryPageView fallbackHistory(
            String actor,
            int cappedLimit,
            AuditCursor cursor,
            Map<String, Long> favoriteIdsByFingerprint) {
        List<AuditEvent> filtered = new ArrayList<>();
        for (AuditEvent event : auditBuffer.recent(200)) {
            if (!"query.execute".equals(event.event()) || !actor.equals(event.actor())) {
                continue;
            }
            if (isNotAfterCursor(event, cursor)) {
                continue;
            }
            filtered.add(event);
        }
        boolean hasMore = filtered.size() > cappedLimit;
        List<AuditEvent> kept = hasMore ? filtered.subList(0, cappedLimit) : filtered;
        List<QueryHistoryItemView> items = new ArrayList<>(kept.size());
        for (AuditEvent event : kept) {
            items.add(fromBufferEvent(actor, event, favoriteIdsByFingerprint));
        }
        String nextCursor = hasMore && !kept.isEmpty() ? cursorOf(kept.getLast()).encode() : null;
        return new QueryHistoryPageView(List.copyOf(items), nextCursor, "buffer", true);
    }

    private QueryHistoryItemView fromBufferEvent(
            String actor,
            AuditEvent event,
            Map<String, Long> favoriteIdsByFingerprint) {
        Map<String, String> fields = event.fields() == null ? Map.of() : event.fields();
        String eventId = fields.get("event_id");
        String sqlFp = fields.get("sql_fp");
        return new QueryHistoryItemView(
                eventId,
                event.at() == null ? 0L : event.at().toEpochMilli(),
                sqlFp,
                parseInt(fields.get("sql_len")),
                fields.get("outcome"),
                parseInt(fields.get("rows")),
                eventId == null ? null : ownSql(actor, eventId),
                sqlFp == null ? null : favoriteIdsByFingerprint.get(sqlFp));
    }

    /** 原文只在保险箱开启且记录归属人就是当前 actor 时返回；解密/密钥异常不让历史页 500 */
    private String ownSql(
            String actor,
            String eventId) {
        if (auditTextStore == null || !auditTextStore.enabled() || eventId == null) {
            return null;
        }
        try {
            return auditTextStore.find(eventId)
                    .filter(record -> actor.equals(record.actor()))
                    .map(AuditTextStore.TextRecord::sql)
                    .orElse(null);
        } catch (RuntimeException e) {
            log.warn("读取本人历史原文失败 event={}: {}", eventId, e.getMessage());
            return null;
        }
    }

    private static boolean isNotAfterCursor(
            AuditEvent event,
            AuditCursor cursor) {
        if (cursor == null) {
            return false;
        }
        long atMs = event.at() == null ? 0L : event.at().toEpochMilli();
        String eventId = event.fields() == null ? "" : event.fields().getOrDefault("event_id", "");
        if (atMs != cursor.atMs()) {
            return atMs > cursor.atMs();
        }
        return eventId.compareTo(cursor.eventId()) >= 0;
    }

    private static AuditCursor cursorOf(AuditEvent event) {
        long atMs = event.at() == null ? 0L : event.at().toEpochMilli();
        String eventId = event.fields() == null ? "" : event.fields().getOrDefault("event_id", "");
        return new AuditCursor(atMs, eventId);
    }

    private static int parseInt(String value) {
        if (value == null || value.isBlank()) {
            return 0;
        }
        try {
            return Integer.parseInt(value.trim());
        } catch (NumberFormatException e) {
            return 0;
        }
    }

    private static String resolveName(
            String name,
            String sql) {
        if (name != null && !name.isBlank()) {
            String trimmed = name.trim();
            if (trimmed.length() > MAX_NAME_LENGTH) {
                throw new InvalidQueryException("收藏名称过长（上限 " + MAX_NAME_LENGTH + " 字符）");
            }
            return trimmed;
        }
        for (String line : sql.split("\\R")) {
            String trimmed = line.trim();
            if (!trimmed.isEmpty()) {
                return trimmed.length() <= DERIVED_NAME_LENGTH
                        ? trimmed : trimmed.substring(0, DERIVED_NAME_LENGTH);
            }
        }
        return "未命名查询";
    }

    private static ApiException favoriteStoreUnavailable(DataAccessException cause) {
        return new ApiException(ErrorCode.SYS_UNAVAILABLE, "收藏存储暂不可用，请稍后重试",
                Map.of("reason", "favorite-store-unavailable"), cause);
    }
}
