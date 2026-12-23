package com.demo.lake.server.controller;

import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.observability.model.AuditEvent;
import com.demo.lake.server.observability.service.AuditService;
import com.demo.lake.server.observability.store.AuditBuffer;
import com.demo.lake.server.query.model.QueryFavoriteView;
import com.demo.lake.server.query.model.QueryHistoryPageView;
import com.demo.lake.server.query.service.QueryHistoryService;
import com.demo.lake.server.security.ApiPrincipal;
import org.junit.jupiter.api.Test;
import reactor.core.scheduler.Schedulers;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** 查询历史/收藏控制器：审计留痕、actor 绑定与响应形态。 */
class QueryHistoryControllerTest {

    private static final class StubHistoryService extends QueryHistoryService {
        private QueryFavoriteView favorite = new QueryFavoriteView(1L, "我的查询", "fp-1",
                "select 1", 1000L);
        private boolean removeFails;

        StubHistoryService() {
            super(null, null, null, null, new LakeProperties());
        }

        @Override
        public QueryHistoryPageView history(
                String actor,
                int limit,
                String cursor) {
            return new QueryHistoryPageView(List.of(), null, "db", false);
        }

        @Override
        public QueryFavoriteView addFavorite(
                String actor,
                String sql,
                String name) {
            return favorite;
        }

        @Override
        public void removeFavorite(
                String actor,
                long id) {
            if (removeFails) {
                throw new IllegalArgumentException("收藏不存在");
            }
        }
    }

    @Test
    void 收藏与取消收藏都写审计事件() {
        AuditBuffer buffer = new AuditBuffer();
        StubHistoryService service = new StubHistoryService();
        QueryHistoryController controller = new QueryHistoryController(
                service, new AuditService(buffer), Schedulers.immediate());
        ApiPrincipal principal = new ApiPrincipal("viewer", List.of("QUERY"));

        QueryFavoriteView created = controller.addFavorite(
                new QueryHistoryController.FavoriteRequest("select 1", "我的查询"), principal, null).block();
        assertEquals(1L, created.id());

        AuditEvent addEvent = buffer.recent(1).getFirst();
        assertEquals("query.favorite.add", addEvent.event());
        assertEquals("viewer", addEvent.actor());
        assertEquals("1", addEvent.fields().get("favorite_id"));
        assertEquals("success", addEvent.fields().get("outcome"));

        controller.removeFavorite(1L, principal, null).block();
        AuditEvent removeEvent = buffer.recent(1).getFirst();
        assertEquals("query.favorite.remove", removeEvent.event());
        assertEquals("1", removeEvent.fields().get("favorite_id"));
        assertEquals("success", removeEvent.fields().get("outcome"));
    }

    @Test
    void 删除失败也记审计事件() {
        AuditBuffer buffer = new AuditBuffer();
        StubHistoryService service = new StubHistoryService();
        service.removeFails = true;
        QueryHistoryController controller = new QueryHistoryController(
                service, new AuditService(buffer), Schedulers.immediate());
        ApiPrincipal principal = new ApiPrincipal("viewer", List.of("QUERY"));

        assertThrows(IllegalArgumentException.class,
                () -> controller.removeFavorite(99L, principal, null).block());
        AuditEvent event = buffer.recent(1).getFirst();
        assertEquals("query.favorite.remove", event.event());
        assertEquals("error", event.fields().get("outcome"));
    }
}
