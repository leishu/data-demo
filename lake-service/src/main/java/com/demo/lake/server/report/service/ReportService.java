package com.demo.lake.server.report.service;

import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.exception.ApiException;
import com.demo.lake.server.exception.CodedException;
import com.demo.lake.server.exception.ErrorCode;
import com.demo.lake.server.observability.model.AuditContext;
import com.demo.lake.server.observability.service.AuditService;
import com.demo.lake.server.observability.store.AuditTextStore;
import com.demo.lake.server.query.model.QueryResult;
import com.demo.lake.server.query.model.ReportSqlEntry;
import com.demo.lake.server.query.service.InvalidReportRangeException;
import com.demo.lake.server.query.service.ReportQueryExecutor;
import com.demo.lake.server.query.service.ReportSqlCatalog;
import com.demo.lake.server.report.model.CategoryItem;
import com.demo.lake.server.report.model.CategoryListView;
import com.demo.lake.server.report.model.MerchantItem;
import com.demo.lake.server.report.model.MerchantListView;
import com.demo.lake.server.report.model.ReportMetadata;
import com.demo.lake.server.report.model.ReportOptionSearchRequest;
import com.demo.lake.server.report.model.ReportOverviewRequest;
import com.demo.lake.server.report.model.ReportOverviewView;
import com.demo.lake.server.report.model.ReportOverviewView.CategoryOtherView;
import com.demo.lake.server.report.model.ReportOverviewView.CategoryShareItem;
import com.demo.lake.server.report.model.ReportOverviewView.DailyItem;
import com.demo.lake.server.report.model.ReportOverviewView.KpisView;
import com.demo.lake.server.report.model.ReportOverviewView.MerchantRankItem;
import com.demo.lake.server.report.model.ReportOverviewView.MoneyKpiView;
import com.demo.lake.server.report.model.ReportOverviewView.OrdersKpiView;
import com.demo.lake.server.report.model.ReportOverviewView.RefundRateKpiView;
import com.demo.lake.server.report.model.ReportOverviewView.TrendItem;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Scheduler;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.sql.Date;
import java.time.Clock;
import java.time.LocalDate;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongSupplier;

/**
 * 经营报表编排：参数校验 → 元数据（60s 单飞缓存）→ 表空短路 → 1 配额 → 固定 3 条 SQL → 审计。
 *
 * <p>阻塞 JDBC 全在 ReportQueryExecutor / AuditTextStore 侧 subscribeOn(blocking)，本类不在事件循环上直接阻塞。
 * 元数据是否写 report.query 只看 HTTP 入口：overview 写，下拉请求永不写。</p>
 */
@Service
public class ReportService {

    private static final long METADATA_TTL_NANOS = 60_000_000_000L;
    private static final int MAX_RANGE_DAYS = 366;
    private static final int OPTION_LIMIT_CAP = 200;
    private static final String METRICS_SET = "gmv,net_revenue,orders,refund_rate";
    private static final BigDecimal HUNDRED = BigDecimal.valueOf(100);

    private final PlatformConfig platformConfig;
    private final LakeProperties properties;
    private final ReportQueryExecutor executor;
    private final AuditService auditService;
    private final AuditTextStore auditTextStore;
    private final Scheduler blocking;
    private final Clock clock;
    private final LongSupplier clockNanos;
    private final Object metadataLock = new Object();
    private final Map<String, RateBucket> optionBuckets = new ConcurrentHashMap<>();
    private volatile MetadataCacheEntry metadataCache;
    private Sinks.One<ReportMetadata> metadataInFlight;

    @Autowired
    public ReportService(
            PlatformConfig platformConfig,
            LakeProperties properties,
            ReportQueryExecutor executor,
            AuditService auditService,
            AuditTextStore auditTextStore,
            Scheduler blocking) {
        this(platformConfig, properties, executor, auditService, auditTextStore, blocking,
                Clock.systemUTC(), System::nanoTime);
    }

    /** 包内测试构造器：可控 Clock 与 LongSupplier（同一假时间源驱动缓存 TTL 与 dataLagDays） */
    ReportService(
            PlatformConfig platformConfig,
            LakeProperties properties,
            ReportQueryExecutor executor,
            AuditService auditService,
            AuditTextStore auditTextStore,
            Scheduler blocking,
            Clock clock,
            LongSupplier clockNanos) {
        this.platformConfig = platformConfig;
        this.properties = properties;
        this.executor = executor;
        this.auditService = auditService;
        this.auditTextStore = auditTextStore;
        this.blocking = blocking;
        this.clock = clock;
        this.clockNanos = clockNanos;
    }

    /** 经营总览聚合查询：校验 → 元数据 → 空态短路 → withQuota + Q1/Q2/Q3 → 审计 */
    public Mono<ReportOverviewView> overview(
            ReportOverviewRequest request,
            String actor,
            AuditContext auditContext,
            String clientIp) {
        long startNanos = clockNanos.getAsLong();
        RequestSnapshot snapshot = snapshot(request);
        ValidRequest valid;
        try {
            valid = validate(snapshot);
        } catch (InvalidReportRangeException e) {
            Map<String, Object> fields = validationAuditFields(snapshot, e.code().name(), startNanos);
            recordIfEnqueued(actor, fields, auditContext);
            return Mono.error(e);
        }
        return metadata()
                .onErrorResume(error -> {
                    Map<String, Object> fields = auditFields(valid, null, null, null,
                            0, 0, "error", errorCode(error), elapsedMs(startNanos), null);
                    recordIfEnqueued(actor, fields, auditContext);
                    return Mono.<ReportMetadata>error(error);
                })
                .flatMap(metadata -> overviewWithMetadata(
                        valid, metadata, actor, auditContext, clientIp, startNanos));
    }

    /** 商户下拉：独立轻量限流 + 元数据缓存 latestDt 窗口，不占配额、不写 report.query */
    public Mono<MerchantListView> merchants(
            ReportOptionSearchRequest request,
            String actor) {
        String keyword = normalizeKeyword(request == null ? null : request.keyword());
        int limit = normalizeLimit(request == null ? null : request.limit(), 50);
        int offset = normalizeOffset(request == null ? null : request.offset());
        try {
            checkOptionRate(actor);
        } catch (ApiException e) {
            return Mono.error(e);
        }
        return metadata().flatMap(metadata -> {
            if (metadata.latestDt() == null) {
                return Mono.just(new MerchantListView(List.of(), false));
            }
            LocalDate to = metadata.latestDt();
            LocalDate from = to.minusDays(89);
            int fetchLimit = limit + 1;
            String sql = ReportSqlCatalog.merchantsSql(keyword != null, fetchLimit, offset);
            List<Object> params = optionParams(keyword, from, to);
            return executor.executeReportOption(sql, fetchLimit, params.toArray())
                    .map(result -> {
                        List<MerchantItem> items = new ArrayList<>();
                        for (List<String> row : result.rows()) {
                            if (items.size() >= limit) {
                                break;
                            }
                            String value = row.isEmpty() ? null : row.getFirst();
                            if (value != null) {
                                items.add(new MerchantItem(value));
                            }
                        }
                        return new MerchantListView(List.copyOf(items), result.rows().size() > limit);
                    });
        });
    }

    /** 品类下拉：默认 100/上限 200，与商户同一 90 天窗口，不占配额、不写 report.query */
    public Mono<CategoryListView> categories(
            ReportOptionSearchRequest request,
            String actor) {
        String keyword = normalizeKeyword(request == null ? null : request.keyword());
        int limit = normalizeLimit(request == null ? null : request.limit(), 100);
        int offset = normalizeOffset(request == null ? null : request.offset());
        try {
            checkOptionRate(actor);
        } catch (ApiException e) {
            return Mono.error(e);
        }
        return metadata().flatMap(metadata -> {
            if (metadata.latestDt() == null) {
                return Mono.just(new CategoryListView(List.of(), false));
            }
            LocalDate to = metadata.latestDt();
            LocalDate from = to.minusDays(89);
            int fetchLimit = limit + 1;
            String sql = ReportSqlCatalog.categoriesSql(keyword != null, fetchLimit, offset);
            List<Object> params = optionParams(keyword, from, to);
            return executor.executeReportOption(sql, fetchLimit, params.toArray())
                    .map(result -> {
                        List<CategoryItem> items = new ArrayList<>();
                        for (List<String> row : result.rows()) {
                            if (items.size() >= limit) {
                                break;
                            }
                            String value = row.isEmpty() ? null : row.getFirst();
                            if (value != null) {
                                items.add(new CategoryItem(value));
                            }
                        }
                        return new CategoryListView(List.copyOf(items), result.rows().size() > limit);
                    });
        });
    }

    private Mono<ReportOverviewView> overviewWithMetadata(
            ValidRequest valid,
            ReportMetadata metadata,
            String actor,
            AuditContext auditContext,
            String clientIp,
            long startNanos) {
        if (metadata.latestDt() == null) {
            ReportOverviewView view = buildEmptyView(valid);
            Map<String, Object> fields = auditFields(valid, view.from(), view.to(), view.rangeDays(),
                    0, 0, "success", null, elapsedMs(startNanos), null);
            recordIfEnqueued(actor, fields, auditContext);
            return Mono.just(view);
        }
        ResolvedRange range = resolveRange(valid, metadata.latestDt());
        RequestSnapshot snapshot = valid.snapshot();
        boolean hasMerchant = !snapshot.merchantId().isEmpty();
        boolean hasCategory = !snapshot.category().isEmpty();
        String q1Sql = ReportSqlCatalog.q1Sql(hasMerchant, hasCategory);
        String q2Sql = ReportSqlCatalog.q2Sql(hasMerchant, hasCategory);
        String q3Sql = ReportSqlCatalog.q3Sql(hasMerchant, hasCategory);
        String sqlText = ReportSqlCatalog.sqlText(q1Sql, q2Sql, q3Sql);
        String sqlFingerprint = AuditService.fingerprint(sqlText);
        List<ReportSqlEntry> statements = List.of(
                new ReportSqlEntry(q1Sql, q1Params(snapshot, range, hasMerchant, hasCategory)),
                new ReportSqlEntry(q2Sql, rangeParams(snapshot, range, hasMerchant, hasCategory)),
                new ReportSqlEntry(q3Sql, rangeParams(snapshot, range, hasMerchant, hasCategory)));
        AtomicInteger executedSqlCount = new AtomicInteger();
        return executor.executeSequential(actor, statements, executedSqlCount)
                .flatMap(results -> {
                    ReportOverviewView view = buildView(valid, metadata, range, results);
                    Map<String, Object> fields = auditFields(valid, range.from(), range.to(), range.rangeDays(),
                            executedSqlCount.get(), totalRows(results), "success", null,
                            elapsedMs(startNanos), sqlFingerprint);
                    return saveExecutedAudit(actor, auditContext, clientIp, fields, sqlText)
                            .onErrorComplete()
                            .thenReturn(view);
                })
                .onErrorResume(error -> {
                    int count = executedSqlCount.get();
                    Map<String, Object> fields = auditFields(valid, range.from(), range.to(), range.rangeDays(),
                            count, 0, "error", errorCode(error), elapsedMs(startNanos),
                            count >= 1 ? sqlFingerprint : null);
                    Mono<Void> audit = count >= 1
                            ? saveExecutedAudit(actor, auditContext, clientIp, fields, sqlText)
                            : recordNoTextAudit(actor, auditContext, fields);
                    return audit.onErrorComplete().then(Mono.error(error));
                });
    }

    private Mono<ReportMetadata> metadata() {
        MetadataCacheEntry cached = metadataCache;
        if (cached != null && clockNanos.getAsLong() < cached.expiresAtNanos()) {
            return Mono.just(cached.value());
        }
        Sinks.One<ReportMetadata> sink;
        synchronized (metadataLock) {
            cached = metadataCache;
            if (cached != null && clockNanos.getAsLong() < cached.expiresAtNanos()) {
                return Mono.just(cached.value());
            }
            if (metadataInFlight != null) {
                sink = metadataInFlight;
            } else {
                sink = Sinks.one();
                metadataInFlight = sink;
                Sinks.One<ReportMetadata> started = sink;
                try {
                    // 独立订阅：共享加载与调用方生命周期解耦，发起方取消不影响其他等待者
                    executor.loadMetadata().subscribe(
                            value -> finishMetadata(started, value),
                            error -> finishMetadataError(started, error));
                } catch (RuntimeException error) {
                    finishMetadataError(started, error);
                }
            }
        }
        return sink.asMono();
    }

    private void finishMetadata(
            Sinks.One<ReportMetadata> sink,
            ReportMetadata value) {
        synchronized (metadataLock) {
            metadataCache = new MetadataCacheEntry(value, clockNanos.getAsLong() + METADATA_TTL_NANOS);
            if (metadataInFlight == sink) {
                metadataInFlight = null;
            }
        }
        sink.tryEmitValue(value);
    }

    private void finishMetadataError(
            Sinks.One<ReportMetadata> sink,
            Throwable error) {
        synchronized (metadataLock) {
            if (metadataInFlight == sink) {
                metadataInFlight = null;
            }
        }
        sink.tryEmitError(error);
    }

    private static RequestSnapshot snapshot(ReportOverviewRequest request) {
        LocalDate from = request == null ? null : request.from();
        LocalDate to = request == null ? null : request.to();
        Integer rawRangeDays = request == null ? null : request.rangeDays();
        String merchantId = request == null ? "" : trimToEmpty(request.merchantId());
        String category = request == null ? "" : trimToEmpty(request.category());
        String fromText = from == null ? "" : from.toString();
        String toText = to == null ? "" : to.toString();
        boolean datesMissing = from == null && to == null;
        String rangeDaysText;
        if (datesMissing && rawRangeDays == null) {
            rangeDaysText = "7";
        } else {
            rangeDaysText = rawRangeDays == null ? "" : String.valueOf(rawRangeDays);
        }
        String canonical = fromText + "\n" + toText + "\n" + rangeDaysText
                + "\n" + merchantId + "\n" + category;
        return new RequestSnapshot(from, to, rawRangeDays, fromText, toText, rangeDaysText,
                merchantId, category, AuditService.fingerprint(canonical));
    }

    private static ValidRequest validate(RequestSnapshot snapshot) {
        boolean hasFrom = snapshot.from() != null;
        boolean hasTo = snapshot.to() != null;
        if (hasFrom != hasTo) {
            throw new InvalidReportRangeException("from 与 to 必须同时提供");
        }
        if (hasFrom) {
            if (snapshot.rawRangeDays() != null) {
                throw new InvalidReportRangeException("rangeDays 与 from/to 不能同时提供");
            }
            if (snapshot.from().isAfter(snapshot.to())) {
                throw new InvalidReportRangeException("from 不能晚于 to");
            }
            long span = ChronoUnit.DAYS.between(snapshot.from(), snapshot.to()) + 1;
            if (span > MAX_RANGE_DAYS) {
                throw new InvalidReportRangeException("日期跨度不能超过 " + MAX_RANGE_DAYS + " 天");
            }
            return new ValidRequest(snapshot, true, 0);
        }
        int rangeDays = snapshot.rawRangeDays() == null ? 7 : snapshot.rawRangeDays();
        if (rangeDays != 7 && rangeDays != 30) {
            throw new InvalidReportRangeException("rangeDays 只能是 7 或 30");
        }
        return new ValidRequest(snapshot, false, rangeDays);
    }

    private static ResolvedRange resolveRange(
            ValidRequest valid,
            LocalDate latestDt) {
        RequestSnapshot snapshot = valid.snapshot();
        if (valid.customRange()) {
            LocalDate from = snapshot.from();
            LocalDate to = snapshot.to();
            long days = ChronoUnit.DAYS.between(from, to) + 1;
            LocalDate previousTo = from.minusDays(1);
            LocalDate previousFrom = from.minusDays(days);
            return new ResolvedRange(from, to, previousFrom, previousTo, null);
        }
        int rangeDays = valid.effectiveRangeDays();
        LocalDate to = latestDt;
        LocalDate from = to.minusDays(rangeDays - 1L);
        LocalDate previousTo = from.minusDays(1);
        LocalDate previousFrom = from.minusDays(rangeDays);
        return new ResolvedRange(from, to, previousFrom, previousTo, rangeDays);
    }

    private static ReportOverviewView buildEmptyView(ValidRequest valid) {
        KpisView kpis = emptyKpis();
        if (valid.customRange()) {
            ResolvedRange range = resolveRange(valid, null);
            List<TrendItem> trend = new ArrayList<>();
            LocalDate cursor = range.from();
            while (!cursor.isAfter(range.to())) {
                trend.add(new TrendItem(cursor, null, null, null));
                cursor = cursor.plusDays(1);
            }
            List<DailyItem> daily = new ArrayList<>();
            cursor = range.to();
            while (!cursor.isBefore(range.from())) {
                daily.add(new DailyItem(cursor, null, null, null, null, null));
                cursor = cursor.minusDays(1);
            }
            return new ReportOverviewView(range.from(), range.to(), range.previousFrom(),
                    range.previousTo(), null, null, null, null, "CNY", kpis, List.copyOf(trend),
                    List.of(), List.of(), null, List.copyOf(daily));
        }
        return new ReportOverviewView(null, null, null, null, valid.effectiveRangeDays(),
                null, null, null, "CNY", kpis, List.of(), List.of(), List.of(), null, List.of());
    }

    private static KpisView emptyKpis() {
        return new KpisView(
                new MoneyKpiView(null, null, null, null),
                new MoneyKpiView(null, null, null, null),
                new OrdersKpiView(null, null, null, null, null, null),
                new RefundRateKpiView(null, null, null));
    }

    private ReportOverviewView buildView(
            ValidRequest valid,
            ReportMetadata metadata,
            ResolvedRange range,
            List<QueryResult> results) {
        QueryResult kpiResult = results.get(0);
        QueryResult dailyResult = results.get(1);
        QueryResult groupResult = results.get(2);
        Map<String, String> kpiRow = rowMap(kpiResult, 0);
        long days = ChronoUnit.DAYS.between(range.from(), range.to()) + 1;

        BigDecimal curGmv = decimal(kpiRow.get("cur_gmv"));
        BigDecimal prevGmv = decimal(kpiRow.get("prev_gmv"));
        BigDecimal curNetRevenue = decimal(kpiRow.get("cur_net_revenue"));
        BigDecimal prevNetRevenue = decimal(kpiRow.get("prev_net_revenue"));
        BigDecimal curOrderCnt = decimal(kpiRow.get("cur_order_cnt"));
        BigDecimal prevOrderCnt = decimal(kpiRow.get("prev_order_cnt"));
        BigDecimal curBuyerVisits = decimal(kpiRow.get("cur_buyer_visits"));
        BigDecimal curRefundAmount = decimal(kpiRow.get("cur_refund_amount"));
        BigDecimal prevRefundAmount = decimal(kpiRow.get("prev_refund_amount"));
        BigDecimal curRefundRate = ratio(curRefundAmount, curGmv);
        BigDecimal prevRefundRate = ratio(prevRefundAmount, prevGmv);
        BigDecimal deltaPp = curRefundRate == null || prevRefundRate == null ? null
                : curRefundRate.subtract(prevRefundRate).multiply(HUNDRED)
                        .setScale(2, RoundingMode.HALF_UP);
        KpisView kpis = new KpisView(
                new MoneyKpiView(money(curGmv), dailyAvg(curGmv, days), money(prevGmv),
                        deltaRatio(curGmv, prevGmv)),
                new MoneyKpiView(money(curNetRevenue), dailyAvg(curNetRevenue, days), money(prevNetRevenue),
                        deltaRatio(curNetRevenue, prevNetRevenue)),
                new OrdersKpiView(longCount(curOrderCnt), dailyAvg(curOrderCnt, days),
                        longCount(prevOrderCnt), deltaRatio(curOrderCnt, prevOrderCnt),
                        longCount(curBuyerVisits), dailyAvg(curBuyerVisits, days)),
                new RefundRateKpiView(curRefundRate, prevRefundRate, deltaPp));

        Map<LocalDate, Map<String, String>> dayRows = new HashMap<>();
        for (int i = 0; i < dailyResult.rows().size(); i++) {
            Map<String, String> row = rowMap(dailyResult, i);
            LocalDate dt = parseDate(row.get("dt"));
            if (dt != null) {
                dayRows.put(dt, row);
            }
        }
        List<TrendItem> trend = new ArrayList<>();
        List<DailyItem> dailyAscending = new ArrayList<>();
        LocalDate cursor = range.from();
        while (!cursor.isAfter(range.to())) {
            Map<String, String> row = dayRows.get(cursor);
            BigDecimal dayGmv = row == null ? null : decimal(row.get("gmv"));
            BigDecimal dayNetRevenue = row == null ? null : decimal(row.get("net_revenue"));
            BigDecimal dayRefundAmount = row == null ? null : decimal(row.get("refund_amount"));
            BigDecimal dayRefundRate = ratio(dayRefundAmount, dayGmv);
            trend.add(new TrendItem(cursor, money(dayGmv), money(dayNetRevenue), dayRefundRate));
            dailyAscending.add(new DailyItem(cursor, money(dayGmv), money(dayNetRevenue),
                    row == null ? null : parseLong(row.get("order_cnt")),
                    row == null ? null : parseLong(row.get("buyer_visits")), dayRefundRate));
            cursor = cursor.plusDays(1);
        }
        Collections.reverse(dailyAscending);

        BigDecimal merchantDenom = decimal(kpiRow.get("cur_merchant_gmv"));
        BigDecimal categoryDenom = decimal(kpiRow.get("cur_category_gmv"));
        List<MerchantRankItem> topMerchants = new ArrayList<>();
        List<CategoryShareItem> categoryCandidates = new ArrayList<>();
        List<BigDecimal> categoryCandidateGmv = new ArrayList<>();
        for (int i = 0; i < groupResult.rows().size(); i++) {
            Map<String, String> row = rowMap(groupResult, i);
            String kind = row.get("kind");
            String groupKey = row.get("group_key");
            BigDecimal groupGmv = decimal(row.get("gmv"));
            if ("merchant".equals(kind)) {
                if (topMerchants.size() < 5) {
                    topMerchants.add(new MerchantRankItem(groupKey, money(groupGmv),
                            ratio(groupGmv, merchantDenom)));
                }
            } else if ("category".equals(kind) && categoryCandidates.size() < 11) {
                categoryCandidates.add(new CategoryShareItem(groupKey, money(groupGmv),
                        ratio(groupGmv, categoryDenom)));
                categoryCandidateGmv.add(groupGmv);
            }
        }
        List<CategoryShareItem> categories = categoryCandidates.size() > 10
                ? categoryCandidates.subList(0, 10) : categoryCandidates;
        CategoryOtherView categoryOther = null;
        if (categoryCandidates.size() > 10) {
            BigDecimal topSum = BigDecimal.ZERO;
            for (int i = 0; i < 10; i++) {
                BigDecimal item = categoryCandidateGmv.get(i);
                if (item != null) {
                    topSum = topSum.add(item);
                }
            }
            BigDecimal otherGmv = categoryDenom == null ? null : categoryDenom.subtract(topSum);
            categoryOther = new CategoryOtherView(money(otherGmv), ratio(otherGmv, categoryDenom));
        }
        return new ReportOverviewView(range.from(), range.to(), range.previousFrom(), range.previousTo(),
                range.rangeDays(), metadata.latestDt(), metadata.dataUpdatedAt(), dataLagDays(metadata.latestDt()),
                "CNY", kpis, List.copyOf(trend), List.copyOf(topMerchants), List.copyOf(categories),
                categoryOther, List.copyOf(dailyAscending));
    }

    private static List<Object> q1Params(
            RequestSnapshot snapshot,
            ResolvedRange range,
            boolean hasMerchant,
            boolean hasCategory) {
        List<Object> params = new ArrayList<>();
        params.add(Date.valueOf(range.previousFrom()));
        params.add(Date.valueOf(range.to()));
        if (hasMerchant) {
            params.add(snapshot.merchantId());
        }
        if (hasCategory) {
            params.add(snapshot.category());
        }
        params.add(Date.valueOf(range.from()));
        return params;
    }

    private static List<Object> rangeParams(
            RequestSnapshot snapshot,
            ResolvedRange range,
            boolean hasMerchant,
            boolean hasCategory) {
        List<Object> params = new ArrayList<>();
        params.add(Date.valueOf(range.from()));
        params.add(Date.valueOf(range.to()));
        if (hasMerchant) {
            params.add(snapshot.merchantId());
        }
        if (hasCategory) {
            params.add(snapshot.category());
        }
        return params;
    }

    private static List<Object> optionParams(
            String keyword,
            LocalDate from,
            LocalDate to) {
        List<Object> params = new ArrayList<>();
        params.add(Date.valueOf(from));
        params.add(Date.valueOf(to));
        if (keyword != null) {
            params.add("%" + escapeLike(keyword) + "%");
        }
        return params;
    }

    private static String escapeLike(String keyword) {
        return keyword.replace("\\", "\\\\")
                .replace("%", "\\%")
                .replace("_", "\\_");
    }

    private static String normalizeKeyword(String raw) {
        if (raw == null) {
            return null;
        }
        String trimmed = raw.trim();
        return trimmed.isEmpty() ? null : trimmed;
    }

    private static int normalizeLimit(
            Integer rawLimit,
            int defaultLimit) {
        if (rawLimit == null || rawLimit <= 0) {
            return defaultLimit;
        }
        return Math.min(rawLimit, OPTION_LIMIT_CAP);
    }

    private static int normalizeOffset(Integer rawOffset) {
        return rawOffset == null || rawOffset < 0 ? 0 : rawOffset;
    }

    private void checkOptionRate(String actor) {
        String key = actor == null || actor.isBlank() ? "anonymous" : actor;
        double rate = Math.max(1, properties.getQuery().getReportOptionRatePerSecond());
        double burst = Math.max(1, properties.getQuery().getReportOptionBurst());
        long now = clockNanos.getAsLong();
        RateBucket bucket;
        // 清理与取出放在同一把 map 锁内，且取出时刷新 lastAccessNanos：
        // 避免刚取到的桶在进入 bucket 锁前被另一线程的清理移除成孤儿桶
        synchronized (optionBuckets) {
            pruneOptionBuckets(now);
            bucket = optionBuckets.computeIfAbsent(key, ignored -> new RateBucket(burst, now));
            bucket.lastAccessNanos = now;
        }
        synchronized (bucket) {
            double elapsedSeconds = Math.max(0.0, (now - bucket.lastRefillNanos) / 1_000_000_000.0);
            bucket.tokens = Math.min(burst, bucket.tokens + elapsedSeconds * rate);
            bucket.lastRefillNanos = now;
            if (bucket.tokens < 1.0) {
                throw new ApiException(ErrorCode.REQUEST_RATE_LIMITED,
                        "下拉搜索过于频繁，请稍后再试", Map.of("reason", "rate-limited"));
            }
            bucket.tokens -= 1.0;
        }
    }

    /** 令牌桶按账号只增不减：账号多了会缓慢涨内存，定期清掉空闲超过 5 分钟的桶（调用方持有 map 锁） */
    private void pruneOptionBuckets(long nowNanos) {
        if (optionBuckets.size() <= 128) {
            return;
        }
        optionBuckets.entrySet().removeIf(entry ->
                nowNanos - entry.getValue().lastAccessNanos > 300_000_000_000L);
    }

    private Map<String, Object> validationAuditFields(
            RequestSnapshot snapshot,
            String errorCode,
            long startNanos) {
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("from", snapshot.fromText());
        fields.put("to", snapshot.toText());
        fields.put("rangeDays", snapshot.rangeDaysText());
        fields.put("merchantId", snapshot.merchantId());
        fields.put("category", snapshot.category());
        fields.put("metrics", METRICS_SET);
        fields.put("sqlCount", "3");
        fields.put("executedSqlCount", "0");
        fields.put("rows", "0");
        fields.put("elapsedMs", String.valueOf(elapsedMs(startNanos)));
        fields.put("outcome", "error");
        fields.put("error_code", errorCode);
        fields.put("request_fp", snapshot.requestFp());
        return fields;
    }

    private static Map<String, Object> auditFields(
            ValidRequest valid,
            LocalDate from,
            LocalDate to,
            Integer rangeDays,
            int executedSqlCount,
            int rows,
            String outcome,
            String errorCode,
            long elapsedMs,
            String sqlFp) {
        RequestSnapshot snapshot = valid.snapshot();
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("from", from == null ? snapshot.fromText() : from.toString());
        fields.put("to", to == null ? snapshot.toText() : to.toString());
        fields.put("rangeDays", rangeDays == null
                ? snapshot.rangeDaysText() : String.valueOf(rangeDays));
        fields.put("merchantId", snapshot.merchantId());
        fields.put("category", snapshot.category());
        fields.put("metrics", METRICS_SET);
        fields.put("sqlCount", "3");
        fields.put("executedSqlCount", String.valueOf(executedSqlCount));
        fields.put("rows", String.valueOf(rows));
        fields.put("elapsedMs", String.valueOf(elapsedMs));
        fields.put("outcome", outcome);
        fields.put("request_fp", snapshot.requestFp());
        if (errorCode != null) {
            fields.put("error_code", errorCode);
        }
        if (sqlFp != null) {
            fields.put("sql_fp", sqlFp);
        }
        return fields;
    }

    private void recordIfEnqueued(
            String actor,
            Map<String, Object> fields,
            AuditContext auditContext) {
        if (auditService == null) {
            return;
        }
        try {
            auditService.recordIfEnqueued("report.query", actor, fields, auditContext);
        } catch (RuntimeException ignored) {
            // 审计是旁路：同步失败不能覆盖原始业务异常（如 REPORT_RANGE_INVALID / 503）
        }
    }

    private Mono<Void> saveExecutedAudit(
            String actor,
            AuditContext auditContext,
            String clientIp,
            Map<String, Object> fields,
            String sqlText) {
        if (auditService == null) {
            return Mono.empty();
        }
        return runBlocking(() -> {
            String eventId = auditService.recordIfEnqueued("report.query", actor, fields, auditContext);
            if (eventId != null && auditTextStore != null) {
                auditTextStore.save(eventId, actor, clientIp, sqlText);
            }
        });
    }

    private Mono<Void> recordNoTextAudit(
            String actor,
            AuditContext auditContext,
            Map<String, Object> fields) {
        if (auditService == null) {
            return Mono.empty();
        }
        return runBlocking(() -> auditService.recordIfEnqueued("report.query", actor, fields, auditContext));
    }

    private Mono<Void> runBlocking(Runnable action) {
        Mono<Void> run = Mono.fromRunnable(action);
        return blocking == null ? run : run.subscribeOn(blocking);
    }

    private static String errorCode(Throwable error) {
        if (error instanceof CodedException coded) {
            return coded.code().name();
        }
        return ErrorCode.SYS_UNEXPECTED.name();
    }

    private long elapsedMs(long startNanos) {
        return Math.max(0L, (clockNanos.getAsLong() - startNanos) / 1_000_000L);
    }

    private static int totalRows(List<QueryResult> results) {
        int total = 0;
        for (QueryResult result : results) {
            total += result == null ? 0 : result.rowCount();
        }
        return total;
    }

    private Long dataLagDays(LocalDate latestDt) {
        if (latestDt == null) {
            return null;
        }
        LocalDate today = LocalDate.now(clock.withZone(platformConfig.displayZone()));
        LocalDate expectedDt = today.minusDays(1);
        return Math.max(0L, ChronoUnit.DAYS.between(latestDt, expectedDt));
    }

    private static Map<String, String> rowMap(
            QueryResult result,
            int rowIndex) {
        Map<String, String> row = new HashMap<>();
        if (result == null || result.rows() == null || rowIndex < 0
                || rowIndex >= result.rows().size()) {
            return row;
        }
        List<String> values = result.rows().get(rowIndex);
        List<com.demo.lake.server.query.model.Column> columns = result.columns();
        int count = Math.min(columns.size(), values.size());
        for (int i = 0; i < count; i++) {
            row.put(columns.get(i).name().toLowerCase(Locale.ROOT), values.get(i));
        }
        return row;
    }

    private static LocalDate parseDate(String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        try {
            return LocalDate.parse(raw.trim());
        } catch (RuntimeException ignored) {
            return null;
        }
    }

    private static BigDecimal decimal(String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        try {
            return new BigDecimal(raw.trim());
        } catch (NumberFormatException ignored) {
            return null;
        }
    }

    private static Long parseLong(String raw) {
        BigDecimal value = decimal(raw);
        return value == null ? null : value.longValue();
    }

    private static Long longCount(BigDecimal value) {
        return value == null ? null : value.longValue();
    }

    private static String money(BigDecimal value) {
        return value == null ? null : value.setScale(2, RoundingMode.HALF_UP).toPlainString();
    }

    private static String dailyAvg(
            BigDecimal total,
            long days) {
        if (total == null || days <= 0) {
            return null;
        }
        return total.divide(BigDecimal.valueOf(days), 2, RoundingMode.HALF_UP).toPlainString();
    }

    private static BigDecimal ratio(
            BigDecimal numerator,
            BigDecimal denominator) {
        if (numerator == null || denominator == null || denominator.signum() == 0) {
            return null;
        }
        return numerator.divide(denominator, 4, RoundingMode.HALF_UP);
    }

    private static BigDecimal deltaRatio(
            BigDecimal current,
            BigDecimal previous) {
        if (current == null || previous == null || previous.signum() == 0) {
            return null;
        }
        return current.subtract(previous).divide(previous.abs(), 4, RoundingMode.HALF_UP);
    }

    private static String trimToEmpty(String value) {
        return value == null ? "" : value.trim();
    }

    private record RequestSnapshot(
            LocalDate from,
            LocalDate to,
            Integer rawRangeDays,
            String fromText,
            String toText,
            String rangeDaysText,
            String merchantId,
            String category,
            String requestFp) {
    }

    private record ValidRequest(RequestSnapshot snapshot, boolean customRange, int effectiveRangeDays) {
    }

    private record ResolvedRange(
            LocalDate from,
            LocalDate to,
            LocalDate previousFrom,
            LocalDate previousTo,
            Integer rangeDays) {
    }

    private record MetadataCacheEntry(ReportMetadata value, long expiresAtNanos) {
    }

    private static final class RateBucket {
        private double tokens;
        private long lastRefillNanos;
        private volatile long lastAccessNanos;

        private RateBucket(
                double tokens,
                long nowNanos) {
            this.tokens = tokens;
            this.lastRefillNanos = nowNanos;
            this.lastAccessNanos = nowNanos;
        }
    }
}
