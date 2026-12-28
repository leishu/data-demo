package com.demo.lake.server.exception;

import org.springframework.http.HttpStatus;

/**
 * 对外错误码：{@link #name()} 是调用方唯一可以编程判断的契约。
 *
 * <p>约定（设计决策见 docs/ARCHITECTURE.md「对外错误码」）：</p>
 * <ul>
 *   <li>枚举名就是对外 code：域前缀 + 原因（大写下划线），发布后只增不改不删；</li>
 *   <li>{@code message} 固定中文、不做翻译，抛出点可以用更具体的一句话覆盖它；</li>
 *   <li>5xx 一律用这里的固定文案，异常细节只进日志（{@code operatorHint}），不对外；</li>
 *   <li>{@code hint} 面向调用方，不能出现内部命令、路径、主机名；运维指引放 {@code operatorHint}。</li>
 * </ul>
 */
public enum ErrorCode {

    // ── 查询 / 语义层 ─────────────────────────────────────────────
    QUERY_SQL_INVALID(
            HttpStatus.BAD_REQUEST,
            "SQL 不合法",
            "只允许单条只读语句（select / with / show / describe / explain）",
            "SqlGuard 拒绝：空语句、多语句或非只读关键字"),
    QUERY_SQL_FAILED(
            HttpStatus.BAD_REQUEST,
            "SQL 执行失败",
            "按返回的报错信息修正 SQL",
            "Trino 拒绝执行；sqlState / errorCode 见 details"),
    SEMANTIC_QUERY_INVALID(
            HttpStatus.BAD_REQUEST,
            "语义层请求不合法",
            "检查 metric / dimensions / filters 是否在指标目录的白名单内",
            "SemanticCatalog 白名单校验未通过"),
    REPORT_RANGE_INVALID(
            HttpStatus.BAD_REQUEST,
            "报表查询区间不合法",
            "from 不能晚于 to，跨度不超过 366 天；rangeDays 只能是 7 或 30",
            "报表参数/范围校验未通过：from/to 冲突、跨度超限或 rangeDays 非法"),
    QUERY_ENGINE_UNAVAILABLE(
            HttpStatus.SERVICE_UNAVAILABLE,
            "查询引擎暂不可用",
            "稍后重试；持续失败请联系运维并提供 traceId",
            "先起 Trino：bin/infra.sh up trino；或改用 bin/trino-query.sh 的本地模式校验 SQL"),
    QUOTA_EXCEEDED(
            HttpStatus.TOO_MANY_REQUESTS,
            "查询配额已用尽",
            "稍后重试，或联系管理员调整配额",
            "调大 lake.query 下的 max-concurrent-queries / max-queries-per-minute"),

    // ── 认证 ──────────────────────────────────────────────────────
    AUTH_MISSING_CREDENTIALS(
            HttpStatus.UNAUTHORIZED,
            "需要登录",
            "提供有效的账号凭据后重试",
            "未收到 Basic 凭据；缺失凭据才发 WWW-Authenticate 挑战"),
    AUTH_BAD_CREDENTIALS(
            HttpStatus.UNAUTHORIZED,
            "用户名或密码错误",
            "检查凭据后重试",
            "口令校验失败；reason 见 details"),
    AUTH_GATEWAY_CREDENTIALS_INVALID(
            HttpStatus.UNAUTHORIZED,
            "网关凭据无效",
            "请经网关访问",
            "共享密钥校验失败；reason 见 details"),
    AUTH_MISSING_IDENTITY(
            HttpStatus.UNAUTHORIZED,
            "缺少身份头",
            "请经网关访问",
            "网关没有注入 X-Forwarded-User"),
    AUTH_RATE_LIMITED(
            HttpStatus.TOO_MANY_REQUESTS,
            "登录失败次数过多，请稍后再试",
            "等失败计数窗口过期后再试",
            "AuthAttemptGuard 触发限流"),
    AUTH_INSUFFICIENT_ROLE(
            HttpStatus.FORBIDDEN,
            "没有权限",
            "联系管理员分配角色，或确认功能开关",
            "路径要求的角色没有命中"),
    AUTH_LOGIN_UNAVAILABLE(
            HttpStatus.BAD_REQUEST,
            "本页不支持登录",
            "认证由网关接管，请经网关访问",
            "external 模式下 /api/auth/login 不可用"),

    // ── 批作业 ────────────────────────────────────────────────────
    BATCH_DISABLED(
            HttpStatus.FORBIDDEN,
            "批作业编排已关闭",
            "联系管理员开启批作业能力",
            "lake.batch.enabled=false"),
    BATCH_JOB_UNKNOWN(
            HttpStatus.BAD_REQUEST,
            "不支持的作业",
            "用控制台列出的作业名提交",
            "作业名不在 allowedJobs 白名单内"),
    BATCH_KEY_INVALID(
            HttpStatus.BAD_REQUEST,
            "提交参数不合法",
            "日期用 YYYY-MM-DD；幂等键只用字母数字与 . _ : -（最长 128 字符）",
            "请求体 idempotencyKey / logicalDate / runKind 或 date 查询参数未通过格式校验"),
    BATCH_STATE_DB_UNAVAILABLE(
            HttpStatus.SERVICE_UNAVAILABLE,
            "运行状态库不可用",
            "稍后重试；持续失败请提供 traceId",
            "状态库读写失败；原始异常见日志"),
    BATCH_QUEUE_FULL(
            HttpStatus.TOO_MANY_REQUESTS,
            "排队中的作业已达上限",
            "等队列消化后再提交",
            "maxQueuedJobs 已满；上限见 details.limit"),
    BATCH_RUN_NOT_FOUND(
            HttpStatus.NOT_FOUND,
            "没有这个运行记录",
            "先用 GET /api/batch/runs 确认 runId",
            "状态库与湖表历史都没有该 runId"),
    BATCH_CANCEL_CONFLICT(
            HttpStatus.CONFLICT,
            "当前状态无法取消作业",
            "稍后重试，或联系运维处理",
            "执行器不可用，或作业由其他实例执行"),
    BATCH_NOT_READY(
            HttpStatus.CONFLICT,
            "前置条件未满足",
            "等上游作业完成、数据就绪后再提交",
            "运行依赖或就绪信号未通过；质量门由 quality 作业的 BLOCKING 退出码经运行依赖阻断"),

    // ── 导出审批（PRD Q7）─────────────────────────────────────────
    EXPORT_APPROVAL_REQUIRED(
            HttpStatus.FORBIDDEN,
            "导出需要先获得审批",
            "先提交导出审批申请，由 EXPORT_APPROVER 批准后携带 X-Export-Approval 再导出",
            "lake.export.approval-required=true 且请求未带有效审批单"),
    EXPORT_APPROVAL_INVALID(
            HttpStatus.FORBIDDEN,
            "导出审批单无效",
            "确认审批单号、申请人与导出内容是否一致，或重新申请审批",
            "审批单不存在 / 未批准 / 已过期 / 已使用 / 申请人或请求指纹不匹配"),
    EXPORT_APPROVAL_CONFLICT(
            HttpStatus.CONFLICT,
            "审批单当前状态无法决策",
            "刷新审批列表确认最新状态后再操作",
            "重复决策、自审被拒或审批单已过期"),

    // ── 治理 / 审计 ───────────────────────────────────────────────
    GOV_TABLE_UNKNOWN(
            HttpStatus.BAD_REQUEST,
            "未知业务表",
            "从表清单里选一个表名",
            "表名不在 LineageCatalog 白名单内"),
    GOV_QUALITY_CHECK_UNKNOWN(
            HttpStatus.NOT_FOUND,
            "没有这个质量检查项",
            "用 /api/governance/dq 里出现过的检查项名；全表口径项没有按日趋势",
            "检查名不在 QualityChecks 注册表内，或 scope 不是 DAY"),
    AUDIT_SQL_TEXT_NOT_FOUND(
            HttpStatus.NOT_FOUND,
            "没有这条查询原文",
            "确认事件 ID，或联系管理员开启原文保险箱",
            "保险箱未开启或记录已过期"),
    AUDIT_RANGE_TOO_WIDE(
            HttpStatus.BAD_REQUEST,
            "审计查询时间范围过大",
            "把 from / to 拆成更小的区间分段查询（单页上限见 details.limitDays）",
            "lake.audit.page-max-days 已超；或 from 晚于 to"),

    // ── 通用客户端错误（框架兜底；具体业务码优先）────────────────
    CLIENT_BAD_JSON(
            HttpStatus.BAD_REQUEST,
            "请求体不是合法 JSON",
            "检查请求体 JSON 语法，并带上 Content-Type: application/json",
            "请求体解析失败（@RequestBody 的 ServerWebInputException）"),
    CLIENT_BAD_REQUEST(
            HttpStatus.BAD_REQUEST,
            "请求不合法",
            "检查请求参数",
            "框架抛出的 400，尚未归类到具体业务码"),
    CLIENT_NOT_FOUND(
            HttpStatus.NOT_FOUND,
            "资源不存在",
            "检查请求路径或资源 ID",
            "框架或静态资源解析抛了 404"),
    CLIENT_METHOD_NOT_ALLOWED(
            HttpStatus.METHOD_NOT_ALLOWED,
            "HTTP 方法不支持",
            "检查请求方法（GET / POST / ...）",
            "框架抛了 405"),
    REQUEST_CONFLICT(
            HttpStatus.CONFLICT,
            "请求与当前状态冲突",
            "稍后重试；重复提交请复用同一个 idempotencyKey",
            "框架抛出的 409"),
    CLIENT_UNSUPPORTED_MEDIA_TYPE(
            HttpStatus.UNSUPPORTED_MEDIA_TYPE,
            "请求内容类型不支持",
            "用 application/json",
            "框架抛了 415"),
    REQUEST_RATE_LIMITED(
            HttpStatus.TOO_MANY_REQUESTS,
            "请求过于频繁",
            "稍后重试",
            "框架抛出的 429，尚未归类到具体业务码"),

    // ── 服务端错误 ───────────────────────────────────────────────
    SYS_UNAVAILABLE(
            HttpStatus.SERVICE_UNAVAILABLE,
            "服务暂不可用",
            "稍后重试；持续失败请联系运维并提供 traceId",
            "依赖不可用（状态库 / 执行器等）"),
    SYS_UNEXPECTED(
            HttpStatus.INTERNAL_SERVER_ERROR,
            "服务内部错误",
            "把 traceId 提供给运维定位",
            "未归类异常，堆栈见服务日志");

    private final HttpStatus status;
    private final String message;
    private final String hint;
    private final String operatorHint;

    ErrorCode(
            HttpStatus status,
            String message,
            String hint,
            String operatorHint) {
        this.status = status;
        this.message = message;
        this.hint = hint;
        this.operatorHint = operatorHint;
    }

    /** 对外 HTTP 状态；所有出口都以它为准，避免同一个 code 出现两种状态 */
    public HttpStatus status() {
        return status;
    }

    /** 默认文案：抛出点没有给具体描述时使用；5xx 强制使用它 */
    public String message() {
        return message;
    }

    /** 对外提示：不能出现内部命令、路径、主机名 */
    public String hint() {
        return hint;
    }

    /** 运维提示：只写日志，不进响应体 */
    public String operatorHint() {
        return operatorHint;
    }
}
