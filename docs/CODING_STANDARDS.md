# CODING STANDARDS — 开发约定（观察到的风格，建议约束）

简短，且每条都有真实例子可以对照。更细的数据流、设计决策见 [docs/ARCHITECTURE.md](ARCHITECTURE.md)；日常操作见 [README.md](../README.md)。

## 1. 命名与包结构

- **命名细则（类名后缀、变量黑名单、门禁）以 [docs/NAMING.md](NAMING.md) 为准**，本节只列包结构与少量补充；两者冲突时以 NAMING.md 为准。
- 包根 `com.demo.lake`；子包（各模块按领域分）：
  - `common.config` — 配置（PlatformConfig）
  - `common.catalog` — 三层 DDL / SQL 生成（LakeTables / TransformSql / TableRef）
  - `common.sql` — 通用 SQL 工具（SqlScript / TrinoDialect）
  - `common.cli` — CLI 参数解析（Args / SqlParams）
  - `common.semantic` — 指标口径（SemanticCatalog 等）
  - `common.batch` — 作业注册/状态模型（LakeJobs / BatchRunStatus）
  - `batch.*` — Spark 批作业
  - `server.*` — Spring 服务（controller / query / batch / observability / config）
- 工具类用 `final` + 私有构造器（如 `PlatformConfig`）；避免无状态工具还挂着成员变量。
- 谓词命名：布尔判断用 `is*`（如 `PlatformConfig` 的 `isHiveCatalog()`、`isObjectStorage()`）；取值没有前缀（`catalogName()`、`writeMode()`）。
- 配置读取优先用 `PlatformConfig.get(key, default)` / `getRequired`（缺必填抛 `IllegalStateException`），不要在各处直接读 `System.getenv` 判断。

## 2. 方法签名格式

- **方法/构造函数的参数 ≥3 个时签名必须换行**：左括号后换行，每个参数独占一行，右括号与 `{` 留在最后一个参数之后。≤2 个参数保持单行；签名本身过长时按 IDE 格式化结果换行。`record` 头不套这条。
- 续行缩进沿用项目风格：比方法体多一级（8 空格），不要用 tab。
- 正则门禁兜底：`config/checkstyle/formatting.xml` 在 `mvn validate` 执行；参数类型带泛型的签名也能识别（尖括号嵌套不超过两层，如 `Map<String, List<Integer>>`），更深嵌套仍需 review 把关。存量违规已于 2026-12-02 全部清完，`config/checkstyle/formatting-suppressions.xml` 为空，新增代码不许加进来。

正例：

```java
public void reconcile(
        String catalog,
        String table,
        boolean dryRun) {
    ...
}
```

反例：

```java
public void reconcile(String catalog, String table, boolean dryRun) { ... }
```

## 2.1 注解独占一行

- **所有注解都必须独占一行**，不与任何其他注解或被标注的声明挤在同一行。采用最严格口径：类/接口/枚举/record/枚举常量/字段/方法/构造函数/方法参数/局部变量/注解定义上的注解，无论有参无参（含 `@Override`、`@PathVariable`、`@RequestParam` 等），都单独占一行。
- 一行只有一个注解、且注解后面直接换行写声明才算合规；多个注解连写时每个各占一行，参数声明也在注解之后另起一行。
- 门禁：`config/checkstyle/formatting.xml` 的 `AnnotationLocation`（三个 `allowSameline*` 全为 `false`）覆盖声明级注解；方法参数上的注解由同文件的 `RegexpSinglelineJava` 兜底（`AnnotationLocation` 的可接受 token 不含 `PARAMETER_DEF`）。存量违规已于 2026-12-14 全部清完（`formatting-suppressions.xml` 仍为空），新增代码不许加豁免。

正例：

```java
public Mono<PipelineDayView> day(
        @Parameter(description = "业务日 YYYY-MM-DD")
        @PathVariable
        String date,
        @Parameter(description = "源名")
        @RequestParam(required = false)
        String source) {
    ...
}
```

反例：

```java
public Mono<PipelineDayView> day(
        @Parameter(description = "业务日 YYYY-MM-DD") @PathVariable String date,
        @Parameter(description = "源名") @RequestParam(required = false) String source) {
```

## 2.2 Controller 请求方法的参数收拢

- **Controller 请求方法的业务参数超过 2 个时，必须收拢到一个 `*Request` 请求类**（`record`，与 `QueryRequest` / `SemanticRequest` 同风格）。`@RequestBody` 参数名一律 `request`，类型以 `Request` 结尾。
- **容器注入参数不计入**：`Principal` / `ServerHttpRequest` / `ServerHttpResponse` / `ServerWebExchange` / `WebSession` 无法序列化进 body，保留在签名里。`@PathVariable` 与协议头（如 `If-None-Match`）若承载资源身份/协议语义，也可保留，但其余业务参数一律进请求类。
- **GET 请求要用请求类时改成 POST + `@RequestBody`**：浏览器 fetch 禁止 GET 带 body；查询接口改 POST 后仍是幂等只读，`ApiAuthWebFilter` 里要把对应路径标成 QUERY 角色（不能按 POST 一律 BATCH）。若不想改 HTTP 方法，可用 `@ModelAttribute` 从 query 绑定，但那种请求类不是从 JSON body 反序列化。
- **契约同步**：改 HTTP 方法/body 后，前端 `lake-ui/src/api.js`、`lake-ui/mock/server.mjs`、`bin/smoke.sh`、`bin/scheduled-batch.sh`、`scheduler/airflow/` 里的调用方都要一起改；ETag/304 缓存协商若原本依赖 GET，POST 版要在请求封装里显式开启（前端 `request(..., { etag: true })`）。
- 门禁：`NamingArchitectureTest.controllerRequestMethodsHaveFewBusinessParams`（ArchUnit）统计 `@RestController` public 方法的非注入参数，>2 即失败；`requestBodiesEndWithRequest` 保证 `@RequestBody` 类型后缀。
- 已落地的 3 处（2026-12-14）：`BatchController.submit` → `SubmitRequest`、`runs` → `RunsRequest`（GET→POST）、`PipelineController.calendar` → `CalendarRequest`（GET→POST）。

正例：

```java
@PostMapping("/calendar")
public Mono<PipelineCalendarView> calendar(
        @RequestBody(required = false)
        CalendarRequest request,
        @Parameter(hidden = true)
        Principal principal) {
    ...
}
```

反例：

```java
@GetMapping("/calendar")
public Mono<PipelineCalendarView> calendar(
        @RequestParam(required = false) String from,
        @RequestParam(required = false) String to,
        @RequestParam(required = false) String source,
        @RequestParam(required = false) String axis,
        @RequestParam(required = false) String view,
        Principal principal) {
```

## 2.3 日期参数用 LocalDate，不用 String

- **所有 HTTP 日期参数（JSON body 字段、`@RequestParam`、`@PathVariable`）一律用 `java.time.LocalDate`**，不用 String 表示 `YYYY-MM-DD`。service 层方法签名同样收 `LocalDate`，内部 SQL 绑定直接用 `java.sql.Date.valueOf(date)`，不要再各自 `LocalDate.parse`。
- **缺省语义**：`null` / 空白表示「调用方省略」，由 service 派生缺省值（如 UTC 今天 / `to-13`）；不要用空串占位。格式校验前移到请求绑定层，service 只处理合法日期。
- **错误契约统一走 `ApiDates`**：Jackson 3 反序列化器与 WebFlux 的 `String → LocalDate` 转换器都调用 `support/ApiDates`，非法日期抛 `ApiException(BATCH_KEY_INVALID)`（`date 必须是 YYYY-MM-DD: ...`）。`ErrorMapper` 沿 cause 链优先取领域异常，保证被框架包装后仍返回业务码而非通用 400。
- 前端仍传 ISO 字符串（`YYYY-MM-DD`），JSON body 与路径/查询参数都无需改动；lake-ui、mock、脚本、Airflow DAG 保持原样。
- 锁定契约的测试：`support/ApiDatesTest`（空白/合法/非法/注入串 + Jackson 反序列化器）；service 层不再重复测日期格式。

正例：

```java
public record RunsRequest(
        @Schema(description = "最多返回多少条，默认 20")
        Integer limit,
        @Schema(description = "只看该逻辑日的运行，YYYY-MM-DD")
        LocalDate date) {
}

public RunsView list(int limit, LocalDate logicalDate) { ... }
```

反例：

```java
// 别再用 String 收日期，然后在每个 service 里重复 parse + 抛错误
public RunsView list(int limit, String logicalDate) {
    LocalDate filter = parseFilterDate(logicalDate); // ← 已不允许
}
```

## 2.4 时间与时区：按 TIME_SEMANTICS.md

- **存储与计算只用 UTC**：不写 `LocalDate.now()` / `LocalDateTime.now()` / `ZoneId.systemDefault()` / `SimpleDateFormat` / `Calendar.getInstance`。要「今天」就 `LocalDate.now(ZoneOffset.UTC)`；要「展示时区今天」就 `LocalDate.now(clock.withZone(PlatformConfig.displayZone()))`。
- **JDBC 边界传无时区值**：`LocalDate` / `LocalDateTime` / `java.sql.Date`，不传 `java.sql.Timestamp` / `Instant` / `java.util.Date`（Trino JDBC 会用 JVM 默认时区把它们转成字面量，窗口整体偏 8 小时）。读时刻用 `toInstant()`，不用 `Timestamp.toString()`。
- **时区常量单一来源**：`PlatformConfig.DEFAULT_DISPLAY_ZONE`（可配 `platform.display.timezone`）→ `/api/config` 的 `display` 段 → 前端 `utils.js` 的 `displayZone`。禁止在页面/服务里再写 `+08:00`。
- 六条硬规则、边界速查表与反例见 [TIME_SEMANTICS.md](TIME_SEMANTICS.md)；门禁：`bin/test.sh -pl platform-common -Dtest=TimeSemanticsGuardTest`。

## 3. 一行一条语句

- **一行只写一条语句**：分号后直接换行，不要把两条语句挤在同一行；`for` 三段式例外。
- **`try-with-resources` 有 2 个及以上资源时必须换行**：`try (` 后换行，每个资源声明独占一行，右括号与 `{` 留在最后一个资源后。单个资源保持单行。
- 续行缩进同上（8 空格）。门禁：`config/checkstyle/formatting.xml` 的 `OneStatementPerLine` + 专用正则；正则只识别「分号后同行还有内容」的写法，已换行的资源列表不算违规。

正例：

```java
try (
        Connection conn = dataSource.getConnection();
        Statement stmt = conn.createStatement()) {
    ...
}
```

反例：

```java
try (Connection conn = dataSource.getConnection(); Statement stmt = conn.createStatement()) {
```

## 4. 方法调用的复杂参数

- **方法调用的参数里含 lambda（或明显跨行的表达式）时，每个参数独占一行**：`foo(` 后换行，参数逐行排列，右括号与 `;` 留在最后一个参数后。续行缩进同前（8 空格）。
- 单个参数本身就是 lambda 的链式调用（如 `stream.filter(x -> x > 0)`）不用拆；参数少且短、没有 lambda 的调用保持单行。
- 这条**没有门禁**：Checkstyle 没有按"参数复杂度"换行的原生规则，正则对嵌套调用和 lambda 体内的逗号误判风险高，靠 review 和 AI 遵守。

正例：

```java
store.append(
        "parallel-1",
        IntStream.range(0, 100)
                .mapToObj(index -> "a" + index)
                .toList());
```

反例：

```java
store.append("parallel-1", IntStream.range(0, 100).mapToObj(i -> "a" + i).toList());
```

## 5. 异常与错误处理

- 参数非法 → `IllegalArgumentException`，消息中文且带关键上下文（如 `PlatformConfig`：`"缺少必填配置: " + key`）。
- 运行时状态错误 → `IllegalStateException`。
- 不要：空 `catch` 吞异常。
- **对外错误码**：HTTP 入口抛出的异常最终由 `exception/ErrorMapper` 翻译成 `ApiError{code,...}`。新增对外错误时，
  先在 `ErrorCode` 里加码（域前缀 + 原因），再让领域异常实现 `CodedException`（可带 `details`），
  不要在 Controller/Service 里抛 `ResponseStatusException` 凑文案；详情与 5xx 的异常原文只进日志
  （`operatorHint`），不要写进对外 `message`/`hint`。设计见 [ARCHITECTURE.md](ARCHITECTURE.md) 决策 13。
- **Java 语言级别按模块区分**：`platform-common` / `spark-batch` / `lake-adhoc` 是 `release=17`（Spark 4.1 要求 Java 17+，record、switch 表达式、text blocks 均可用）；`lake-service` 是 `release=21`。改代码前先看所在模块的 pom。跨模块不可变值对象优先用 record（如 `JobMeta` / `QualityCheck`），不要再手写「不可变类 + Lombok getter」。

## 6. SQL 与方言约定

- 关键字大写（看 `sql/adhoc/01_daily_revenue.sql`：`SELECT ... FROM ... WHERE ... GROUP BY ...`）。
- 标识符用双引号/反引号；Trino 元数据表名带 `$` 必须双引号（`FROM iceberg.lake."silver_orders$snapshots"`）。
- `@trino-only` 标记的语句跑不了 Spark，`verify-sql` 用 `TrinoDialect` 做最小适配，不保证全量方言转换。
- DDL/写入语句只走 `platform-common` 的 `LakeTables` / `TransformSql`；MERGE 逻辑集中在 `TransformSql`（不要在 Job 里手写一次性 SQL 变体替代）。
- **表设计（主键 / 联合主键 / 不设键、业务键与粒度）按 [TABLE_DESIGN.md](TABLE_DESIGN.md)**：先判引擎（Iceberg 无真主键，状态库有真约束）再按“只追加 → 天然单列 ID → 天然元组 → 代理键”的顺序选键；写新表 DDL 前先对照该文的表清单与反例。

## 7. 输出与日志

- 批作业（CLI）：`System.out.println` / `printf("%n")`，步骤前缀 `[init]` / `[transform]` / `[ingest]`……；结果查询结束用 `.show(false)`。
- 服务层：slf4j（logback），不手写 `System.out`；日志消息中文。
- 插件/日志冲突场景已有兜底（见 README 踩过的坑），改日志依赖时看根 pom 的 comment。

## 8. 配置

- 运行配置走 `platform.*`；优先级（PlatformConfig）：`platform-defaults.properties` < `conf/platform.properties` < 调用方指定文件 < 环境变量 `LAKE_*` < `-Dplatform.*`。
- `conf/platform.properties` 与 `conf/platform.stack.properties` 是私有环境，**不入库**；样例文件在 `conf/platform.properties.example`。

## 9. 测试

- JUnit 5，测试文件 `XxxTest.java` 放 `src/test/java/com/demo/lake/<模块>/...`。
- `platform-common` 是纯单测；`spark-batch` 新增逻辑若要验真实建表/MERGE/加列，写集成测试（`IcebergLocalRoundTripTest`、`IcebergConcurrentWriteTest` 风格）。
- surefire 的 `--add-opens` 参数已统一配置在父 pom，不要自行覆盖移除。

## 10. 提交/修改前的校验纪律

引用 [AGENTS.md「修改前的校验思路」表](../AGENTS.md#6-修改前的校验思路最小可粘性)，改哪个模块跑哪条；最低要求：

- 改 `platform-common` → `bin/test.sh -pl platform-common`，且跑一轮 `bin/dev-batch.sh --job all --conf conf/platform.fixture.properties`（先跑 `fixture-source`）确认三层表仍可建。
- 改 `spark-batch` → `bin/test.sh -pl spark-batch`。
- 改 `lake-service` → `bin/test.sh -pl lake-service`（JDK 21）+ `bin/smoke.sh`；要产物用 `bin/build.sh -pl lake-service -am`。
- **单模块跑测试一律带 `-am`**：少了它，上游模块会从 `~/.m2` 取旧快照，编译报「找不到新增类」或更隐蔽地跑旧行为。`bin/test.sh` 会自动补。
- 改 SQL 口径（语义层/`TransformSql`）→ 重跑 `bin/dev-batch.sh --job all --evolve --conf conf/platform.fixture.properties` 并确认 gold/silver 结果。

## 11. AI 协作纪律（AI 助手改代码时按此做）

- 先对照 [AGENTS.md 的校验表](../AGENTS.md#6-修改前的校验思路最小可粘性)，把改了哪里、跑什么命令列出来，再动手改。
- 新增/改动的设计决策写进 [docs/ARCHITECTURE.md](ARCHITECTURE.md)，并同步补充文末「常用术语」里的新词条。
- 不扩大范围：改 `platform-common` 时顺手优化其他模块用法算扩大范围，应避免；要改反馈。
- 改 SQL/DDL 口径前确认口径变化的业务含义，必要时跑校验脚本 `verify-sql` 审查生成 SQL。
