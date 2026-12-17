# 安全与权限：从 demo 静态账号到生产网关 + 引擎授权

这个仓库有两层鉴权，别混为一谈：

| 层 | 管什么 | demo 默认 | 生产做法 |
|---|---|---|---|
| lake-service | REST 接口谁能调、谁能触发批作业 | HTTP Basic + 静态账号 | `mode=external`，网关注入身份头，服务校验共享密钥 |
| Trino / HMS | 引擎侧谁能读哪张表、谁能建表 | 无（本地信任） | Trino LDAP + 文件/系统访问控制；HMS 接 Ranger；表级授权对齐 |

## 1. lake-service 的两种模式

### local（默认，仅 demo）

```yaml
lake:
  security:
    mode: local
    enabled: true
    realm: lakehouse
    # 认证失败的滑动窗口（账号+IP 与 IP 任一维度）：超过上限返回 429；0 关闭
    max-auth-failures-per-window: 5
    auth-failure-window-seconds: 60
    # 可信代理（CIDR）：默认空 = 不信任任何代理，也不解析 Forwarded / X-Forwarded-For
    trusted-proxies: []
    # 接口角色允许列表：网关头里的其它值丢弃并记 auth.denied{reason=unknown-role}
    roles-allowed: [QUERY, ANALYST, AUDITOR, BATCH, OPS]
    accounts:
      - { username: viewer,   password: "{noop}viewer",   roles: [QUERY] }
      - { username: analyst,  password: "{noop}analyst",  roles: [QUERY, ANALYST] }
      - { username: operator, password: "{noop}operator", roles: [QUERY, BATCH] }
      - { username: auditor,  password: "{noop}auditor",  roles: [AUDITOR] }
      - { username: admin,    password: "{noop}admin",    roles: [BATCH, OPS] }
```

角色是接口级的：`QUERY` 可查表/跑 SQL（采样走最严档脱敏视图），`ANALYST` 额外可在采样里看 `merchant_id` 明文，
`BATCH` 才能触发作业和看 actuator 指标，审计事件列表 `QUERY` / `AUDITOR` 都能看，`AUDITOR`
才能读查询原文保险箱和采样基础表明文。健康检查、静态页面和接口文档公开，便于探针和浏览器使用。

**actuator 写操作单独授权**：`GET /actuator/**` 沿用 `BATCH`（Prometheus 用 operator 抓取），
但任何非 GET（典型是 `POST /actuator/loggers/{name}` 改日志级别）要求 `OPS` —— 只有 `admin` 账号持有。
否则 `operator` 能把 `com.demo.lake` 调到 TRACE，让 `docs/OBSERVABILITY.md` 的日志脱敏约定形同虚设。
成功的写操作写 `actuator.write` 审计事件，越权尝试写 `auth.denied{required_role=OPS}`。

**配置回显分级**：`GET /api/config` 对 QUERY 只回目录名、查询上限与作业卡片文案；
Trino JDBC URL、warehouse / HMS 摘要、连接池大小与 `batch.command-template` 属内部拓扑，
只有 BATCH/OPS 可见（`lake.security.enabled=false` 的开发模式仍全量回显）。

**控制台登录**：`POST /api/auth/login`（body `{username,password}`，成功返回 `{user,roles,mode}`）
和 `GET /api/auth/session`（带 Basic 头回显当前身份，没带只回 `authenticated=false`）是公开的，
不触发 `WWW-Authenticate` 挑战——否则控制台自己的登录页会被浏览器原生 Basic 弹框盖掉。
服务仍然**无会话**：登录后前端把凭据放进每个请求（含 SSE）的 Basic 头；「退出」只清前端凭据，
不会让服务端失效。鉴权过滤器只在「根本没带凭据」时发挑战头，口令错或过期时返回 401 但不弹框。
前端口令只保存在内存（`auth.js`），不写 `sessionStorage` / `localStorage`——那里的值对页面脚本可读，
XSS 会持久窃取；代价是刷新要重新登录。生产用 `external` 模式让网关发 HttpOnly Cookie，前端不接触口令。
`SecurityHeadersFilter` 对所有响应（含 401 / SSE / 静态页面）统一加 CSP（`default-src 'self'`、
`script-src 'self'`、`frame-ancestors 'none'`，仅 `style-src` 因 Element Plus 内联样式保留
`unsafe-inline`）、`X-Content-Type-Options: nosniff`、`Referrer-Policy: no-referrer` 与
`X-Frame-Options: DENY`，把 XSS 读到内存凭据的口子收窄。脚本一律走同源外部文件：
落地页的跳转逻辑放在 `static/entry.js`（`ApiAuthWebFilter#isPublic` 里匿名放行），
**新增页面不要写内联 `<script>`**，否则会被 `script-src 'self'` 直接拦掉——落地页曾因此卡在加载态。
`bin/smoke.sh` 会同时校验 200 与 401 两类响应都带上这套头。

**认证失败限速**：过滤器、`/api/auth/login`、`/api/auth/session` 共用一份滑动窗口计数
（默认 60 秒内 5 次），**按「账号 + IP」与「IP」两个维度，任一维度超限即 429**；成功校验只清账号桶，
IP 桶保留到窗口过期（避免拿一个合法账号登录一次就重置整个 IP 的失败计数）。
只按账号会让攻击者用随机用户名绕过，只按 IP 会让 NAT 后的正常用户互相锁死，所以两个维度都要有。
公开登录页也计入，否则会被直接绕过。
这是 demo 级的进程内内存计数，重启即清空、多实例不共享；生产应由网关或 IdP 做集中限速。

### external（生产）

网关（nginx / oauth2-proxy / API gateway）完成认证后，把身份注入头，服务只认带共享密钥的请求：

```yaml
lake:
  security:
    mode: external
    enabled: true
    shared-secret: ${LAKE_SECURITY_SHARED_SECRET:}   # 必填，不写进配置文件
    # 可信代理：只有直连方命中这里的请求才采用 Forwarded / X-Forwarded-For 里的客户端地址
    trusted-proxies: [10.0.0.0/8, 172.16.0.0/12]
    # 接口角色允许列表（默认即五角色）：网关下发的其它值丢弃并记审计
    roles-allowed: [QUERY, ANALYST, AUDITOR, BATCH, OPS]
```

```bash
export LAKE_SECURITY_SHARED_SECRET="$(openssl rand -hex 32)"
```

请求头契约：

| 头 | 含义 |
|---|---|
| `X-Auth-Shared-Secret` | 网关与服务的共享密钥；缺失（`missing-shared-secret`）或错误（`bad-shared-secret`）一律 401 |
| `X-Forwarded-User` | 用户名（也接受 oauth2-proxy 的 `X-Auth-Request-User`）；缺失 401 `missing-identity`，非空/长度 ≤64/字符集白名单 `^[A-Za-z0-9._-]{1,64}$` 不通过 401 `invalid-identity` |
| `X-Forwarded-Roles` | 逗号分隔角色，如 `QUERY,BATCH`；未知值丢弃并记 `auth.denied{reason=unknown-role}` |
| `X-Request-Id` | 全链路 traceId；缺失时服务自己生成 |
| `X-Gateway-Id` | 可选，网关实例标识，写进审计字段 `gateway` |

**fail closed**：没配 `shared-secret`、密钥不对、没有身份头，请求都会被拒绝；
错误共享密钥在 `external` 模式下同样按 IP 限速（默认 60 秒 5 次后 429），否则网关密钥可被在线爆破。
网关必须**剥离客户端自带的这些头**再注入自己的值，否则等于把授权交给调用方；
剥离清单与 nginx 示例见 [infra/gateway/README.md](../infra/gateway/README.md)。

nginx 示例：

```nginx
location / {
    proxy_pass http://lake-service:8088;
    proxy_set_header X-Auth-Shared-Secret "__SHARED_SECRET__";  # 由配置管理注入，不进代码库
    proxy_set_header X-Forwarded-User    $remote_user;
    proxy_set_header X-Forwarded-Roles   "QUERY,BATCH";          # 实际应来自 IdP 的 group claim
    proxy_set_header Authorization       "";                      # 不让客户端 Basic 冒充
}
```

> 静态 Basic 账号在 external 模式下完全不生效。审计事件里的 `actor` 用网关注入的用户名，
> 查询配额也按它分桶。

## 2. Trino：LDAP + 系统访问控制

`infra/docker-compose.security.yml` 是**生产配置模板**，不是本地启动方式
（本地没有 LDAP，启用后 Trino 起不来）：

```bash
docker compose -f infra/docker-compose.yml -f infra/docker-compose.security.yml \
  --profile security up -d trino
```

它做了三件事：

- `infra/trino/auth/config.properties` 打开 `http-server.authentication.type=PASSWORD`；
- `password-authenticator.properties` 指向 LDAPS（**必须 TLS**，别用明文 ldap://）；
- `access-control.properties` + `rules.json` 实现 catalog/schema/table 三级授权 + 列掩码：
  `etl` 可读写 `iceberg.lake`，`admin` 全部权限；分析/普通角色只能查脱敏视图，见下一节。

使用前按实际环境改 LDAP 地址、bind pattern 和 `rules.json` 的用户/角色。
更集中化的做法是 Ranger Trino 插件或 OPA，文件规则适合先跑起来、可审计的最小版本。

## 3. HMS + Iceberg 表级授权

- **HMS**：见 `infra/ranger/README.md`，安装 Ranger Hive 插件管建表/改表/删表。
- **Iceberg 数据文件**：HMS 不控制对象存储里的 Parquet 文件，需要 bucket policy / IAM
  或 Iceberg REST Catalog 的授权层。
- **对齐**：同一批用户/角色在 Ranger（HMS）、Trino 规则、对象存储三处要一致，
  否则会出现「一个层放行、另一层拒绝」的诡异现象。

## 4. 敏感列分级：视图 + 列掩码

两层同时生效，任一层单独配错都还有另一层兜底：

| 层 | 在哪 | 作用 |
|---|---|---|
| Trino 视图 | `platform-common/src/main/resources/sql/view/*.sql` | 明细表按角色给两份视图，掩码表达式写在 SQL 里；分析角色只授权视图 |
| 列掩码 | `infra/trino/auth/rules.json` 的 table rule → `columns[].mask` | 即使误给基础表 SELECT，敏感列仍返回掩码值 |

列口径（单一事实源是 `MaskingCatalog`，SQL 与 rules.json 都按它维护）：

| 列 | analyst | viewer | auditor |
|---|---|---|---|
| `user_id` | SHA-256 前 16 位 | 同左 | 明文 |
| `order_id` | 前 6 位 + `***` | 同左 | 明文 |
| `amount` | 向下分桶到 100 | 同左 | 明文 |
| `merchant_id` | 明文 | SHA-256 前 12 位 | 明文 |

- `bronze_orders` / `silver_orders` 对 analyst / viewer 只有 `GRANT_SELECT`（查视图需要），**没有 SELECT**，
  直连 `SELECT *` 会被引擎拒绝；`gold_daily_revenue` 是聚合结果，原样给 analyst。
- `*_masked` 给 analyst（merchant_id 明文），`*_restricted` 给 viewer（merchant_id 也哈希）。
  服务侧 `/api/tables/{table}/sample` 按角色自动选目标：`QUERY` → restricted，
  `QUERY,ANALYST` → masked，`AUDITOR` → 基础表明文；没带身份时走最严档。
  每次采样（成功或失败）都写 `table.sample` 审计事件，含 `access` 档位，明文读取可追溯。
  采样端点同时接受 `QUERY` / `AUDITOR`，其余 `/api/query`、`/api/tables` 仍只要 `QUERY`。
  服务 Trino 账号（`lake_service`）默认只需视图 SELECT + 基础表 GRANT_SELECT，不需要 DDL 权限；
  但 AUDITOR 档采样走的是基础表，**默认 rules.json 只给 GRANT_SELECT 会被 Trino 拒绝**。
  需要在服务里演示 AUDITOR 明文采样时，须显式给 `lake_service` 基础表 SELECT——
  这也意味着 `/api/query` 能用该账号读到明文，属于策略取舍，生产默认不开。
- `masked_reader` 是演示列掩码的角色：它能直连基础表，但四个敏感列全部返回掩码值。
- 视图由 lake-service 启动时创建，失败会按 `lake.views.*` 退避后台补建（Trino / 基础表晚就绪可自愈）；
  也可手动 `bin/init-views.sh --user etl`。安全 profile 下服务账号没有 OWNERSHIP，
  权限错误会一直重试但不成功，需由 etl / admin 先把视图建好。
- AUDITOR 看明文走单独授权（对应查询原文保险箱的 legal_hold 流程），不给 analyst 开后门。
- 审计事件落共享库 `lake_audit.events`（事实源，重启 / 多实例仍可查，带哈希链），
  本机 `logs/audit.log` 与每实例 200 条环形缓冲降级保留；
  脱敏视图失败由后台退避补建自愈，不再依赖重启或手动脚本（已从 gap 中移除）。

验证（启用 security profile 后）：

```bash
# analyst 直连基础表：拒绝
trino --server https://trino.example.com --user analyst \
  --execute 'select user_id from iceberg.lake.silver_orders limit 1'
# analyst 走视图：user_id 哈希、merchant_id 明文
trino --server https://trino.example.com --user analyst \
  --execute 'select user_id, merchant_id from iceberg.lake.silver_orders_masked limit 1'
# viewer 走受限视图：merchant_id 也变成哈希
trino --server https://trino.example.com --user viewer \
  --execute 'select merchant_id from iceberg.lake.silver_orders_restricted limit 1'
# masked_reader 直连基础表：四列都是掩码值
trino --server https://trino.example.com --user masked_reader \
  --execute 'select user_id, order_id, amount, merchant_id from iceberg.lake.silver_orders limit 1'
# auditor 走单独授权：明文
trino --server https://trino.example.com --user auditor \
  --execute 'select user_id from iceberg.lake.silver_orders limit 1'

# 服务侧采样对比：viewer / analyst / auditor 的 merchant_id 依次是哈希 / 明文 / 明文
curl -u viewer:viewer   'http://localhost:8088/api/tables/silver_orders/sample?limit=1'
curl -u analyst:analyst 'http://localhost:8088/api/tables/silver_orders/sample?limit=1'
curl -u auditor:auditor 'http://localhost:8088/api/tables/silver_orders/sample?limit=1'
```

## 5. 验证清单

```bash
# 一键安全冒烟（认证头契约 / 可信代理 / 分页 / 链校验权限）
bin/security-smoke.sh
SMOKE_SHARED_SECRET=<secret> bin/security-smoke.sh   # 服务在 external 模式时连网关契约一起验
SMOKE_SHARED_SECRET=<secret> SMOKE_TRUSTED_PROXY=1 bin/security-smoke.sh   # 服务把本机当可信代理（期望 forwarded）
SMOKE_SHARED_SECRET=<secret> SMOKE_RATE_LIMIT=1 bin/security-smoke.sh      # 额外验错密钥 5 次 → 429（放最后，锁本机出口一个窗口）

# 审计链校验（需 AUDITOR；断链退出码 4；脚本自动识别 local/external）
bin/audit-verify.sh --from 2026-12-01 --to 2026-12-16
# external 模式：直接对服务带共享密钥 + 网关注入身份头（AUDITOR）
BASE_URL=http://host:8088 AUDIT_SHARED_SECRET=<secret> AUDIT_USER=auditor \
  bin/audit-verify.sh --from 2026-12-01 --to 2026-12-16

# local 模式：角色边界
curl -u viewer:viewer -X POST http://localhost:8088/api/batch/show   # 403
curl -u operator:operator http://localhost:8088/api/batch/runs       # 200

# external 模式：无密钥 / 无身份头必须 401
curl -H 'X-Forwarded-User: alice' -H 'X-Forwarded-Roles: QUERY' \
     http://localhost:8088/api/config                              # 401
curl -H 'X-Auth-Shared-Secret: <secret>' -H 'X-Forwarded-User: alice' \
     -H 'X-Forwarded-Roles: QUERY' http://localhost:8088/api/config # 200

# Trino 授权（启用 security profile + 按 §4 的规则收紧后）
# analyst 直连基础表：拒绝（与 §4 一致；要看数据走 *_masked 视图）
trino --server https://trino.example.com --user analyst \
  --execute 'select * from iceberg.lake.silver_orders limit 1'      # 拒绝
trino --server https://trino.example.com --user analyst \
  --execute 'create table iceberg.lake.t (a int)'                  # 拒绝
```

> 上面 Trino 两条期望与 §4 对齐（旧版本 §5 把「analyst 直连基础表」写成放行，自相矛盾，已改回拒绝）。
> 引擎按人求值（`current_user`、组声明、行级过滤）依赖 POC 结论，见 [G04_DESIGN.md](gap/G04_DESIGN.md) §3.2。

审计事件 `auth.denied` 会记录 `reason`：`missing-shared-secret` / `bad-shared-secret` /
`missing-identity` / `unknown-role` / `insufficient-role` / `rate-limited`，外网扫描和凭据配错都能在
审计事件里按 reason 聚合。`bin/security-smoke.sh` 把这张 fail-closed 矩阵逐条验一遍。

## 6. 审计事件只追加（数据库层）

「审计事件改不了」是**数据库权限问题**，不是代码约定：应用账号 `lake_audit_app` 在
`lake_audit.events` 上只有 `INSERT` / `SELECT`（`UPDATE` / `DELETE` / `TRUNCATE` / `CREATE` 全部回收），
角色与授权在 [infra/postgres/audit_roles.sql](../infra/postgres/audit_roles.sql)，一条命令落地：

```bash
bin/infra.sh audit-roles             # 建角色 + 授权/回收（密码用 LAKE_AUDIT_APP_PASSWORD / LAKE_AUDIT_MAINTENANCE_PASSWORD 注入）
bin/audit-append-only-check.sh       # 以 lake_audit_app 逐项验：改历史必须被拒（不通过退出 4）
# 服务切到受限账号（生产必设 auto-ddl=false，启动不再跑 DDL）：
LAKE_AUDIT_DB_URL=jdbc:postgresql://localhost:5432/metastore LAKE_AUDIT_DB_USER=lake_audit_app \
LAKE_AUDIT_DB_PASSWORD=<secret> LAKE_AUDIT_AUTO_DDL=false bin/lake-service.sh start
```

- **只追加**：`AuditAppendOnlyGuardTest` 静态扫描 `lake-service` 的观测代码与状态库模板，禁止出现
  `UPDATE/DELETE/TRUNCATE/ALTER/DROP lake_audit.events` 与 `SELECT ... FOR UPDATE`（取链头需要 `UPDATE` 权限）。
- **链校验**：`bin/audit-verify.sh` / `GET /api/audit/verify`（AUDITOR）逐条重算 SHA-256 哈希链，
  改任意 canonical 列（`actor`/`roles`/`client_ip`/`request_id`/`outcome`/`seq`/`at_ms`）、
  `fields_json.event_id` 与列不一致、窗口内删中间行/删首条都会定位到断点，退出码 4。
  **已知盲区**：无外部锚点时，删掉整条链或链尾（窗口内找不到该链）会被报 continuous；
  以及拥有维护账号 DELETE+INSERT 的人可删前缀并伪造同库 `audit.purged` 通过校验——不要把“验链连续”理解成“删任何行必可检出”。
- **删除只有一个口子**：`--job audit-retention`（spark-batch，不进 `--job all`）用**独立维护账号**
  `lake_audit_maintenance`（`SELECT/INSERT/DELETE`，无 `UPDATE`）分批删到期且 `legal_hold=false` 的事件；
  默认 dry-run，`--execute` 必带 `--approval`；每批先写 `audit.purged` 证据行（记被删区间的 `seq`/`hash`）再删，
  `legal_hold=true` 永不删（SQL 显式过滤）。应用账号没有 `DELETE`，`DELETE` 权限只在维护账号手里。
- **不能声称防篡改**：没有外部锚点 / WORM 时，拥有超级用户的人可以把整条链重算一遍；
  最小版只能发现「库内被改」，且无法发现整条链/链尾被删或同库清理证据被伪造（见上）。
  外部锚点 / KMS 签名是 G04.7 的后半（未做）。
- **本地不得拿 `hive` 超级用户当验收**：`application.yml` 的 `state.user=hive` 能改历史，
  append-only 的验收只能是 `bin/audit-append-only-check.sh` 或 CI 里受限账号那一步。
