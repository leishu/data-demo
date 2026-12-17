# infra/gateway — 网关头契约示例（G04.1）

lake-service 的 `external` 模式只认**网关注入**的身份头（见 [docs/SECURITY.md](../../docs/SECURITY.md) §1 与
[docs/G04_DESIGN.md](../../docs/gap/G04_DESIGN.md) §3.1.3）。网关必须做三件事，缺一件就等于把授权交给调用方：

1. **剥离**：入站请求先删掉这些头，再写入自己算的值（不是「有就覆盖、没有就透传」）：
   `X-Forwarded-User`、`X-Auth-Request-User`、`X-Forwarded-Roles`、`X-Auth-Shared-Secret`、
   `X-Auth-Signature`、`X-Auth-Timestamp`、`X-Gateway-Id`、`Forwarded`、`X-Forwarded-For`。
2. **认证**：未登录请求在网关就 302 / 401，不把匿名请求转发给服务；服务侧的 401 是第二道兜底。
3. **授权声明**：按 IdP 组算出 lake 角色（`QUERY` / `ANALYST` / `AUDITOR` / `BATCH` / `OPS`）写进
   `X-Forwarded-Roles`；`OPS` / `BATCH` 不给普通组，单独命名组 + 审计告警。

服务侧还会再过一遍**角色允许列表**（`lake.security.roles-allowed`）：未知角色丢弃并记
`auth.denied{reason=unknown-role}`，不 500，也不静默当管理员。

## nginx 最小示例（剥离 + 注入）

> 依赖：`more_clear_input_headers` 需要 nginx 的 `ngx_http_headers_more_filter_module`
> （nginx-plus 自带，开源版需编译时加 `--add-module`；发行版包名通常是 `libnginx-mod-http-headers-more-filter`）。
> 如果没有该模块，就在 `location /` 里对每个入站同名头显式 `proxy_set_header <Header> "";` 覆盖为空，
> 再写入网关自己的值；绝不能把客户端同名头透传给上游。

```nginx
server {
    listen 8443 ssl;

    # 1) 剥离：所有来自客户端的同名头一律清空（nginx 的 proxy_set_header 会覆盖客户端值，
    #    但要连头都不转发就必须在入口用 more_clear_input_headers 或显式清空）
    more_clear_input_headers "X-Forwarded-User" "X-Auth-Request-User" "X-Forwarded-Roles"
                            "X-Auth-Shared-Secret" "X-Auth-Signature" "X-Auth-Timestamp"
                            "X-Gateway-Id" "Forwarded" "X-Forwarded-For";

    # 2) 认证：auth_request 走 oauth2-proxy，未登录直接 401，不转发到服务。
    #    子请求响应头必须先经 auth_request_set 保存成变量，POST 请求才能取到
    #    $upstream_http_x_auth_request_user（否则该变量在上游主请求上下文通常为空，最终 401）。
    location = /oauth2/auth {
        internal;
        proxy_pass http://oauth2-proxy:4180/oauth2/auth;
        proxy_pass_request_body off;
        proxy_set_header Content-Length "";
        proxy_set_header X-Original-URL $scheme://$http_host$request_uri;
    }

    location / {
        auth_request /oauth2/auth;
        error_page 401 = /oauth2/sign_in;
        auth_request_set $lake_user $upstream_http_x_auth_request_user;

        # 3) 授权声明：由 IdP 组映射出的角色（示例：analyst 组 → QUERY,ANALYST）
        proxy_set_header X-Auth-Shared-Secret "__LAKE_GATEWAY_SHARED_SECRET__";  # 由密钥管理注入，不进代码库
        proxy_set_header X-Forwarded-User    $lake_user;
        proxy_set_header X-Forwarded-Roles   "QUERY";            # 真实部署按 IdP group claim 计算
        proxy_set_header X-Request-Id        $request_id;
        proxy_set_header X-Gateway-Id        "gw-1";              # 写进审计的 gateway 字段
        proxy_set_header X-Forwarded-For     $proxy_add_x_forwarded_for;  # 仅当服务配了 trusted-proxies 才生效
        proxy_set_header Authorization       "";                  # 不让客户端 Basic 冒充
        proxy_pass http://lake-service:8088;
    }
}
```

部署验收（必须做，不做就等于没剥离）：

```bash
# 客户端自带身份头 + 合法密钥路径：最终 actor 必须是网关认证的用户，不是 admin
curl -H 'X-Forwarded-User: admin' -H 'X-Forwarded-Roles: OPS' https://lake.example.com/api/config
# 直连服务端口、只带假身份头（不带密钥）：必须 401 missing-shared-secret
curl -H 'X-Forwarded-User: alice' -H 'X-Forwarded-Roles: QUERY' http://lake-service:8088/api/config
```

`bin/security-smoke.sh` 会把上面这些契约逐条打成检查项（给了 `SMOKE_SHARED_SECRET` 才跑 external 段）。

## 其他可选头

| 头 | 说明 |
|---|---|
| `X-Auth-Signature` / `X-Auth-Timestamp` | 加固档（HMAC-SHA256，±60s 窗口 + 重放缓存），见 G04_DESIGN §3.1.4；最小实现暂不校验，生产合规环境打开 |
| `X-Request-Id` | 全链路 traceId；缺失时服务自己生成（`RequestIdFilter`） |
| `X-Gateway-Id` | 网关实例标识，写进审计字段 `gateway`，便于定位是哪台网关转发的请求 |
