# FreeQuantDB 契约冻结（阶段 0）

本目录用机器可校验的清单和 JSON Schema / OpenAPI 固定当前对外契约。阶段 0 不改变 Catalog v6、数据根布局或 `PROTOCOL_VERSION = 2`。

## 文件

| 文件 | 内容 |
| --- | --- |
| `versions.json` | 六套版本号：应用 `0.2.9`、Catalog schema `6`、HTTP/SDK 协议 `2`、SQLite `user_version = 2`、数据根 layout `3`、MCP stdio `2024-11-05` |
| `http-openapi.json` | 工作台 HTTP 路由、鉴权与关键响应形状 |
| `http-routes.json` | GET/POST 路由与 `/api/action/*` 清单，以及 capability 对应的后置 action |
| `schemas/health.json` | `GET /api/health` |
| `schemas/settings.json` | `GET /api/console/settings` |
| `schemas/capabilities.json` | 可选 `capabilities` 对象 |
| `schemas/stdin-protocol.json` | stdin `id\tjson` 帧、management 请求、catalog 计算请求，以及 `!` 前缀的 publication 回调帧 |
| `sdk-operations.json` | 全部 `@SdkOperation`、Python/CLI/MCP 消费者闭包、第一期必做清单、后置消费者 |
| `data-root.json` | 数据根目录、`root-id.json`、`service.lock` / `startup.lock`、SQLite 路径 |
| `errors.json` | 后置能力的 `capability_unavailable` 约定 |
| `cases.json` | 契约用例与可参数化后端名（`java-http`、`java-stdin`，预留 `rust-http`、`rust-stdin`） |

## 鉴权

- 所有者请求使用 `Authorization: Bearer <token>`。
- 浏览器先访问一次性 `/?session=<ticket>`，服务端换成 Cookie `fqdb_<port>`（`HttpOnly; SameSite=Strict`）。
- 未认证访问 `/api/*` 返回 401。每个响应带 `X-FQDB-Protocol-Version: 2`。
- JSON 请求体上限 2 MiB。

## capabilities

`GET /api/health` 与 `GET /api/console/settings` 可以包含可选对象 `capabilities`，字段包括 `easytier`、`ssh_worker`、`publication`、`upgrade`、`webtorrent`、`concat`。

- 字段缺失：客户端保持今天的行为。
- 字段存在且为 `false`：工作台隐藏对应入口，并且不再调用对应后置 action。
- 当前 Java 后端全部返回 `true`，现有页面与 action 保持可用。

后置能力若被调用，约定错误为 HTTP 501 与 `{"error":"capability_unavailable","capability":"<name>"}`。阶段 0 只文档化该约定，Java 侧暂不启用。

## stdin

无 HTTP 的内核进程从 stdin 读取一行一帧：`<id>\t<json>\n`。正数 id 走 `@SdkOperation` management 调用（`kind=management`）；负数 id 走目录日历计算。成功回复 `{"result": ...}`，失败回复 `{"error": "..."}`。

Publication 编码回调使用 `!<n>\t{"operation":"publication.codec","args":...}\n`。Python 以同一 `!<n>` 回复 `{"status": <int>, "value": ...}`。

## 校验

```bash
FQDB_AUTOSTART=0 pytest tests/test_contract_inventory.py tests/test_contract_runtime.py
```

运行时套件按后端参数化。当前仓库没有 Rust 后端，因此只对 `java-http` 与 `java-stdin` 执行；以后把同一批用例指向 Rust 适配器即可。
