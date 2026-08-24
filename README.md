# 工业遥测事件路由规则引擎服务

面向工厂运维与设备工程师的 RESTful 后端服务，接收传感器网关上报的 JSON 遥测事件，
执行规则匹配与动作路由（转发、归档、告警），支持优先级、短路/继续路由、规则草稿/发布/
归档生命周期、版本留存、动作失败异步重试与死信落库，并提供完整执行轨迹、审计日志、
告警中心与死信管理。

## 特性（阶段二：第一次业务扩写）

- 事件接入：`POST /api/v1/events`，字段校验、数值范围校验、`event_id` 幂等去重。
- 事件重放与重新路由：`POST /api/v1/events/{id}/replay`、`POST /api/v1/events/{id}/reroute`。
- 规则管理：CRUD、草稿/发布/禁用/归档生命周期、版本留存（每次变更全量快照）、导入导出、dry-run。
- 匹配引擎：设备类型 / 指标 / 阈值 / 标签组合匹配，优先级排序，短路与继续路由。
- 三类动作：`forward`（HTTP 转发 + HMAC 签名 + 熔断）、`archive`（持久化归档）、`alert`（告警收敛：阈值迟滞 + 重复抑制）。
- 异步重试 worker：失败动作进入死信队列，后台按指数退避重试，耗尽后保留可重放死信。
- 死信重放：`POST /api/v1/dead-letters/{id}/replay` 闭环。
- 审计日志：所有写操作落审计（规则/事件/死信），可回溯谁在何时改了什么。
- 告警中心与归档查询：`GET /api/v1/alerts`、`GET /api/v1/archives`。
- 持久化：SQLite 单文件（WAL、外键开启、递增迁移），表含 events / rules / rule_history / traces / dead_letters / archives / alerts / audit_log / schema_migrations。
- 健康检查：`GET /healthz`。
- Web 控制台：事件、规则、轨迹、死信、告警、归档、审计页面，真实调用 Go API。

## 快速开始

```bash
# 本地运行（监听 8080）
go run ./cmd/server -addr :8080 -db data/telemetry.db -static web

# 使用 Docker（兼容 linux/arm64 与 linux/amd64）
docker build -t telemetry-event-router .
docker run -p 8080:8080 telemetry-event-router
```

常用环境变量与参数（`-flag` 优先于环境变量）：

| 变量 / 参数 | 默认值 | 说明 |
|------------|--------|------|
| `HTTP_ADDR` / `-addr` | `:8080` | HTTP 监听地址 |
| `DB_PATH` / `-db` | `data/telemetry.db` | SQLite 文件路径 |
| `STATIC_DIR` / `-static` | `web` | 前端静态目录 |
| `SIGN_SECRET` / `-sign-secret` | 空 | 转发目标 HMAC 签名密钥 |
| `BREAKER_THRESHOLD` / `-breaker-threshold` | 5 | 熔断连续失败阈值 |
| `BREAKER_COOLDOWN` / `-breaker-cooldown` | 30s | 熔断冷却时间 |
| `ALERT_DEAD_BAND` / `-alert-dead-band` | 5m | 告警阈值迟滞窗口 |
| `ALERT_REPEAT_WINDOW` / `-alert-repeat-window` | 5m | 告警重复抑制窗口 |

前端控制台访问：<http://127.0.0.1:8080/>

## API 概览

统一前缀 `/api/v1`，JSON 请求/响应。错误统一返回：
`{"code","message","details","request_id"}`，HTTP 状态码表达语义（400/404/409/422/500/503）。

| 方法 | 路径 | 说明 |
|------|------|------|
| POST | `/events` | 上报事件（202），重复 `event_id` 返回 409 |
| GET | `/events` | 列表，支持 device_id / start / end / limit / offset |
| GET | `/events/{id}` | 单个事件 |
| POST | `/events/{id}/replay` | 事件重放 |
| POST | `/events/{id}/reroute` | 事件重新路由 |
| POST | `/rules` | 创建规则（草稿，201） |
| POST | `/rules?import=true` | 导入规则 |
| GET | `/rules` | 规则列表 |
| GET | `/rules/{id}` | 单个规则 |
| PUT | `/rules/{id}` | 更新规则（版本 +1，可带 `?reason=&by=`） |
| POST | `/rules/{id}/publish` | 发布草稿为 active |
| POST | `/rules/{id}/disable` | 禁用规则 |
| POST | `/rules/{id}/archive` | 归档规则 |
| GET | `/rules/{id}/export` | 导出规则（可移植 JSON） |
| POST | `/rules/{id}/dry-run` | 规则 dry-run（事件体） |
| GET | `/rules/{id}/history` | 规则版本历史 |
| GET | `/traces` | 轨迹，支持 event_id / rule_id / device_id / start / end |
| GET | `/dead-letters` | 死信列表 |
| POST | `/dead-letters/{id}/replay` | 死信重放 |
| GET | `/archives` | 归档记录，支持 event_id / target / 时间 |
| GET | `/alerts` | 告警中心（收敛后接受的告警） |
| GET | `/audit` | 审计日志，支持 event_type / entity_type / entity_id |
| GET | `/healthz` | 健康检查 |

## 规则与事件示例

```json
// 规则：电机温度超过 80 时归档并告警，匹配后短路
{
  "name": "电机高温归档告警",
  "priority": 1,
  "routing_mode": "short_circuit",
  "match": {"device_type": "motor", "metric": "temp", "min_value": 80},
  "actions": [
    {"type": "archive", "target": "motor-high-temp", "enabled": true},
    {"type": "alert", "target": "pager", "enabled": true, "retry_max": 3}
  ]
}
```

```json
// 事件
{
  "event_id": "ev-001",
  "source_gateway_id": "gw-01",
  "device_id": "motor-01",
  "device_type": "motor",
  "metric": "temp",
  "value": 92.5,
  "unit": "C",
  "labels": {"site": "plant-a"}
}
```

## 测试与冒烟

```bash
go test -count=1 ./...
./scripts/smoke_test.sh
```

冒烟脚本覆盖：编译启动 → `/healthz` → 创建规则并发布 → POST 事件（202）→ 重放（409）
→ 轨迹/归档/告警/审计/规则历史查询 → dry-run/导出 → 事件列表，最后 `trap EXIT` 清理。

## 目录结构

```
cmd/server           入口，装配、异步 worker 与优雅退出
internal/config      环境变量与启动参数
internal/domain      实体、值对象、领域错误、仓储接口
internal/engine      规则匹配、优先级、短路/继续、dry-run
internal/action      forward/archive/alert 执行器 + 签名/熔断/收敛
internal/service     Event/Rule/Query/DeadLetter/Audit/Alert 服务编排
internal/store/sqlite SQLite 仓储实现、迁移
internal/retry       同步重试与指数退避
internal/worker      异步重试 worker
internal/httpapi      路由、handler、中间件、错误映射
web                  前端控制台（HTML/CSS/JS）
```

依赖方向：`httpapi → service → engine/action → store`；`domain` 被各层引用，`store` 实现 `domain` 仓储接口。

## 已知缺陷（回归验收清单）

1. 转发目标的 HMAC 签名在请求头 `X-Signature` 中传递，但签名仅在引擎进程内计算，
   未提供对外分发的密钥与验签配置接口，下游若使用不同密钥将无法完成验签（签名校验
   能力已实现，但缺少密钥治理/下发闭环）。
   验收项：配置 `SIGN_SECRET` 后，下游以相同密钥验签 `X-Signature` 通过；密钥轮换流程待补充。
