# 工业遥测事件路由规则引擎服务 项目文档

## 1. 业务目标与真实使用者
本服务面向工厂运维人员、设备工程师、自动化集成工程师，提供统一的遥测事件接收、规则路由与执行追踪能力。目标：把传感器网关上报的海量 JSON 遥测事件，按可配置规则准确路由到下游（转发目标、归档存储、告警通知），减少无效告警噪声，提供完整可回溯的执行轨迹，帮助运维快速定位设备异常与规则配置问题。真实使用者通过 Web 控制台完成规则配置、事件/轨迹/死信查询与重放；网关程序通过 REST API 上报事件；下游系统接收转发结果与归档数据。

## 2. 核心业务闭环
（1）网关 POST 遥测事件到 /api/v1/events；（2）服务校验事件结构与字段范围，并按 event_id 幂等去重；（3）读取启用规则并按优先级排序；（4）逐条规则匹配设备类型、指标、阈值与标签；（5）命中规则后按路由模式执行动作：short_circuit 命中即停止，continue 继续匹配后续规则；（6）动作分为 forward/archive/alert，失败后按退避重试，重试耗尽写入死信；（7）每次命中与动作执行均记录轨迹；（8）运维通过规则历史、轨迹与死信接口回溯和重放。闭环可概括为“上报→校验→匹配→执行→追踪→重试/死信→查询回溯”。

## 3. 实体字段和关系
- Event（事件）：id、event_id（幂等键，唯一）、source_gateway_id、device_id、device_type、metric、value、unit、labels(JSON 对象)、occurred_at、received_at、status。
- Rule（规则）：id、name、description、priority、enabled、routing_mode、match(JSON)、actions(JSON 数组)、version、created_at、updated_at、archived_at。
- RuleHistory（版本留存）：id、rule_id、version、snapshot(JSON 完整快照)、change_reason、changed_by、created_at。
- ActionDef（规则内嵌动作定义）：type、target、timeout_ms、retry_max、retry_backoff_ms、enabled。
- Trace（执行轨迹）：id、event_id、rule_id、rule_version、matched、action_type、action_status、attempt、error_message、duration_ms、created_at。
- DeadLetter（死信）：id、trace_id、event_id、rule_id、rule_version、action_type、payload(JSON)、failure_reason、retry_count、next_retry_at、status、created_at、updated_at。
关系：Event 1—N Trace、Event 1—N DeadLetter、Rule 1—N RuleHistory、Rule 1—N ActionDef（内嵌）；Trace 与 DeadLetter 通过 trace_id 关联。

## 4. 状态流转与约束
- Event：received→validated→accepted→routed；校验失败→rejected。event_id 唯一约束保证重复提交不产生新事件。
- Rule：draft→active→disabled→archived；仅 active 参与匹配；每次创建或更新生成新 version 并留存快照。
- 动作：pending→success；失败→retrying→success；重试耗尽→failed→dead_letter；死信 replay 成功→resolved。
- 约束：device_type、metric、source_gateway_id、device_id 非空；value 必须为有限数值且处于规则/配置允许范围；labels 为对象且键值数量与长度受限；规则 match 与 action target 结构合法；同一 rule_id 下 priority 唯一；短路模式命中后停止，继续模式执行所有命中规则。

## 5. API 输入输出和错误语义
统一前缀 /api/v1，JSON 请求/响应。错误统一返回 {"code","message","details","request_id"}，HTTP 状态码表达语义：400 请求体非法、404 不存在、409 冲突（event_id 重复/版本冲突）、422 业务校验失败、500 内部错误、503 依赖不可用。
- POST /events：202 返回 {event_id,status}；GET /events 支持 device_id/start/end/limit/offset；GET /events/{id}。
- POST /rules：201；GET /rules、GET /rules/{id}、PUT /rules/{id}、POST /rules/{id}/disable、GET /rules/{id}/history。
- GET /traces：过滤 event_id/rule_id/device_id/start/end。
- GET /dead-letters、POST /dead-letters/{id}/replay。
- GET /healthz：200 {"status":"ok","version":...}。
所有写操作返回 request_id 用于日志关联；错误信息不暴露内部堆栈与存储细节。

## 6. 持久化与变更留存
SQLite 单文件，WAL 模式，外键开启，启动时执行递增迁移。表：events、rules、rule_history、traces、dead_letters、schema_migrations。索引：events(device_id,occurred_at)、traces(event_id)、traces(rule_id,created_at)、dead_letters(status,next_retry_at)、rule_history(rule_id,version)。规则每次变更写入 rule_history 全量快照，实现版本留存与回溯；事件、规则历史与轨迹均支持按时间/设备/规则查询。

## 7. 模块边界
- cmd/server：main、配置装配、启动 HTTP 与后台任务、优雅退出。
- internal/config：环境变量与启动参数。
- internal/domain：实体、值对象、领域错误与仓储接口。
- internal/httpapi：路由、handler、中间件、DTO 与错误映射。
- internal/service：EventService、RuleService、TraceService、DeadLetterService，编排业务用例。
- internal/engine：规则匹配、优先级排序、短路/继续路由、动作分发。
- internal/action：forward/archive/alert 三个动作执行器。
- internal/store/sqlite：SQLite 仓储实现、迁移、事务。
- internal/retry：重试退避与死信处理（阶段一同步重试，阶段二异步 worker）。
依赖单向：httpapi→service→engine/action→store；domain 被各层引用，store 实现 domain 仓储接口，避免反向依赖。

## 8. 关键测试
规则匹配（设备类型/指标/标签/阈值组合、优先级、短路/继续）；动作失败传播（forward 超时或 5xx 时错误写入轨迹、重试后成功或进入死信）；幂等重放（同一 event_id 重复提交只产生一条事件与轨迹链）；规则版本留存（修改后历史可查且不影响新事件）；API 校验（非法 JSON、缺字段、越界 value 返回正确错误码）；死信 replay 闭环。

## 9. 启动冒烟和验收场景
scripts/smoke_test.sh：编译并启动服务（监听 8080），轮询 /healthz 至 200；POST 合法事件期望 202；相同 event_id 重放期望 409；以 trap EXIT 清理进程与临时 SQLite 文件；任何一步失败以非零码退出。验收场景：创建规则→上报事件→命中转发/归档/告警→查询轨迹→制造转发失败→观察重试与死信→死信 replay 成功→修改规则后历史可查→前端页面完成上述操作并真实调用 API。交付需登记 1 条已知缺陷（Bug）数据并纳入回归验收清单。

## 10. 两阶段计划
阶段一（初始核心版本）：目标 1600–2200 行非测试 Go 有效代码、18–24 个生产 .go 文件。交付完整可运行闭环：健康检查、事件接入+校验+幂等、规则 CRUD+版本留存、匹配引擎、三类动作、同步重试与死信落库、轨迹与查询、基础前端控制台（事件/规则/轨迹页面，真实调用 API）。不添加未调用模块或死代码凑规模。
阶段二（第一次业务扩写）：新增真实业务能力：异步重试 worker 与指数退避、可重放死信队列、转发目标签名校验与熔断、告警收敛（阈值迟滞与重复抑制）、规则草稿/发布与导入导出、事件重放/重新路由、审计日志、告警中心与死信管理页面、规则 dry-run 与轨迹时间线。目标 2600–3800 行非测试 Go 有效代码、28–40 个生产 .go 文件，满足总体 >2000 且 <5000 行、>20 且 <50 个 .go 文件。所有新增模块均被 API、后台任务或启动路径真实调用。

代码质量与规模约束：不得用重复代码、死代码、空实现、无调用模块或无意义包装凑行数；每个生产文件、类型和函数都必须服务于文档中的真实业务路径，并由 API、业务服务、后台任务或启动流程实际使用。

## 11. 实现状态（阶段二：第一次业务扩写已完成）
- 已完成阶段二新增能力：异步重试 worker 与指数退避、可重放死信队列、转发目标 HMAC 签名校验与熔断、告警收敛（阈值迟滞 + 重复抑制）、规则草稿/发布/禁用/归档生命周期、规则导入导出、事件重放（replay）与重新路由（reroute）、审计日志、告警中心与归档查询、规则 dry-run、轨迹与执行时间线查询。
- 新增端点：`POST /events/{id}/replay`、`POST /events/{id}/reroute`、`POST /rules/{id}/publish`、`POST /rules/{id}/archive`、`GET /rules/{id}/export`、`POST /rules/{id}/dry-run`、`GET /archives`、`GET /alerts`、`GET /audit`、`POST /rules?import=true`。
- 新增持久化表：archives、alerts、audit_log；规则变更均写入 rule_history 全量快照。
- 生产 .go 文件数与非测试有效代码行数均落在阶段二目标区间（28–40 个文件、2600–3800 行有效代码）。
- 已登记 1 条已知缺陷（Bug）：转发目标签名缺少密钥治理/下发闭环，见 README「已知缺陷」与验收清单第 9 节。
- 回归命令：`gofmt`、`go mod tidy`、`go build ./...`、`go test -count=1 ./...`、`go vet ./...`、`./scripts/smoke_test.sh`。
