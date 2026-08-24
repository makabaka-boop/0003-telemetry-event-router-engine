# 工业遥测事件路由规则引擎服务（评测打包说明）

面向工厂运维与设备工程师的 RESTful 后端服务：接收传感器网关上报的 JSON 遥测事件，
执行规则匹配与动作路由（转发 / 归档 / 告警），支持优先级、短路/继续路由、规则生命周期
与版本留存、失败异步重试与死信落库，提供完整执行轨迹、审计日志、告警中心与死信管理，
并附带一个真实调用 Go API 的 Web 控制台（`web/`）。

## 构建镜像

```bash
chmod +x build_benzhi_docker.sh
# 默认 linux/amd64
./build_benzhi_docker.sh telemetry-event-router
# 指定其他架构
./build_benzhi_docker.sh telemetry-event-router linux/arm64
./build_benzhi_docker.sh telemetry-event-router linux/amd64
```

脚本使用 `docker buildx build --load`，并以 `-f benzhi.Dockerfile` 指定评测专用 Dockerfile
（不会覆盖或误用项目自带的 `Dockerfile`）。第二个参数可传 `linux/arm64` 或 `linux/amd64`。

## 进入容器

```bash
docker run -it telemetry-event-router:latest
```

容器基于官方 `golang:1.22`，保留完整 Go 工具链，启动后进入 bash，可自由改代码、编译、测试。

## 标准命令（项目根目录 `/app`）

```bash
go build ./...                 # 编译（全部包）
go run ./cmd/server -addr :8080 -db data/telemetry.db -static web   # 启动后端服务
go test -count=1 ./...         # 测试
go vet ./...                   # 静态检查
./scripts/smoke_test.sh        # 冒烟测试（含编译、启动、全链路 API 调用）
```

启动后健康检查：`curl http://127.0.0.1:8080/healthz`（期望 `{"status":"ok",...}`）；
Web 控制台：`http://127.0.0.1:8080/`。

## 依赖说明

- 纯 Go 项目，依赖仅 `github.com/mattn/go-sqlite3`（SQLite 驱动，依赖 CGO）。
- 镜像构建阶段已执行 `go mod download`，容器启动后离线即可编译与测试，不会出现
  `downloading ...` 字样。
- SQLite 驱动需要 C 编译器，`benzhi.Dockerfile` 已安装 `gcc` 与 `libc6-dev`。

## 常见命令参数

| 参数 | 默认值 | 说明 |
|------|--------|------|
| `-addr` | `:8080` | HTTP 监听地址 |
| `-db` | `data/telemetry.db` | SQLite 文件路径 |
| `-static` | `web` | 前端静态目录 |
| `-sign-secret` | 空 | 转发目标 HMAC 签名密钥 |
| `-breaker-threshold` | 5 | 熔断连续失败阈值 |
| `-breaker-cooldown` | 30s | 熔断冷却时间 |
| `-alert-dead-band` | 5m | 告警阈值迟滞窗口 |
| `-alert-repeat-window` | 5m | 告警重复抑制窗口 |
