# CampusLink

CampusLink 是一个面向校园二手交易场景的 Go 后端项目，覆盖账号、商品、Feed 推荐、报价交易、信用风控、后台管理和事件一致性链路。项目基于 Kratos 构建，既支持本地单体内存模式快速调试，也支持 MySQL、Redis、Kafka、Elasticsearch、Consul 组成的真实微服务运行模式。

## 功能特点

- 账号系统：支持注册、登录、bcrypt 密码哈希、JWT access/refresh token。
- 权限校验：普通用户接口校验 token user_id，后台接口校验 admin role。
- 用户资料：支持资料查询与更新，包含昵称、头像 URL、简介和兴趣类目。
- 信用风控：支持信用分查询和调整、用户风险状态查询、管理员限制和恢复用户。
- 商品市场：支持商品发布、更新、查询、列表、用户下架和管理员强制下架。
- 搜索与求购：支持商品搜索、求购需求发布和基于求购需求的商品匹配。
- Feed 推荐：基于用户兴趣、曝光去重、商品热度、新鲜度等规则排序，使用 Redis 缓存兴趣与曝光。
- 交易流程：支持报价、还价、接受报价、拒绝报价、预约、双方确认、完成交易、取消交易和爽约上报。
- 幂等与限流：交易写接口使用 request_id 幂等，报价接口使用 Redis 滑动窗口限流。
- 举报处理：普通用户可创建举报，管理员可查询和处理举报。
- 后台管理：支持用户风控、信用调整、商品强制下架、交易关闭、举报处理，并记录管理员操作日志。
- 事件链路：使用 Outbox 表、Kafka、幂等消费和 DLQ 处理异步事件。
- 搜索同步：商品和求购事件可异步同步到 Elasticsearch。

## 技术栈

- Go
- Kratos HTTP/gRPC
- Protocol Buffers
- MySQL
- Redis
- Kafka
- Elasticsearch
- Consul
- Docker Compose

## 项目结构

```text
api/            Proto 接口定义和生成代码
cmd/            account、market、feed、trade、gateway 服务入口
configs/        配置文件示例
deployments/    Docker Compose、MySQL schema、验证脚本
internal/app/   应用装配、服务注册、gateway 代理装配
internal/biz/   领域模型和核心业务逻辑
internal/data/  MySQL、Redis、Kafka、Elasticsearch、内存仓储实现
internal/pkg/   auth、trace、metrics、ratelimit、rpclog 等基础组件
internal/service/ HTTP/gRPC service handler 和 proxy
```

## 运行模式

### Monolith + Memory

适合快速本地调试，不依赖 Docker。

```powershell
$env:CAMPUSLINK_RUN_MODE="monolith"
$env:CAMPUSLINK_DATA_MODE="memory"
$env:CAMPUSLINK_AUTH_REQUIRED="false"
$env:GOCACHE="$PWD\.gocache"
go run ./cmd/gateway-service
```

访问：

```text
http://127.0.0.1:8080/healthz
```

### Micro + Infra

启动真实基础设施：

```powershell
docker compose -f deployments/docker/docker-compose.yml up -d
```

基础设施默认端口：

```text
Consul:        18500
MySQL:         13306
Redis:         16379
Kafka:         19092
Elasticsearch: 19200
```

设置环境变量后分别启动服务：

```powershell
$env:CAMPUSLINK_RUN_MODE="micro"
$env:CAMPUSLINK_DATA_MODE="infra"
$env:CAMPUSLINK_REGISTRY_ENABLED="true"
$env:CAMPUSLINK_CONSUL_ADDR="127.0.0.1:18500"
$env:CAMPUSLINK_MYSQL_DSN="campuslink:campuslink@tcp(127.0.0.1:13306)/campuslink?parseTime=true"
$env:CAMPUSLINK_REDIS_ADDR="127.0.0.1:16379"
$env:CAMPUSLINK_KAFKA_ADDR="127.0.0.1:19092"
$env:CAMPUSLINK_ES_ADDR="http://127.0.0.1:19200"
$env:CAMPUSLINK_KAFKA_ENABLED="true"
$env:CAMPUSLINK_KAFKA_CONSUMER_ENABLED="true"
$env:CAMPUSLINK_ES_ENABLED="true"
$env:CAMPUSLINK_AUTH_REQUIRED="true"
$env:CAMPUSLINK_ADMIN_EMAILS="admin@example.edu"
$env:GOCACHE="$PWD\.gocache"
```

```powershell
go run ./cmd/account-service
go run ./cmd/market-service
go run ./cmd/feed-service
go run ./cmd/trade-service
go run ./cmd/gateway-service
```

## 验证

运行单元测试：

```powershell
go test ./...
```

运行 micro + infra E2E：

```powershell
.\deployments\scripts\micro_infra_e2e.ps1
```

运行压测：

```powershell
.\deployments\scripts\bench_feed.ps1
.\deployments\scripts\bench_offer.ps1
```

运行 DLQ 故障注入：

```powershell
.\deployments\scripts\dlq_fault_injection.ps1
```

## 核心链路

- 注册登录：HTTP -> gateway -> account-service -> MySQL -> JWT。
- 发布商品：seller -> market-service -> MySQL items -> outbox_events -> Kafka -> Elasticsearch。
- Feed：buyer -> feed-service -> MySQL 商品候选 -> Redis 兴趣/曝光 -> 规则排序。
- 报价交易：buyer -> Redis 限流 -> request_id 幂等 -> trade_orders / offer_records。
- 事件一致性：业务事件 -> outbox_events -> Kafka -> consumed_events -> Elasticsearch。
- 死信处理：retry 失败 -> dead -> dead_letter_events -> `{topic}.dlq`。

## 项目边界

当前仓库是后端项目，不包含前端页面或移动端客户端。项目未实现支付、聊天、物流、图片上传、退款等功能。
