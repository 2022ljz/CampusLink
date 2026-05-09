<#
CampusLink Micro + Infra E2E Smoke Test Script

本脚本用于一键验证 CampusLink 在 micro + infra 模式下是否可以真实跑通。

它会完成以下事情：

1. 检查 Docker daemon 是否可用。
   - 如果 Docker Desktop Linux engine 没启动，会提前失败，避免后续误判。

2. 启动真实基础设施容器。
   - 使用 docker compose 启动 MySQL、Redis、Kafka、Elasticsearch、Consul。
   - 使用项目专用端口，避免和本机已有服务冲突：
     - MySQL: 13306
     - Redis: 16379
     - Kafka: 19092
     - Elasticsearch: 19200
     - Consul: 18500

3. 等待基础设施 ready。
   - 通过 TCP 检查 MySQL、Redis、Kafka。
   - 通过 HTTP 检查 Consul 和 Elasticsearch。

4. 创建 Kafka 业务 topic。
   - risk-events
   - item-events
   - trade-events
   - feed-behavior-events

5. 设置 micro + infra 运行环境变量。
   - CAMPUSLINK_RUN_MODE=micro
   - CAMPUSLINK_DATA_MODE=infra
   - 启用 Consul 注册发现、Kafka、Kafka consumer、Elasticsearch、JWT 鉴权。

6. 通过 PowerShell Job 启动 5 个 Go 服务。
   - account-service
   - market-service
   - feed-service
   - trade-service
   - gateway-service

7. 验证服务是否启动成功。
   - 检查 gateway /healthz。
   - 检查 Consul 中 campuslink.account / market / feed / trade 是否 passing。

8. 通过 gateway 执行业务主链路。
   - 注册 admin、seller、buyer。
   - seller 发布商品。
   - buyer 查询商品列表。
   - buyer 获取 Feed。
   - buyer 上报 Feed 点击行为。
   - buyer 发起报价。
   - admin 强制下架商品。
   - admin 限制用户。
   - admin 恢复用户。
   - admin 调整信用分。

9. 验证真实 infra 副作用。
   - 查询 MySQL 中 users、items、trade_orders、outbox_events、consumed_events、dead_letter_events、admin_operation_logs。
   - 查询 Redis 中 Feed 曝光、兴趣和报价限流 key。
   - 查询 Kafka topic。
   - 查询 Elasticsearch index。

10. 如果所有检查通过，输出：
    micro + infra E2E smoke passed

11. 如果失败：
    - 输出失败原因。
    - 打印 5 个服务 Job 的日志，方便定位是哪个服务启动或调用失败。

12. 脚本结束时会停止并清理所有 PowerShell Job。
    - 注意：脚本会停止 Go 服务 Job，但不会自动 docker compose down。
#>
param(
  [string]$BaseUrl = "http://127.0.0.1:8080",
  [string]$ProjectRoot = (Resolve-Path "$PSScriptRoot\..\..").Path
)

$ErrorActionPreference = "Stop"

function Wait-Http($Url, $Name, $Retries = 40) {
  for ($i = 0; $i -lt $Retries; $i++) {
    try {
      Invoke-RestMethod -Method Get -Uri $Url -TimeoutSec 2 | Out-Null
      Write-Host "$Name ready"
      return
    } catch {
      Start-Sleep -Seconds 2
    }
  }
  throw "$Name not ready: $Url"
}

function Wait-Tcp($HostName, $Port, $Name, $Retries = 60) {
  for ($i = 0; $i -lt $Retries; $i++) {
    $client = New-Object System.Net.Sockets.TcpClient
    try {
      $iar = $client.BeginConnect($HostName, $Port, $null, $null)
      if ($iar.AsyncWaitHandle.WaitOne(1000, $false)) {
        $client.EndConnect($iar)
        Write-Host "$Name ready"
        return
      }
    } catch {
    } finally {
      $client.Close()
    }
    Start-Sleep -Seconds 2
  }
  throw "$Name not ready: ${HostName}:${Port}"
}

function Post-Json($Path, $Body, $Token = "") {
  $headers = @{}
  if ($Token -ne "") {
    $headers["Authorization"] = "Bearer $Token"
  }
  for ($i = 0; $i -lt 5; $i++) {
    try {
      return Invoke-RestMethod -Method Post -Uri "$BaseUrl$Path" -ContentType "application/json" -Headers $headers -Body ($Body | ConvertTo-Json -Depth 8) -TimeoutSec 20
    } catch {
      if ($i -eq 4) {
        throw
      }
      Start-Sleep -Seconds 3
    }
  }
}

function Get-Json($Path, $Token = "") {
  $headers = @{}
  if ($Token -ne "") {
    $headers["Authorization"] = "Bearer $Token"
  }
  Invoke-RestMethod -Method Get -Uri "$BaseUrl$Path" -Headers $headers
}

Push-Location $ProjectRoot

try {
  docker info | Out-Null
} catch {
  Pop-Location
  throw "Docker daemon is not available. Start Docker Desktop Linux engine and retry. Cause: $($_.Exception.Message)"
}

$mysqlPort = "13306"
$redisPort = "16379"
$kafkaPort = "19092"
$esPort = "19200"
$consulPort = "18500"

$env:CAMPUSLINK_MYSQL_PORT = $mysqlPort
$env:CAMPUSLINK_REDIS_PORT = $redisPort
$env:CAMPUSLINK_KAFKA_PORT = $kafkaPort
$env:CAMPUSLINK_ES_PORT = $esPort
$env:CAMPUSLINK_CONSUL_PORT = $consulPort

docker compose -f deployments/docker/docker-compose.yml down --remove-orphans
docker compose -f deployments/docker/docker-compose.yml up -d
if ($LASTEXITCODE -ne 0) {
  Pop-Location
  throw "docker compose startup failed"
}

Wait-Tcp "127.0.0.1" ([int]$mysqlPort) "mysql"
Wait-Tcp "127.0.0.1" ([int]$redisPort) "redis"
Wait-Tcp "127.0.0.1" ([int]$kafkaPort) "kafka"
Wait-Http "http://127.0.0.1:$consulPort/v1/status/leader" "consul"
Wait-Http "http://127.0.0.1:$esPort" "elasticsearch"

foreach ($topic in @("risk-events", "item-events", "trade-events", "feed-behavior-events")) {
  docker exec campuslink-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic $topic --partitions 1 --replication-factor 1 | Out-Null
  if ($LASTEXITCODE -ne 0) {
    throw "failed to create kafka topic $topic"
  }
}

$env:CAMPUSLINK_RUN_MODE = "micro"
$env:CAMPUSLINK_DATA_MODE = "infra"
$env:CAMPUSLINK_REGISTRY_ENABLED = "true"
$env:CAMPUSLINK_CONSUL_ADDR = "127.0.0.1:$consulPort"
$env:CAMPUSLINK_MYSQL_DSN = "campuslink:campuslink@tcp(127.0.0.1:$mysqlPort)/campuslink?parseTime=true"
$env:CAMPUSLINK_REDIS_ADDR = "127.0.0.1:$redisPort"
$env:CAMPUSLINK_KAFKA_ADDR = "127.0.0.1:$kafkaPort"
$env:CAMPUSLINK_ES_ADDR = "http://127.0.0.1:$esPort"
$env:CAMPUSLINK_KAFKA_ENABLED = "true"
$env:CAMPUSLINK_KAFKA_CONSUMER_ENABLED = "true"
$env:CAMPUSLINK_ES_ENABLED = "true"
$env:CAMPUSLINK_AUTH_REQUIRED = "true"
$env:CAMPUSLINK_ADMIN_EMAILS = "admin@example.edu"
$env:GOCACHE = "$ProjectRoot\.gocache"

$jobs = @()
$services = @("account-service", "market-service", "feed-service", "trade-service", "gateway-service")
foreach ($svc in $services) {
  $jobs += Start-Job -Name $svc -ScriptBlock {
    param($Root, $Svc)
    Set-Location $Root
    $env:CAMPUSLINK_RUN_MODE = "micro"
    $env:CAMPUSLINK_DATA_MODE = "infra"
    $env:CAMPUSLINK_REGISTRY_ENABLED = "true"
    $env:CAMPUSLINK_CONSUL_ADDR = "127.0.0.1:18500"
    $env:CAMPUSLINK_MYSQL_DSN = "campuslink:campuslink@tcp(127.0.0.1:13306)/campuslink?parseTime=true"
    $env:CAMPUSLINK_REDIS_ADDR = "127.0.0.1:16379"
    $env:CAMPUSLINK_KAFKA_ADDR = "127.0.0.1:19092"
    $env:CAMPUSLINK_ES_ADDR = "http://127.0.0.1:19200"
    $env:CAMPUSLINK_KAFKA_ENABLED = "true"
    $env:CAMPUSLINK_KAFKA_CONSUMER_ENABLED = "true"
    $env:CAMPUSLINK_ES_ENABLED = "true"
    $env:CAMPUSLINK_AUTH_REQUIRED = "true"
    $env:CAMPUSLINK_ADMIN_EMAILS = "admin@example.edu"
    $env:GOCACHE = "$Root\.gocache"
    go run "./cmd/$Svc"
  } -ArgumentList $ProjectRoot, $svc
}

try {
  Wait-Http "$BaseUrl/healthz" "gateway"
  Wait-Http "http://127.0.0.1:$consulPort/v1/health/service/campuslink.account?passing=true" "consul account"
  Wait-Http "http://127.0.0.1:$consulPort/v1/health/service/campuslink.market?passing=true" "consul market"
  Wait-Http "http://127.0.0.1:$consulPort/v1/health/service/campuslink.feed?passing=true" "consul feed"
  Wait-Http "http://127.0.0.1:$consulPort/v1/health/service/campuslink.trade?passing=true" "consul trade"
  Start-Sleep -Seconds 8

  $admin = Post-Json "/v1/accounts/register" @{ email = "admin@example.edu"; password = "password1"; nickname = "admin"; campus_id = "campus-a" }
  $seller = Post-Json "/v1/accounts/register" @{ email = "seller@example.edu"; password = "password1"; nickname = "seller"; campus_id = "campus-a" }
  $buyer = Post-Json "/v1/accounts/register" @{ email = "buyer@example.edu"; password = "password1"; nickname = "buyer"; campus_id = "campus-a" }

  $item = Post-Json "/v1/items" @{
    sellerId = $seller.userId
    campusId = "campus-a"
    categoryId = "book"
    title = "E2E calculus book"
    description = "micro infra e2e item"
    priceCent = 3000
    tags = @("e2e", "book")
  } $seller.accessToken

  Get-Json "/v1/items?campus_id=campus-a&category_id=book" $buyer.accessToken | Out-Null
  $feed = Get-Json "/v1/feed?user_id=$($buyer.userId)&campus_id=campus-a&page_size=20" $buyer.accessToken
  if (-not $feed.items -or $feed.items.Count -eq 0) {
    throw "feed did not return the published item"
  }
  Post-Json "/v1/feed/behaviors" @{
    eventId = "e2e-feed-click-$($buyer.userId)-$($item.itemId)"
    userId = $buyer.userId
    feedItemId = $feed.items[0].feedItemId
    itemId = $item.itemId
    eventType = "click"
  } $buyer.accessToken | Out-Null
  Post-Json "/v1/trades/offers" @{
    requestId = "e2e-offer-$($buyer.userId)-$($item.itemId)"
    itemId = $item.itemId
    buyerId = $buyer.userId
    sellerId = $seller.userId
    offerPriceCent = 2800
  } $buyer.accessToken | Out-Null
  Post-Json "/v1/admin/items/$($item.itemId):force-off-shelf" @{ reason = "e2e_admin_off_shelf" } $admin.accessToken | Out-Null
  Post-Json "/v1/admin/users/$($seller.userId):restrict" @{ reason = "e2e_restrict" } $admin.accessToken | Out-Null
  Post-Json "/v1/admin/users/$($seller.userId):restore" @{ reason = "e2e_restore" } $admin.accessToken | Out-Null
  Post-Json "/v1/admin/credits:adjust" @{ userId = $buyer.userId; delta = 1; reason = "e2e_credit"; eventId = "e2e-credit-$($buyer.userId)" } $admin.accessToken | Out-Null

  Start-Sleep -Seconds 12

  docker exec campuslink-mysql mysql -ucampuslink -pcampuslink campuslink -e "SELECT COUNT(*) users FROM users; SELECT COUNT(*) items FROM items; SELECT COUNT(*) trades FROM trade_orders; SELECT status, COUNT(*) cnt FROM outbox_events GROUP BY status; SELECT COUNT(*) consumed FROM consumed_events; SELECT COUNT(*) dead_letters FROM dead_letter_events; SELECT COUNT(*) admin_logs FROM admin_operation_logs;" | Write-Host
  docker exec campuslink-redis redis-cli DBSIZE | Write-Host
  docker exec campuslink-redis redis-cli KEYS "feed:*" | Write-Host
  docker exec campuslink-redis redis-cli KEYS "rl:offer:*" | Write-Host
  docker exec campuslink-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list | Write-Host
  if ($LASTEXITCODE -ne 0) {
    throw "failed to list kafka topics"
  }
  Invoke-RestMethod -Method Get -Uri "http://127.0.0.1:$esPort/_cat/indices?v" | Write-Host

  Write-Host "micro + infra E2E smoke passed"
}
catch {
  Write-Host "micro + infra E2E failed: $($_.Exception.Message)"
  foreach ($job in $jobs) {
    Write-Host "----- service job: $($job.Name) state=$($job.State) -----"
    Receive-Job $job -Keep -ErrorAction SilentlyContinue
  }
  throw
}
finally {
  foreach ($job in $jobs) {
    Stop-Job $job -ErrorAction SilentlyContinue
    Remove-Job $job -Force -ErrorAction SilentlyContinue
  }
  Pop-Location
}
