<#
CampusLink DLQ Fault Injection Script

本脚本用于验证 CampusLink 的 Outbox 重试机制和 DLQ 死信链路是否正常工作。

它会主动制造一次 Elasticsearch 不可用的故障，让 item-events 事件处理失败，
然后观察 outbox_events 是否会按预期从 pending / retry 最终进入 dead，
并验证失败事件是否写入 dead_letter_events 表和 Kafka 的 item-events.dlq topic。

脚本会完成以下事情：

1. 接收项目根目录参数。
   - ProjectRoot：项目根目录，默认根据脚本位置自动推导。

2. 检查并启动真实基础设施。
   - 检查 Docker daemon 是否可用。
   - 使用 docker compose 启动 MySQL、Redis、Kafka、Elasticsearch、Consul。
   - 使用项目固定测试端口：
     - MySQL: 13306
     - Redis: 16379
     - Kafka: 19092
     - Elasticsearch: 19200
     - Consul: 18500

3. 等待基础设施 ready。
   - 通过 TCP 检查 MySQL、Redis、Kafka 是否可连接。
   - 通过 HTTP 检查 Consul 和 Elasticsearch 是否可访问。

4. 创建 Kafka 测试 topic。
   - item-events
   - item-events.dlq
   - item-events 是正常业务事件 topic。
   - item-events.dlq 是该 topic 对应的死信队列。

5. 启动 market-service。
   - 使用 micro + infra 模式。
   - 连接真实 MySQL、Redis、Kafka、Elasticsearch、Consul。
   - 开启 Kafka 和 ES。
   - 关闭普通 Kafka consumer，聚焦验证 market-service 内部的 outbox worker / ES handler 故障链路。

6. 准备测试数据。
   - 往 MySQL 插入一个测试 seller 用户。
   - 插入用户 profile 和信用分记录。
   - 插入一个 online 状态的测试商品。
   - 这些数据用于构造后续 ItemPublishedEvent 事件。

7. 主动制造故障。
   - 停止 campuslink-elasticsearch 容器。
   - 这样 market-service 处理 ItemPublishedEvent 时会因为 ES 不可用而失败。

8. 注入一条 outbox 事件。
   - 向 outbox_events 表插入一条 pending 状态的 item-events 事件。
   - event_type 为 ItemPublishedEvent。
   - payload 中包含测试 item_id。
   - trace_id 固定为 dlq-trace，方便排查日志。

9. 观察 Outbox 重试过程。
   - 循环查询 outbox_events 中该事件的 status、attempt_count、last_error。
   - 每轮会强制把 next_retry_at 推进到 NOW()，让重试快速发生。
   - 预期事件会经历 retry，并在超过最大重试次数后变为 dead。

10. 验证最终结果。
    - 查询 outbox_events，确认事件最终状态为 dead，attempt_count 为 5。
    - 查询 dead_letter_events，确认死信表中有该 event_id 对应记录。
    - 查询 Kafka topic，确认 item-events.dlq 存在。
    - 从 item-events.dlq 中消费一条消息，确认死信消息真的写入 Kafka DLQ。

11. 输出断言结果。
    - 如果最终状态是 dead:5，并且 dead_letter_events 至少有 1 条记录，则输出：
      DLQ fault injection passed

12. 失败时输出错误信息。
    - 如果任一步失败，会输出失败原因。
    - 同时读取 market-service 的 PowerShell Job 日志，方便定位问题。

13. 清理运行中的 PowerShell Job。
    - 脚本结束时会停止并移除 market-service Job。
    - 注意：脚本会停止 Job，但不会自动 docker compose down。
    - 脚本中主动停止了 Elasticsearch，测试结束后如需继续运行项目，需要重新启动 ES 或重新执行 compose up。

适用场景：
- 验证 Outbox retry 是否生效。
- 验证事件多次失败后是否进入 dead 状态。
- 验证 dead_letter_events 是否记录失败事件。
- 验证 Kafka topic.dlq 是否收到死信消息。
- 为面试或项目文档提供“故障注入 + 死信队列”真实验收证据。

注意：
- 这是故障注入脚本，不是普通 E2E 脚本。
- 它会故意停止 Elasticsearch。
- 正常业务 E2E 不应该产生 dead letter。
- 只有这个脚本这类异常场景，才应该看到 outbox_events 进入 dead、dead_letter_events 增加、item-events.dlq 出现消息。
#>
param(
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

function Mysql($Sql) {
  docker exec campuslink-mysql mysql -ucampuslink -pcampuslink campuslink -e $Sql
  if ($LASTEXITCODE -ne 0) {
    throw "mysql command failed"
  }
}

Push-Location $ProjectRoot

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

$eventId = "dlq-test-$([Guid]::NewGuid().ToString('N'))"
$itemId = 910001
$sellerId = 910001
$job = $null

try {
  docker info | Out-Null
  docker compose -f deployments/docker/docker-compose.yml down --remove-orphans
  docker compose -f deployments/docker/docker-compose.yml up -d
  if ($LASTEXITCODE -ne 0) {
    throw "docker compose startup failed"
  }

  Wait-Tcp "127.0.0.1" ([int]$mysqlPort) "mysql"
  Wait-Tcp "127.0.0.1" ([int]$redisPort) "redis"
  Wait-Tcp "127.0.0.1" ([int]$kafkaPort) "kafka"
  Wait-Http "http://127.0.0.1:$consulPort/v1/status/leader" "consul"
  Wait-Http "http://127.0.0.1:$esPort" "elasticsearch"

  foreach ($topic in @("item-events", "item-events.dlq")) {
    docker exec campuslink-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic $topic --partitions 1 --replication-factor 1 | Out-Null
    if ($LASTEXITCODE -ne 0) {
      throw "failed to create kafka topic $topic"
    }
  }

  $job = Start-Job -Name "market-service-dlq" -ScriptBlock {
    param($Root)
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
    $env:CAMPUSLINK_KAFKA_CONSUMER_ENABLED = "false"
    $env:CAMPUSLINK_ES_ENABLED = "true"
    $env:CAMPUSLINK_AUTH_REQUIRED = "false"
    $env:GOCACHE = "$Root\.gocache"
    go run "./cmd/market-service"
  } -ArgumentList $ProjectRoot

  Wait-Http "http://127.0.0.1:8102/healthz" "market-service"

  $seedSql = @"
INSERT INTO users (id, email, role, password_hash, nickname, campus_id, risk_status, created_at, updated_at)
VALUES ($sellerId, 'dlq-seller@example.edu', 'user', 'x', 'dlq seller', 'campus-a', 'normal', NOW(), NOW())
ON DUPLICATE KEY UPDATE updated_at = VALUES(updated_at);
INSERT INTO user_profiles (user_id, avatar_url, bio, interest_categories, created_at, updated_at)
VALUES ($sellerId, '', '', '[]', NOW(), NOW())
ON DUPLICATE KEY UPDATE updated_at = VALUES(updated_at);
INSERT INTO user_credit_scores (user_id, score, created_at, updated_at)
VALUES ($sellerId, 100, NOW(), NOW())
ON DUPLICATE KEY UPDATE updated_at = VALUES(updated_at);
INSERT INTO items (id, seller_id, campus_id, category_id, title, description, price_cent, status, version, hot_score, created_at, updated_at)
VALUES ($itemId, $sellerId, 'campus-a', 'book', 'DLQ fault item', 'forces ES index failure', 1000, 'online', 1, 0, NOW(), NOW())
ON DUPLICATE KEY UPDATE updated_at = VALUES(updated_at);
"@
  Mysql $seedSql | Write-Host

  docker stop campuslink-elasticsearch | Out-Null
  if ($LASTEXITCODE -ne 0) {
    throw "failed to stop elasticsearch"
  }
  Write-Host "elasticsearch stopped for fault injection"

  $insertOutboxSql = @"
INSERT INTO outbox_events
  (event_id, topic, event_type, biz_id, user_id, payload, trace_id, status, attempt_count, next_retry_at, created_at, updated_at)
VALUES
  ('$eventId', 'item-events', 'ItemPublishedEvent', $itemId, $sellerId, JSON_OBJECT('item_id', $itemId), 'dlq-trace', 'pending', 0, NOW(), NOW(), NOW());
"@
  Mysql $insertOutboxSql | Write-Host
  Write-Host "injected event_id=$eventId"

  for ($i = 1; $i -le 12; $i++) {
    Start-Sleep -Seconds 3
    $forceRetrySql = "UPDATE outbox_events SET next_retry_at = NOW(), locked_until = NULL WHERE event_id = '$eventId' AND status IN ('retry', 'processing'); SELECT status, attempt_count, last_error FROM outbox_events WHERE event_id = '$eventId';"
    Mysql $forceRetrySql | Write-Host
    $status = docker exec campuslink-mysql mysql -N -B -ucampuslink -pcampuslink campuslink -e "SELECT status FROM outbox_events WHERE event_id = '$eventId';"
    if ($status.Trim() -eq "dead") {
      break
    }
  }

  Write-Host "outbox final:"
  Mysql "SELECT event_id, topic, status, attempt_count, last_error FROM outbox_events WHERE event_id = '$eventId';" | Write-Host

  Write-Host "dead_letter_events:"
  Mysql "SELECT topic, consumer_group, message_key, LEFT(error, 160) AS error FROM dead_letter_events WHERE message_key = '$eventId';" | Write-Host

  Write-Host "kafka topics:"
  docker exec campuslink-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list | Write-Host

  Write-Host "item-events.dlq sample:"
  docker exec campuslink-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic item-events.dlq --from-beginning --max-messages 1 --timeout-ms 10000 | Write-Host
  if ($LASTEXITCODE -ne 0) {
    throw "failed to consume item-events.dlq"
  }

  $deadCount = docker exec campuslink-mysql mysql -N -B -ucampuslink -pcampuslink campuslink -e "SELECT COUNT(*) FROM dead_letter_events WHERE message_key = '$eventId';"
  $finalStatus = docker exec campuslink-mysql mysql -N -B -ucampuslink -pcampuslink campuslink -e "SELECT CONCAT(status, ':', attempt_count) FROM outbox_events WHERE event_id = '$eventId';"
  Write-Host "assert outbox=$($finalStatus.Trim()) dead_letter_events=$($deadCount.Trim()) dlq_topic=item-events.dlq"
  if ($finalStatus.Trim() -ne "dead:5" -or [int]$deadCount.Trim() -lt 1) {
    throw "DLQ assertion failed"
  }
  Write-Host "DLQ fault injection passed"
}
catch {
  Write-Host "DLQ fault injection failed: $($_.Exception.Message)"
  if ($job) {
    Receive-Job $job -Keep -ErrorAction SilentlyContinue
  }
  throw
}
finally {
  if ($job) {
    Stop-Job $job -ErrorAction SilentlyContinue
    Remove-Job $job -Force -ErrorAction SilentlyContinue
  }
  Pop-Location
}
