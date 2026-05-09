<#
CampusLink Offer Benchmark Script

本脚本用于对 CampusLink 的报价接口进行简单并发压测。

它会完成以下事情：

1. 接收压测参数。
   - BaseUrl：gateway 地址，默认 http://127.0.0.1:8080
   - ItemId：被报价的商品 ID
   - BuyerId：买家用户 ID
   - SellerId：卖家用户 ID
   - Token：买家 JWT，用于 Authorization Bearer 鉴权
   - Requests：总请求数
   - Concurrency：并发数

2. 构造报价请求地址。
   - 请求接口为：
     POST /v1/trades/offers

3. 按指定并发数发送报价请求。
   - 使用 PowerShell Start-Job 启动并发任务。
   - 同时运行的任务数不会超过 Concurrency。
   - 每个任务都会发送一次报价请求。

4. 为每次报价生成唯一 requestId。
   - requestId 使用 Guid + 请求序号生成。
   - 用于避免幂等逻辑把不同压测请求误判成同一个请求。

5. 每个请求都会提交报价参数。
   - itemId：商品 ID
   - buyerId：买家 ID
   - sellerId：卖家 ID
   - offerPriceCent：报价金额，当前固定为 1000

6. 记录每个请求的执行结果。
   - latency_ms：请求耗时
   - status：HTTP 状态码
   - error：错误信息

7. 统计压测结果。
   - total_seconds：总耗时
   - qps：每秒请求数
   - avg_ms：平均响应时间
   - p95_ms：95 分位响应时间
   - p99_ms：99 分位响应时间
   - success：成功请求数
   - errors：失败请求数
   - rate_limited：被限流的请求数，也就是 HTTP 429 数量
   - status_counts：不同 HTTP 状态码的数量分布

8. 最终以 JSON 格式输出汇总结果。

适用场景：
- 验证 POST /v1/trades/offers 在 micro + infra 环境下是否稳定。
- 观察报价接口在一定并发下的 QPS、平均耗时、P95、P99。
- 验证 Redis 报价限流是否生效。
- 检查接口是否出现 401、403、429、500、超时等情况。

注意：
- 本脚本只压测报价接口，不会自动创建 buyer、seller 或 item。
- 执行前需要先保证 micro + infra 环境已经启动。
- 执行前需要准备有效的 ItemId、BuyerId、SellerId 和 buyer accessToken。
- 如果出现大量 429，不一定是错误，可能说明报价限流逻辑正常生效。
- 本脚本不会自动启动 MySQL、Redis、Kafka、Elasticsearch、Consul。
#>
param(
  [string]$BaseUrl = "http://127.0.0.1:8080",
  [Int64]$ItemId = 10001,
  [Int64]$BuyerId = 1002,
  [Int64]$SellerId = 1001,
  [string]$Token = "",
  [int]$Requests = 50,
  [int]$Concurrency = 10
)

$ErrorActionPreference = "Stop"

function Percentile($Values, [double]$P) {
  if ($Values.Count -eq 0) { return 0 }
  $sorted = $Values | Sort-Object
  $idx = [Math]::Ceiling(($P / 100.0) * $sorted.Count) - 1
  if ($idx -lt 0) { $idx = 0 }
  if ($idx -ge $sorted.Count) { $idx = $sorted.Count - 1 }
  return [double]$sorted[$idx]
}

$url = "$BaseUrl/v1/trades/offers"
$swTotal = [System.Diagnostics.Stopwatch]::StartNew()

$jobs = @()
$results = @()
for ($i = 1; $i -le $Requests; $i++) {
  while (@($jobs | Where-Object { $_.State -eq "Running" }).Count -ge $Concurrency) {
    $done = Wait-Job -Job $jobs -Any -Timeout 1
    if ($done) {
      $results += Receive-Job $done
      Remove-Job $done
      $jobs = @($jobs | Where-Object { $_.Id -ne $done.Id })
    }
  }
  $jobs += Start-Job -ArgumentList $url, $Token, $ItemId, $BuyerId, $SellerId, $i -ScriptBlock {
    param($Url, $Token, $ItemId, $BuyerId, $SellerId, $Index)
    $headers = @{}
    if ($Token -ne "") {
      $headers["Authorization"] = "Bearer $Token"
    }
    $body = @{
      requestId = "bench-offer-$([Guid]::NewGuid().ToString('N'))-$Index"
      itemId = $ItemId
      buyerId = $BuyerId
      sellerId = $SellerId
      offerPriceCent = 1000
    } | ConvertTo-Json -Depth 4
    $sw = [System.Diagnostics.Stopwatch]::StartNew()
    $status = 0
    $errorText = ""
    try {
      Invoke-RestMethod -Method Post -Uri $Url -ContentType "application/json" -Headers $headers -Body $body -TimeoutSec 20 | Out-Null
      $status = 200
    } catch {
      if ($_.Exception.Response -and $_.Exception.Response.StatusCode) {
        $status = [int]$_.Exception.Response.StatusCode
      } else {
        $status = -1
      }
      $errorText = $_.Exception.Message
    } finally {
      $sw.Stop()
      [pscustomobject]@{ latency_ms = $sw.Elapsed.TotalMilliseconds; status = $status; error = $errorText }
    }
  }
}
while ($jobs.Count -gt 0) {
  $done = Wait-Job -Job $jobs -Any
  $results += Receive-Job $done
  Remove-Job $done
  $jobs = @($jobs | Where-Object { $_.Id -ne $done.Id })
}

$swTotal.Stop()
$items = @($results)
$latencies = @($items | ForEach-Object { $_.latency_ms })
$success = @($items | Where-Object { $_.status -ge 200 -and $_.status -lt 300 }).Count
$rateLimited = @($items | Where-Object { $_.status -eq 429 }).Count
$errors = $items.Count - $success
$qps = if ($swTotal.Elapsed.TotalSeconds -gt 0) { $items.Count / $swTotal.Elapsed.TotalSeconds } else { 0 }

$summary = [pscustomobject]@{
  endpoint = "POST /v1/trades/offers"
  requests = $Requests
  concurrency = $Concurrency
  total_seconds = [Math]::Round($swTotal.Elapsed.TotalSeconds, 3)
  qps = [Math]::Round($qps, 2)
  avg_ms = [Math]::Round((($latencies | Measure-Object -Average).Average), 2)
  p95_ms = [Math]::Round((Percentile $latencies 95), 2)
  p99_ms = [Math]::Round((Percentile $latencies 99), 2)
  success = $success
  errors = $errors
  rate_limited = $rateLimited
  status_counts = ($items | Group-Object status | Sort-Object Name | ForEach-Object { "$($_.Name)=$($_.Count)" }) -join ", "
}

$summary | ConvertTo-Json -Depth 4
