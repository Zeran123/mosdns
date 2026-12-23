# mosdns

功能概述、配置方式、教程等，详见: [wiki](https://irine-sistiana.gitbook.io/mosdns-wiki/)

下载预编译文件、更新日志，详见: [release](https://github.com/IrineSistiana/mosdns/releases)

docker 镜像: [docker hub](https://hub.docker.com/r/irinesistiana/mosdns)

## v5 构建和缓存

使用 Go 1.25.5 或更高版本构建。测试和发布使用 Go 1.26。运行 `mosdns start -c examples/cache.yaml` 可在本机 1053 端口试用 UDP、TCP 共享缓存。示例默认只使用有效记录。

- COOKIE 按值隔离，缓存键只保存摘要。ECS 按地址族和网络前缀隔离。重复、未知或格式错误的选项跳过缓存。
- 配置 `lazy_cache_ttl` 后，缓存满时优先淘汰过期记录。有效期内命中至少 3 次的有答案记录，在剩余时间进入最后 10%（最多 30 秒）时由查询触发后台预热。后台刷新失败时保留现有答案，不重置有效期。
- 启用 API 后，可在 `/metrics` 对照同一时段的计数增量。用 `mosdns_cache_fresh_hit_total` 除以 `mosdns_cache_query_total` 计算新鲜命中率。用 `mosdns_cache_refresh_total` 的 `trigger` 和 `result` 区分预热、过期刷新及成败，并对照带标签上游的 `mosdns_forward_query_total` 和 `mosdns_forward_err_total`。
- 可读取 v1 和 5.3.3 的 v2 缓存文件，写入仍为 v1。回滚到只读取 v2 的版本前，请保留原 v2 文件的副本。

## 上游故障保护与预热

以下配置片段可放在 `plugins` 列表中。时间单位均为秒。请按实际代理端口和原有分流规则引用这两个插件。

```yaml
- tag: remote
  type: forward
  args:
    socks5: 127.0.0.1:7890
    upstreams:
      - tag: cf
        addr: https://cloudflare-dns.com/dns-query
        dial_addr: 1.1.1.1:443
        http2_read_idle_timeout: 30
        http2_ping_timeout: 5
        failure_threshold: 3
        health_check_interval: 10
        preconnect: true
- tag: remote_cache
  type: cache
  args:
    size: 4096
    lazy_cache_ttl: 86400
    stale_grace: 300
    prefetch_interval: 10
    prefetch_top_n: 16
```

### 上游

- 同一 forward 实例内代理地址、引导解析器、网卡和路由标记相同时复用 SOCKS5 拨号器。连接代理及 SOCKS5 协商共用 2 秒期限。已建立连接上的查询仍受 5 秒请求期限约束。SOCKS5 适用于 TCP、DoT 和基于 TCP 的 DoH，不适用于 UDP 和 HTTP/3。
- HTTP/2 空闲探测和等待确认默认分别为 30 秒和 5 秒，可逐个上游调整。开启 `preconnect` 时，启动后异步查询根域 NS，使用与实际查询相同的连接池和路由。默认不开启。
- 连续 3 次传输失败或 SERVFAIL 后跳过该上游。每隔 10 秒通过原路径查询根域 NS，收到 NOERROR 后恢复。前 5 秒的并发上限逐秒从 1 增至 2、4、8、16，随后使用正常上限。每个使用 SOCKS5 的上游通常最多接收 32 个并发查询。客户端取消和多上游竞速取消不计入失败。
- 只使用配置中已有的上游和回退规则。全部不可用且无可用缓存时，默认快速返回 SERVFAIL。需要隔离流量时，仍应在原规则中阻止国外域名回退到国内上游。

### 缓存

- 启用延迟缓存后，正常保留期结束的正向答案仅在上游出错或返回 SERVFAIL 时额外可用，默认宽限 300 秒。`stale_grace: -1` 可禁用。宽限不会随失败续期，也不会写入缓存文件。
- 所有缓存实例合计最多同时执行 16 个后台刷新任务，超出时跳过。失败后最多重试两次，分别随机等待 100–300 和 200–600 毫秒。上游全部不可用时停止本轮重试，该条目暂停刷新 2–5 秒。
- `prefetch_interval` 默认 0，设置正数后开启定时预取。缓存直接统计新鲜命中，可对照 `query_summary` 查看查询。命中至少 3 次的记录按热度保留前 `prefetch_top_n` 个候选，默认 16 个。定时检查临近到期的记录，沿原规则刷新。连续两个检查周期无热度则移除，不定时重放含 COOKIE、ECS 等选项的请求。
- 可在 `/metrics` 查看带标签上游的 `mosdns_forward_healthy`、`mosdns_forward_probe_total` 和 `mosdns_forward_skipped_total`。缓存刷新指标的 `trigger="scheduled"` 表示定时预取，`result="skipped"` 表示已达到并发上限。
