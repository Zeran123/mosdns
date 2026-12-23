# mosdns

功能概述、配置方式、教程等，详见: [wiki](https://irine-sistiana.gitbook.io/mosdns-wiki/)

下载预编译文件、更新日志，详见: [release](https://github.com/IrineSistiana/mosdns/releases)

docker 镜像: [docker hub](https://hub.docker.com/r/irinesistiana/mosdns)

## v5 构建和缓存

使用 Go 1.25.5 或更高版本构建。测试和发布使用 Go 1.26。运行 `mosdns start -c examples/cache.yaml` 可在本机 1053 端口试用 UDP、TCP 共享缓存。示例默认只使用有效记录。

- COOKIE 按值隔离，缓存键只保存摘要。ECS 按地址族和网络前缀隔离。重复、未知或格式错误的选项跳过缓存。
- 配置 `lazy_cache_ttl` 后，缓存满时优先淘汰过期记录。有效期内命中至少 3 次的有答案记录，在剩余时间进入最后 10%（最多 30 秒）时由查询触发后台预热。预热或过期刷新失败后，间隔 200、400 毫秒各重试一次。失败不会延长原记录的保留期。
- 启用 API 后，可在 `/metrics` 对照同一时段的计数增量。用 `mosdns_cache_fresh_hit_total` 除以 `mosdns_cache_query_total` 计算新鲜命中率。用 `mosdns_cache_refresh_total` 的 `trigger` 和 `result` 区分预热、过期刷新及成败，并对照带标签上游的 `mosdns_forward_query_total` 和 `mosdns_forward_err_total`。
- 可读取 v1 和 5.3.3 的 v2 缓存文件，写入仍为 v1。回滚到只读取 v2 的版本前，请保留原 v2 文件的副本。
