# Meta Gateway · 个人维护分支

> 这是 [ZiChuanLan/meta-gateway](https://github.com/ZiChuanLan/meta-gateway) 的**个人 fork**，不是官方仓库。
> 基线是上游 **v4.8.3**（`de0edcc`），在其之上叠了 211 个自用补丁。上游的文档、Issue 与 Release 仍然以官方仓库为准。

上游是什么、怎么用、有哪些功能 —— 看[官方文档站](https://zichuanlan.github.io/meta-gateway/)。本文件只记录**这个 fork 和上游的差别**，以及部署与升级该怎么走。

---

## 这个 fork 做了什么

所有改动都在 `master` 上，按主题分在几条分支里（分支只用于保留各自的 PR 历史，部署一律用 `master`）。

### 路由与故障转移

| 提交 | 内容 |
| :--- | :--- |
| `eebff7f` | **路由级 `fallback_models`**：某个模型在上游全部耗尽（限额/下线/持续失败）时，按配置的链自动降级到备用模型，而不是直接把错误抛给下游 |
| `5378d0f` | **`fallback_from` 观测**：attempt 日志记录这次请求是从哪个模型降级过来的，命中率可在日志页直接看 |
| `a3ada51` | **降级时重新应用下游 key 白名单**：修掉"主模型被 key 授权、降级模型没被授权也能通"的越权漏洞 |

### 请求适配与预筛

| 提交 | 内容 |
| :--- | :--- |
| `17cfb48` | **按请求内容预筛渠道**：渠道级 `exclude_request_types`（`image`/`audio`/`video`/`file`/`tools`/`tool_choice`/`stream`/`response_format`）、`exclude_request_rules`（与 `payload_rules` 同一套 match 条件）、`max_request_body_bytes`。每个请求在选渠道之前评估一次，不适合的渠道直接移出候选池，不消耗重试、不影响渠道健康度（参考 uni-api 的 `exclude_request_rules` / `exclude_request_types`） |
| `17cfb48` | **请求体字段注入 `post_body_overrides`**：JSON 对象，路径 → 任意 JSON 值，每条走该渠道的请求都会注入，例如 `{"stream_options.include_usage": true}`，值可写整个对象/数组（参考 uni-api 的 `post_body_parameter_overrides`） |
| `17cfb48` | `payload_rules` 的 `value` 支持 `{"json": ...}` 原始 JSON 形式，可整段写入对象/数组；顺带修掉数值比较类型不一致时的 panic |
| `7754625` | **按模型的超时策略 `timeout_policy`**：渠道级 JSON，`{"default":{...},"models":{"claude-opus-*":{...}}}`，每项可写 `first_byte_seconds`（流式首字，默认 30s）、`idle_seconds`（流式两段间隔，默认 120s）、`total_seconds`（非流式预算，覆盖 `non_stream_timeout_seconds`）；通配匹配、最长模式优先，未写字段逐层继承（参考 uni-api 的 `timeout_policy`） |
| `7754625` | **上下文窗口感知路由**：按请求体估算 prompt + max output tokens，若超过目标模型元数据里声明的 `ContextWindow`，就在花掉一次尝试之前跳过该 member，交给现有的 `fallback_models` / 路由兜底落到窗口更大的模型；不消耗重试次数。元数据没写窗口（=0）时不拦（参考 LiteLLM 的 `context_window_fallbacks`、Claude Code Router 的 `longContext`） |

### 路由与计费

| 提交 | 内容 |
| :--- | :--- |
| v4.137.0 | **管理台「试运行」错误文本按字符截断（不再把中文错误切出非法 UTF-8）**：`writeTryChatError` 用 `message[:300]` 按**字节**截断上游错误，中文/emoji 很容易在 300 字节处被腰斩，JSON 编码后尾部变成 `\ufffd`（界面显示 `�`）。改用同包已有的 `truncateUTF8Prefix(message, 300)` 按 rune 边界截断。测试：`internal/httpapi/try_error_truncation_test.go`（`错误: ` + 30×`无可用渠道` 共 458 字节，未修时尾部出现 U+FFFD，修后仍是合法 UTF-8 且保留 `…`；短消息原样返回） |
| v4.136.0 | **被跳过的候选不再消耗重试预算（模型黑名单 / 提示词守卫排除渠道的 skip 补回 attempt--）**：主循环里 capability gate、重复已试成员、上下文窗口、模型冷却等 skip 分支都写了 `attempt--`（不计为一次重试），但模型黑名单（`IsModelBlocked`）和提示词守卫排除渠道（`guardExcludeChannel`）两个分支只有 `continue`。生产实测：request `0f8ffeb71f9d/43y9sIEMOj-000676`（12-21 02:03）只有 4 个 attempt 真的打了上游（3 次 429 + 第 10 次成功），中间 6 个 attempt（4–9）在 decision_snapshots 里有快照、在 proxy_logs 里却一行没有——全是这两个静默跳过分支，且它刚好用掉第 10 个（最后一个允许的）attempt 才成功，再多一个黑名单变体就会 503。改动：两个分支各补 `attempt--`，让「没发出去的请求」不吃重试次数。测试：`internal/proxy/skip_budget_test.go`（retryTimes=0 下模型黑名单跳过、守卫排除渠道跳过都仍能打到健康渠道；未修时分别报 503 model blacklisted 与 no eligible channel） |
| v4.135.0 | **重启后恢复已学到的输出上限（learned/manual max_output_tokens 重新参与预夹紧）**：v4.104.0 已能把上游 400 `max_tokens exceeds model's maximum output tokens (393216)` 解析出来并持久化到 `model_capabilities.max_output_tokens`（source=learned），但真正做预夹紧的 `maxOutputTokensFor` 只读进程内存 map，没有任何代码在启动后/未命中时把 DB 里的上限读回来。生产实测：`workbuddy-cn-deepseek-v4.1-flash` 在 2026-12-21T11:38Z 学到 393216 并写进能力表，之后几十次部署重启（v4.105→v4.134）每次把内存 map 清空，再发一次 1,048,576 max_tokens 又要重吃一次 400 + 7 次轮询尝试；operator 手动填的 `max_output_tokens` 也从未参与夹紧、只在表里展示。改动：`maxOutputTokensFor` 内存未命中时调用 `hydrateMaxOutputTokens`，经 `cachedCapability` 读回 `source=learned` 或 `source=manual` 且 `max_output_tokens>0` 的行并回填内存 map；`catalog` 来源的数值仍只做展示、不用于静默截断（第三方元数据不是与上游的约定）。顺带把夹紧日志改为中性文案 `clamped max output tokens to limit`。测试：`internal/proxy/max_output_tokens_hydrate_test.go`（清空内存模拟重启后 learned 393216 仍夹到位；manual 8192 生效；catalog 不夹） |
| v4.134.0 | **失败重试的等待时间计入 total_ms（total_ms 回到真正的客户端可见耗时）**：故障转移时只有最后一次尝试的成功日志行会被回写 `total_ms`，而它只算“本次尝试延迟 + 交付时间”，此前失败尝试的等待（125s 524、180s transport 超时）完全没算进去。生产实测：request 的 attempt1=502、attempt2=180s 超时、attempt3=200 耗时 114683ms（另一次 180s+27s 只记了 26903ms）——客户端实际等了 207s，日志却读 27s，p95/总耗时分位图把整段故障转移惩罚藏了起来。改动：`AttemptMeta` 新增 `PriorElapsedMs`（每次尝试开始时按整条请求的步行起点算已等待时长），`Request` 新增内部字段 `priorElapsedMs` 让 fallback_models 重放继承前一段耗时；`availability_delivery.go` 回写 `total_ms = 本次尝试耗时 + PriorElapsedMs`，而 tokens_per_second 的生成窗口仍锚定本次尝试耗时（等失败候选的时间里没有产出 token，不能拿来摊薄吞吐）。未配置 fallback 时行为不变（PriorElapsedMs=0）。测试：`internal/proxy/prior_elapsed_test.go`（转移后 meta 带上前一次尝试的等待）、`internal/httpapi/availability_delivery_test.go` 新增 `TestObservedDeliveryTotalMsIncludesFailoverWait`（转移 125s → total_ms≥127000；直连不掺）。 |
| v4.133.0 | **慢超时冷却不再被一次成功清零（慢传输/慢网关超时连击跨成功保留 30 分钟）**：v4.129/v4.131 给“已烧掉 30s+ 的慢超时”加了首个即冷却 + 连击翻倍（30m 封顶），但成功路径会调用 `resetTransportFails` / `resetGatewayTimeoutFails` 把连击清零。生产实测：渠道 33 成员 1370 一天 24 次 180s transport 超时，成串出现（14:13/14:16/14:20/14:23 UTC），中间夹着 200 成功；渠道 32 成员 1367 的 125s 524 也成串（21:08/21:11/21:15、21:24/21:27/21:30），中间同样有 200——每次成功都把升级后的冷却打回 30s 基础值，同一成员被反复选中、客户端反复白等整个超时窗口。现在慢超时连击独立记账（`slowTransportFails` + `slowTransportLast`、`gatewayTimeoutLast`，受 `slowTimeoutFailureWindow = 30m` 约束）：成功请求走 `relaxSlowTransportStreak` / `relaxGatewayTimeoutStreak`，窗口内保留连击、超窗才丢弃；普通快速 transport 失败的“首击豁免 + 成功清零”语义不变；手动清健康（`ClearMemberRuntime`）仍用 `resetSlowTransportFails` / `resetGatewayTimeoutFails` 彻底清零；地图超过 256 条时顺手清过期项。测试：`internal/proxy/slow_timeout_streak_test.go`（慢传输/慢网关连击跨成功升级、无成功也会随窗口过期、手动清健康清零、过期清扫、零 base 不变）。 |
| v4.132.0 | **上游账户级错误（403 额度不足等）首次命中整渠道冷却时，主动发一条告警通知**：`recordAccountError` 会把渠道所有 route_member 一起冷却 30 分钟起步（`accountErrorPenalty` 连击翻倍至 24h），但此前没有任何对外信号——渠道探针仍返回 OK（探针不走同一份额度），告警规则里也只有 request_fail_rate / channel_error / channel_availability / model_change_*，没有 account_error 指标。生产实测渠道 33 在 2026-12-22 一天内四次返回 403 `account_error`（15:59:07 / 19:05:41 / 20:09:11 / 21:00:33，`insufficient_user_quota`），每次冷却全渠道 65 个成员 30 分钟，除了翻 proxy_logs 之外没有任何人知道。现在 `recordAccountError` 末尾调用 `alertAccountErrorOnce`：仅当 `accountErrorStreak(channelID) == 1`（一段连续账户错误的第一下）时通过 webhook notifier 发 `SendAlert(AlertWarning, "上游账号告警", ...)`，内容含渠道号与名称、冷却时长、触发模型（提示检查上游余额/订阅额度，成功请求后自动恢复）；连击升级的后续失败保持安静，成功请求经 `resetAccountErrorFails` 清零后再次出问题会重新告警。未配置 notifier 或非首次命中直接返回，不影响主流程。测试：`internal/proxy/account_error_alert_test.go` 的 `TestAccountErrorAlertsOncePerStreak`（首次 403 → 1 条告警且文案含账户级错误/模型/冷却；同连击第二次 → 仍只有 1 条；中间一次成功清零后再次 403 → 第 2 条告警）。 |
| v4.131.0 | **慢网关超时（524/522/504，耗时 ≥30s）首次命中即冷却并按连击升级（30s→…→30m 封顶）**：`isGatewayTimeoutStatus` 分支（`result.Err == nil` 的 504/522/524）原来只拿 `retryAfterCooldown` 的默认基础冷却走 `recordMemberFailure`，既不算慢超时、也不进任何升级逻辑。生产 `proxy_logs` 全量：524 共 90 次、平均 latency **125.4 秒**（最长 126059ms），522 4 次（平均 5.1 秒）；渠道 11 成员 1343 一个人 50 次、1344 14 次，渠道 32 成员 1367 11 次，渠道 9 成员 1387 5 次——1387 在 10:50/10:56/11:13/11:25/11:32 连撞五次，1367 在 12:29/14:05/16:05/19:32 反复命中，基础冷却一过路由又把它捡回来，每次让客户端白等 125 秒再 failover。现在新增 `isSlowGatewayTimeoutResult`（`Err == nil` 且 `isGatewayTimeoutStatus` 且 `LatencyMs >= 30s`，复用 `slowTransportThreshold`），命中慢网关超时用 `slowGatewayTimeoutPenalty`：首次即基础冷却（没有首次免责，等待窗口已经付过了）、连续慢超时 base→2x→…→30 分钟封顶（`gatewayTimeoutMaxCooldown`），成功转发（`resetGatewayTimeoutFails`）或 `ClearMemberRuntime` 清连击；耗时 <30s 的快速网关超时保持原有 `retryAfterCooldown` 行为。冷却只作用于命中的成员（同渠道其他模型可能正常，不整渠道停），日志新增 `proxy: slow gateway timeout, cooling member=… for … (status=…, latency_ms=…, request_id=…)`。测试：`internal/proxy/slow_gateway_timeout_test.go` 的 `TestSlowGatewayTimeoutCoolsOnFirstHit`（首次 524 即冷却、到期后再次 524 窗口翻倍）、`TestSlowGatewayTimeoutPenaltyEscalatesAndResets`（阶梯到 30m 封顶 / 成功后重置 / 零 base 无操作）、`TestIsSlowGatewayTimeoutResult`（9 例边界：nil、transport error、5s/29999ms/30000ms/125209ms、504/522、非超时状态）。 |
| v4.130.0 | **模型级失败连击改为 30 分钟滑动窗口：一次成功不再把升级打回 30s 起步**：模型级冷却（member×model）本来有 30s→1m→…→30m 升级，但连击 `modelScopedFails` 会在该 pair 任意一次成功时被 `clearModelCooldown` 清空——生产渠道 33 成员 1370 × `deepseek-v4.1-flash` 是「时好时坏」：24h 内 65 次 `stream_error_frame`（`No available channel for model … under group Rice (retry)`，平均每次白等 36.6s、最长 124s），64 个间隔里 51 个 <10 分钟、34 个 <3 分钟，可绝大多数请求仍是 200，于是连击几乎永远是 1、冷却永远是 30s。按 24h 时间线回放：现行规则 65 次里只挡掉 1 次（≈33s），改 30 分钟窗口后可挡掉 28 次（≈1071s 等待/天，约 18 分钟）。实现：新增 `modelScopedFailureWindow=30m` 与 `modelScopedLastFailure` 时间戳表，`modelScopedPenalty` 只在距离上次失败超过窗口时重置连击，否则继续累加并按 2 倍升级到 30m 封顶；成功转发改为 `releaseModelCooldown`（只解除当前冷却、保留连击等它自然过期），`clearModelCooldown` / `ClearModelCooldown`（DELETE 接口）/ `clearMemberModelCooldowns` 仍彻底清空连击与时间戳；map>256 的清扫同时检查时间戳与活动冷却。测试：`internal/proxy/model_scoped_escalation_test.go` 的 `TestModelScopedPenaltyEscalatesAndResets` 扩展为覆盖「成功保留连击、窗口内再失败仍升级到 30m、静默超过窗口回 base、显式清除立即回 base、成员级清空」，原有 `TestModelScopedCooldownEscalatesAcrossRepeatedOutages` 与 `TestClearModelCooldownReleasesOnePairOnly` 保持通过。 |
| v4.129.0 | **慢超时 transport 失败不再享受「首次免责」，按连续超时升级冷却**：`transport` 失败原本一律走 jitter 豁免（同成员连续失败第 1 次不冷却、第 2 次才冷却基础 30s），本意是容忍毫秒级连接抖动；但生产上这类失败几乎全是 60–180s 的 `http2: timeout awaiting response headers`（7 天样本：28 次 ≥30s 超时 vs 1 次 134ms 拒绝）。渠道 33 的成员 1370（`deepseek-v4.1-flash`）24h 内 25 次 180s 超时后，下一条请求 4–6 秒后又挑中它再等 180s（04:23/04:27/04:31、10:27/10:30/10:34、14:13/14:17/14:20/14:24、17:02/17:05 都是一串串的），30s 基础冷却一过又继续撞。现在新增 `slowTransportThreshold=30s`：耗时 ≥30s 的 transport 失败跳过首次免责、第一次就冷却，且连续慢超时按 base→2x→…→30 分钟升级（`slowTransportMaxCooldown`，与模型级冷却封顶一致），成员成功转发一次或运维清空成员运行时状态即重置连击；毫秒级快速失败仍保持首次免责不变。日志新增 `proxy: slow transport failure, cooling member=… for … (latency_ms=…, request_id=…)`。测试：`internal/proxy/slow_transport_test.go` 的 `TestSlowTransportTimeoutCoolsOnFirstHit`（180s 超时首次即冷却、到期后再超时窗口翻倍到 2m）、`TestSlowTransportPenaltyEscalatesAndFastPathStaysExempt`（快速失败仍 0→base、慢超时 1m→2m→…→30m 封顶、成功后归零）、`TestIsSlowTransportResult`（nil/134ms/29999ms/30000ms/180s/无 latency 6 例）。 |
| v4.128.0 | **告警重复抑制的两个漏洞补齐**：v4.127.0 的子集去重带来/暴露了两个静默窗口——(1) 规则恢复（例如全部受影响渠道恢复）后 `lastRepeatKey` 残留旧集合，之后只有旧集合里的某个渠道再次故障会被子集规则判成「未变」，要等满 `repeat_after_seconds`（默认 86400s）才通知；现在条件不再成立时同步清掉 `lastRepeatKey`，恢复后的新故障按新事件立即通知（仍受 cooldown 约束）。(2) 投递失败（webhook/Telegram 短暂不可用）的事件仍然记了 `lastRepeatKey` 并占用了重复窗口，导致告警永久丢失——生产 `alert_events` id 113（2026-12-21 01:16，`delivered=0 delivery_failed`）就是这样；现在只有送达成功（或无 notifier 时）才更新 `lastRepeatKey`，失败则清空基线，下一个 cooldown 周期重试投递，重启恢复也只认 `delivered=1` 的事件。测试：`internal/alerts/v441_test.go` 的 `TestUndeliveredAlertRetriesAfterCooldown`（失败→31 分钟后重试成功→再下一次同内容静默）与 `TestRecoveredAlertStartsFreshRepeatWindow`（故障→恢复清基线→再次故障重新通知）。 |
| v4.127.0 | **告警重复抑制：渠道集合变小时不再误判为新告警**：生产 2026-12-22 渠道 46（SoulRouter）持续 `upstream_unauthorized`，渠道 42 间歇抖动；每次 42 进入/离开失败集合，`channel_error` / `channel_availability` 的 repeatKey 就从 `{46}` 变成 `{42,46}` 再变回 `{46}`，于是 `repeat_after_seconds=86400` 形同虚设——46 在 13:53/14:54 和 14:09/15:10 被按 30/60 分钟冷却反复通知（事件 140→141、137→142 就是 42 恢复把 46 又推了一遍）。本次新增 `repeatKeyUnchanged(metric, lastKey, repeatKey)`：对渠道集合型指标（`channel_error`、`channel_availability`、`model_change_removed`、`model_change_routes`）当本次 key 是上次 key 的子集（只有渠道恢复/移出、没有新增受影响渠道）时视作内容未变，进入 `repeat_after_seconds` 静默；出现任何新渠道仍立即通知。测试：`internal/alerts/v440_test.go` 的 `TestChannelErrorRecoveryDoesNotRePageKnownChannel`（{46}→{42,46} 触发、42 恢复后 {46} 静默、新渠道 43 再次触发）与 `TestRepeatKeyUnchanged`（9 个用例覆盖消息型/集合型/空值）。 |
| v4.126.0 | **模型级冷却连击可见 + 可按 (member, model) 单条清除**：v4.125.0 把模型级冷却做成连击升级（最高 30 分钟）后，运营侧只能在 `/admin/model-cooldowns` 看到 `member_id / model / until / remaining_seconds`——看不到这条冷却已经连败几次（30s 瞬时抖动 vs streak 6 的持续分组缺口，处理方式完全不同），也没有单条释放手段：上游映射修好后要么等最多 30 分钟，要么调 `/admin/route-members/{id}/clear-health` 把该成员所有模型的冷却一起清掉。本次给 `ModelCooldownSnapshot` 增加 `streak`（`modelScopedFails` 里的连败数），新增 `Service.ClearModelCooldown(memberID, model)` 同时清该对的冷却与连击（模型名做同样的规范化、不影响同成员其他模型），并挂上新接口 `DELETE /admin/model-cooldowns?member_id=&model=`（校验 `member_id` 为正整数、`model` 必填，返回 `{"ok":true,"cleared":bool}`，未接线 clearer 时也返回 200+cleared:false）。测试：`model_scoped_escalation_test.go` 校验每次连败后快照 `streak` 为 1/2/3 并新增 `TestClearModelCooldownReleasesOnePairOnly`（清后回基础冷却、同成员其他模型与同模型其他成员互不影响、非法入参返回 false）；`model_cooldowns_test.go` 新增 `TestDeleteModelCooldown`（成功/无冷却/5 种坏参数 400/无 clearer 不 500）。docsgen 重新生成 `admin-api.md`。 |
| v4.125.0 | **模型级冷却改为连击升级（base → 2x → 4x … 封顶 30 分钟）**：v4.121.0 之后 `stream_error_frame` 里的「No available channel for model X under group Y」确实只冷却 `(member, model)` 了，但冷却时长仍是固定的基础值（生产是 30 秒）。生产日志里 `proxy: model-scoped failure, cooling member=1370 model=deepseek-v4.1-flash for 30s` 每隔几十秒就出现一次 —— 渠道 33 × `deepseek-v4.1-flash` 这种分组级缺口持续了好几天，30 秒窗口一到路由又把这一对捡回来，每条新请求都要先白打一次上游、拿到错误帧再 failover（同一分钟里还有两条并发都撞上）。本次给模型级冷却加连击计数：`modelScopedPenalty` 按 `(member, model)` 记连败次数，第 1 次仍是基础冷却，之后每次翻倍（30s→1m→2m→4m→8m→16m→30m 封顶）；该对成功转发一次（`clearModelCooldown`）或运维清空成员运行时状态（`clearMemberModelCooldowns`）都会重置连击；连击表超过 256 项时顺手清掉没有活跃冷却的旧条目，避免无界增长。测试：新增 `internal/proxy/model_scoped_escalation_test.go`（集成：1m→2m→4m 三次连败的 `Until` 逐次验证，失败都 failover 到低优先成员且仅 2 次调用/请求；单测：30s 起步翻倍到 30m 封顶、不同模型互不干扰、成功与清空成员后回到基础值）。 |
| v4.124.0 | **全仓「失败请求」定义收口成一个谓词，告警失败率与会话错误数和日志页对齐**：以前至少有 5 套「算不算失败」的写法 —— 日志页/`FailedOnly` 用 `status >= 400 OR completion_outcome = 'failed'`，而 `FailRate`（喂 `request_fail_rate` 告警规则）、`TopFailingChannels`、`TopFailBriefs` 和会话列表的 `error_count` 还在用旧的 `status >= 400 OR error_brief <> ''`。生产上已经有 3 条 `status < 400 AND completion_outcome='failed' AND error_brief=''` 的投递（200 后断流但没留 brief），日志页标 Failed、会话错误数却不算，失败率告警也会漏。本次新增共享常量/函数 `failedDeliveryPredicate(prefix)` 并让 `FailRate`、`TopFailingChannels`、`TopFailBriefs`、`FailedOnly`（等价改写）和 `ListSessions` 的 `error_count` 全部走它，400/422 与 canceled/pending 的排除仍由调用方叠加（行为不变）。测试：新增 `internal/store/failed_definition_test.go`（8 条样本：ok / 200-failed-空 brief / 200-failed-有 brief / 502 / 400 / 422 / 499-canceled / 200-canceled → `FailRate` 6/3、`TopFailingChannels` 77:2 + 78:1、`TopFailBriefs` HTTP 200:1 + stream_error_frame:1 + HTTP 502:1、会话 `error_count=3`）。 |
| v4.123.0 | **移植上游 #16：站点公告不再轮询没有连接的站点（并按站点可静音/恢复）**：上游 `fix(sitenews): stop polling sites without connections (#16)` 一直没进本 fork。生产实测 44 个站点里 12 个已经没有任何渠道（`channels.site_id` 无行），但公告轮询仍每轮去读它们的公告板，且这些站点的 105 条旧公告还留在控制台公告流里（占 279 条的 38%）；站点被删除后公告也不会跟着清。移植内容：迁移 171（原 145 改号，避免与本 fork 的 `145_route_fallback_models.sql` 撞号）给 `sites` 加 `site_news_enabled`（默认 1，并回填：非 `external-checkin` 且无渠道的站点置 0，顺手清掉孤儿公告）；`SiteStore` 的投影/扫描补列并新增 `SetSiteNewsEnabled`（独立方法，避免站点表单保存时把它写回默认）；`ChannelStore.Create/Delete` 在同一事务里处理「站点有渠道→恢复轮询」「删掉最后一个渠道→自动静音」；`SiteProbe`/`Exchange` 的站点查询同步补列；`sitenews.Service` 用 `boardSites()` 把站点分成「轮询中 / 已静音」并新增 `SetSiteEnabled`；新接口 `PUT /admin/site-news/sites/{siteId}`（`{"enabled":bool}`）；控制台公告面板加静音/恢复按钮与已静音站点列表。测试：上游的 `internal/store/site_news_test.go`、`internal/sitenews/site_news_enabled_test.go`、`internal/httpapi/site_news_test.go` 及 `SiteNewsPanel.test.tsx` 全部通过（前端 103 文件 642 例），docsgen 重新生成 `admin-api.md`/`database-schema.md`，迁移数 172→173。 |
| v4.122.0 | **用量统计的失败口径和日志页对齐：200 之后断流/错误帧不再算成功**：`usage_records` 以前只存 HTTP 状态码，于是一条「先回 200、再在流中途断掉或收到上游错误帧」的请求在日志页已经标 Failed（`completion_outcome='failed'`，`error_brief=stream_interrupted/stream_error_frame`），但仪表盘的用量摘要还把它算进 `ok_count`、日序列和 Top 模型也永远不计失败 → 成功率虚高、两个页面对不上。本次：迁移 170 给 `usage_records` 加 `completion_outcome`（默认 `''`）并按 `request_id` 从最终那条 `proxy_logs`（`merged_into IS NULL`）回填；`writeObservedUpstreamResult` 在结局判定为 `failed` 时把结局镜像到计量行（成功行不写，零额外写入）；`SummaryRange` 的 `ok_count` 排除 `failed`、`server_error_count` 纳入 2xx 失败（仍保持 4 桶划分不变）；`Series` 与 `TopModels` 的 failed 条件改为 `status >= 400 OR completion_outcome = 'failed'`（客户端取消 `canceled` 不算失败，与日志页 `isFailedLog` 一致）。测试：新增 `internal/store/usage_outcome_test.go`（6 条样本：ok/4xx/5xx/302/200-failed/200-canceled → 摘要 2/1/2/1、序列 6 请求 3 失败、Top 模型 gpt-b 失败 1）与 `TestObservedDeliveryMirrorsFailedOutcomeOntoUsageRecord`（断流 200 → 计量行 `failed`，完整 200 → 仍为 `''`）；迁移数 171→172，docsgen 更新 `docs/reference/database-schema.md`。 |
| v4.121.0 | **200 SSE 首帧错误帧里的「模型不可用」只冷却该 (成员, 模型) 对，不再把整个渠道/成员一起打冷却**：生产排查发现渠道 33 的 `deepseek-v4.1-flash-1214` 频繁 502，`error_detail` 为 `stream opened with an error frame: ... No available channel for model deepseek-v4.1-flash-1214 under group Rice (retry)` —— 上游用 200 + 首帧错误帧表达「这个分组下没有该模型的可用渠道」，属于**模型级**不可用（只影响这一条模型映射），但 `proxy_forward.go` 的 model-scoped 分支判定是 `result.Err == nil && isModelScopedUnavailable(...)`；首帧错误帧路径会把 `result.Err` 设成 `proxy: stream opened with an error frame: ...`，于是判定被跳过，落到整成员/整渠道冷却（同渠道其它模型一起被晾 1 分钟）。本次把首帧错误帧文本（`streamErrorFrameMessage`）也喂给 `isModelScopedUnavailable`，命中后只记 `(member, model)` 冷却；并且同一 key 不再对模型级拒绝做无意义的同 key 重试（分组级缺口重试同一 key 不会自愈），直接走下一个 key / 下一个候选。测试：新增 `internal/proxy/stream_error_model_scoped_test.go`（200 首帧错误帧 → 命中成员不整体冷却、`isModelCooling(high, "model")` 为 true、低优先成员不受影响、2 次调用即成功）；`proxy_test.go` 的 `TestRequestShapedClientErrorWinsOverTrailing5xx` 相应改为 2 次调用（不再白烧同 key 重试）。 |
| v4.120.0 | **2xx 失败投递再补一刀：展开日志有原因、控制台首页不再显示成绿色 200**：v4.118.0 / v4.119.0 已让 200/failed 行进失败统计与「仅看失败」，但 (1) 收尾 UPDATE 只写 `error_brief`，`error_detail` 仍为空，展开行看不到「为什么失败」；(2) 控制台首页「最近请求」用 `statusTone(status)` 且直接显示状态码，2xx 失败仍显示绿色 200。本次：`availability_delivery.go` 收尾 UPDATE 增加 `error_detail` CASE（仅当为空时写：`stream_interrupted` → `upstream stream ended without a terminal signal; the client received a stream_interrupted frame`，`stream_error_frame` → `upstream sent a protocol error frame after partial stream output`，已有 detail 不覆盖）；前端抽出公共 `web/src/lib/logStatus.ts` 的 `isFailedLog()`（`status >= 400 || completion_outcome === 'failed'`），`Logs.tsx` 改为 import 它，首页最近请求对失败行用 `danger` 色调并把徽标显示为 `Failed`。测试：`availability_delivery_test.go` 增断言（有 brief 必有 detail、ok / canceled 必须为空），`Dashboard.test.tsx` 新增 1 例（200/failed 行 tone 为 danger、徽标 Failed、不显示 200）。 |
| v4.119.0 | **日志页「仅看失败」与失败徽标/计数补上 2xx 失败投递（流截断 / 上游错误帧）**：v4.118.0 之后这类行有了 `error_brief`（`stream_interrupted` / `stream_error_frame`），但 HTTP 状态还是 200 —— 控制台日志页的「仅看失败」筛选（`GET /admin/proxy-logs?status=failed`）只认 `status >= 400`，于是这些最伤用户的截断在失败率卡片里算失败、在「仅看失败」列表里却一条看不到；徽标还显示成绿色「200」、失败计数也不含它们。本次让 `ListFilter.FailedOnly` 在原有 `status >= 400 且非 400/422 且非 canceled/pending` 之外，额外纳入 `status < 400 且 completion_outcome = 'failed'` 的行；前端 `Logs.tsx` 新增 `isFailedLog()`（`status >= 400 || completion_outcome === 'failed'`）统一用于行底色、状态灯、徽标（显示 failed）和「失败」计数。测试：`proxylog_failed_filter_test.go` 断言 200/failed 与 502 都进失败筛选，ok / 400 / 422 / canceled 不进；`Logs.test.tsx` 新增 1 例断言 200/failed 行徽标为 Failed、带 `row-failed`、不显示 200、失败计数为 1。 |
| v4.118.0 | **流式响应「首字节之后断流」补上失败原因，不再是一条无解释的 200 / failed**：上游返回 200 并已吐字、随后既没有终止信号（`[DONE]`/`finish_reason`/`response.completed`）也没有协议错误帧，客户端会收到我们补发的 `stream_interrupted` 帧、`completion_outcome` 记为 `failed`，但 `error_brief` 一直是空的 —— 日志页只显示「200 / 失败」看不出原因，`TopFailBriefs`（只列 `status >= 400` 或有 brief 的行）完全漏掉这类最伤用户的截断，渠道诊断的「流中断」计数也统计不到。本次在 `writeObservedUpstreamResult` 的收尾 UPDATE 里补两种 brief：无终止信号 → `stream_interrupted`（与客户端看到的错误码同名），上游发来协议错误帧（`sawFailure`）→ `stream_error_frame`；客户端取消（`canceled`）与正常完成（`ok`）不打标。`channel_diagnostics` 把 `stream_error_frame` 一并计入「流中断」桶，控制台错误目录 `errorCatalog.ts` 给 `stream_error_frame` 归类 `network`。测试：`availability_delivery_test.go` 新增 `TestObservedDeliveryLabelsPostFirstByteStreamFailures` 4 例（截断 / 错误帧 / 客户端取消 / 正常完成）；`channel_diagnostics_test.go` 新增 2 行种子断言 Errors 与 StreamInterruptions 各 +2。同时修掉 `TestStableFirstGraySplitAndPromotion` 的随机抖动：灰渠道 1/5 抽样按请求随机，固定 30 次窗口有约 4% 概率命中不足 3 次导致 CI 假失败（本轮 CI 实锤一次），改为最多 80 次并每 5 次轮询晋升状态、晋升即停。 |
| v4.117.0 | **控制台加严格 CSP 头（XSS 纵深防御）**：控制台页面此前只有 `X-Frame-Options: DENY`、`X-Content-Type-Options: nosniff`、`Referrer-Policy: no-referrer`，**没有 Content-Security-Policy**；而管理员的 admin token 就存在浏览器存储里，一旦未来出现内联脚本注入就能被读走。本次在 `securityHeaders` 加 `Content-Security-Policy`：`default-src 'self'`、`script-src 'self'`（Vite 构建只有外部 module 脚本，构建产物里无 `eval`/`new Function`）、`style-src 'self' 'unsafe-inline' https://fonts.googleapis.com`、`font-src 'self' data: https://fonts.gstatic.com`、`img-src 'self' data: blob: https:`、`connect-src 'self'`、`frame-src 'self'`（插件 UI 由同源代理 iframe）、`frame-ancestors 'none'`、`base-uri 'self'`、`form-action 'self'`、`object-src 'none'`。只覆盖 console 路由组，不影响管理 API JSON、插件代理页与 relay。测试：`lifecycle_test.go` 断言关键指令存在、必要来源（Google Fonts / inline 样式 / data: / blob:）未被误杀、且 `script-src` 未引入 `'unsafe-inline'`/`'unsafe-eval'`。 |
| v4.116.0 | **响应缓存可观测性补全：内存占用 `bytes` + 单条上限 `max_body_bytes`，并修正大错误页归因**：上一轮加了条目周转计数后，运营还是看不出缓存到底吃了多少内存、离「512 条 × 256KB」的硬上限还有多远；另外 `unstored_*` 归因顺序把「超大的 4xx/5xx 错误页」算成 `overflow`（其实是 status 不该缓存）。本次：`responseCache` 新增 `bytes` 字段（写入累加、淘汰/过期/清空扣减，`clear()` 归零），stats 暴露 `bytes` 与 `max_body_bytes`；`relay.go` 缓存落库分支把 `capture.status` 判定提到 `capture.overflow` 之前，`overflow` 只描述「成功响应但正文超上限」；控制台缓存面板「在存条目」卡补一行「正文占用 X KB · 单条上限 Y KB（超限不落缓存）」，中英双语同步。测试：`response_cache_churn_unit_test.go` 每步校验 bytes 与条目正文之和一致；新增 `v4116_test.go` 两例（8KB 502 错误页 → `unstored_status=1 / overflow=0`；成功响应 → `bytes == len(body)`、`max_body_bytes == 64KB`）；前端测试补占用文案断言。 |
| v4.115.0 | **响应缓存补「条目周转」计数，让 misses 对不上 entries 有账可查**：第 70 轮排查生产缓存时发现 `misses 550 / entries 45 / unstored_total 仅 2` —— 差额只能靠猜（过期淘汰？LRU 容量淘汰？手动清空？）。这些以前全不计数，运营看到「miss 一大堆、条目只有几十」会怀疑缓存漏了。本次给 `responseCache` 加一组**进程内生命周期计数**（与 `entries` 同生命周期、重启归零，不落库）：`stored`（写入成功）、`replaced`（同 key 覆盖）、`evicted_expired`（TTL 过期淘汰：读时命中过期 + 写入时清扫）、`evicted_capacity`（超 `MAX_ENTRIES` 的 LRU 淘汰）、`cleared`（管理清空/失效），并可验证恒等式 `stored − replaced − evicted_expired − evicted_capacity − cleared == entries`。`GET /admin/response-cache/stats` 返回 `stored/replaced/evicted_expired/evicted_capacity/evicted_total/cleared`；控制台缓存面板新增「条目周转」卡（总数 + 明细 + 恒等式说明）。测试：新增 `internal/httpapi/response_cache_churn_unit_test.go`，逐条走完写入/覆盖/容量淘汰/读时过期/写入清扫/清空/超限拒存，每步断言恒等式与 stats 字段；前端 `ResponseCachePanel.test.tsx` 增 1 例（3 例全过）。 |
| v4.114.0 | **响应缓存「未落缓存」原因接进控制台**：v4.113.0 在 `GET /admin/response-cache/stats` 加了 `unstored_error/status/overflow/canceled/total`，但前端 `ResponseCachePanel` 只显示旧的 `skipped_*`，新账本在控制台上看不见。本次把 5 个字段补进 `web/src/api/types.ts`，面板新增「未落缓存」统计卡（总数 + 四类明细：上游错误 / 非 2xx / 正文超限 / 客户端取消 + 说明），并把 `cache.skippedBreakdown` 的文案从「temperature {n}」改成「采样参数 {n}」（v4.112.0 起 `top_p`/`top_k` 也算采样，旧文案已不准），zh/en 两套 i18n 同步。测试：新增 `web/src/features/ResponseCachePanel.test.tsx` 2 例（渲染 unstored 总数与四类明细；skipped 明细文案与采样语义一致）。`internal/webui/dist` 不随仓库提交，由 CI 的 web-builder 阶段从 `web/` 重新构建进镜像。 |
| v4.113.0 | **响应缓存补「没缓存的原因」计数**：缓存 stats 只有 `entries/hits/misses/skipped_*`，而生产实际是 ~345 miss 对 ~18 entries —— 除了解析层面的 skip（路径/采样/不缓存），还有大量「决策是 miss、但响应最后没进缓存」的情况（上游报错、非 2xx、正文超过 `RELAY_RESPONSE_CACHE_MAX_BODY_KB`、客户端中途取消），这些以前一律不计数，运营只能猜缓存是不是坏了。新增 4 个计数并随即持久化（迁移 169 给 `response_cache_totals` 加 `unstored_error/unstored_status/unstored_overflow/unstored_canceled`；启动并入、15s 脏 flush、停机 flush、`since` 语义不变），`GET /admin/response-cache/stats` 多返回四个细分计数与 `unstored_total`。分类顺序：客户端取消 → 上游错误 → 正文超限 → 非 2xx → 正常落缓存。测试：`internal/httpapi/v4113_test.go` 3 例（上游 500 记 `unstored_status` 且 entries 保持 0、超大正文记 `unstored_overflow`、正常请求 `unstored_total=0` 且 MISS→HIT），store 持久化测试补 4 字段往返断言。 |
| v4.112.0 | **精确响应缓存的确定性判定补齐 `top_p`/`top_k`**：缓存用 `requestSampling` 判断"这个请求是不是确定性的"，此前只认 `temperature`（> 0 才算采样）。生产开着 `RELAY_ALLOW_SAMPLING=false`，语义是"只缓存确定性请求"，于是只带 `top_p: 0.9` / `top_k: 40`、不带 `temperature` 的请求会被当成确定性请求写进缓存，在 1 小时 TTL 内对同 body 请求反复回放同一次采样答案（客户端拿到的是旧答案，不是新采样），而且 `skipped_sampling` 计数不动，运营从面板上看不出这类跳过。修复：`requestSampling` 改为解析顶层 `temperature` / `top_p` / `top_k` —— `temperature > 0`、`top_p ∈ (0,1)`、`top_k > 0` 任一成立即视为采样请求，`allowSampling=false` 时按 `sampling` 跳过缓存；`top_p: 1`、`top_k: 0`、`temperature: 0` 仍算确定性（不误伤正常缓存）；只读顶层字段，messages 正文里出现的 `top_p` 字面量不会误判。无迁移、无新配置、无新路由。测试：`internal/httpapi/response_cache_unit_test.go` 补 6 例（`top_p` 0.9 / 1、`top_k` 40 / 0、`temperature` 0、正文含 `top_p` 字面量） |
| v4.111.0 | **管理端改动路由/渠道/成员后自动清空精确响应缓存**：生产刚把响应缓存调到 `RELAY_RESPONSE_CACHE_SECONDS=3600`、`MAX_ENTRIES=512`，条目最长可存活 1 小时；但此前缓存**从不随管理端配置变更失效**（只有手动 `POST /admin/response-cache/clear` 才清），运营改完路由映射、禁用坏渠道、套 unify 批次后，同样的请求体在 1 小时内仍会回放旧路由/旧上游的回答，导致「明明改好了却还是老答案」。修复：① `response_cache.go` 新增 `RelayHandler.InvalidateResponseCache()`（清空 entries、保留累计计数器，nil 安全）；② `admin.go` 新增 `invalidateResponseCache` 回调 + `SetResponseCacheInvalidator` + `invalidateRoutingCaches()`（同时失效 `/v1/models` 快照与响应缓存）；③ 把 admin_channels / admin_routes / admin_aggregates / admin_connections / admin_model_changes / admin_ops / admin_unify 共 23 处 `modelsCache.Invalidate()` 换成 `invalidateRoutingCaches()`（后台 discovery 的刷新不动，避免定时刷新把缓存清空）；④ `router.go` 创建 relayHandler 后自动接线。无迁移、无新路由、无新配置。测试：`internal/httpapi/v4111_test.go` 2 例——PUT 渠道后同 body 请求不再 HIT 且回到上游、hits 计数保留；PUT 路由后同样失效 |
| v4.109.0 | **请求形态 4xx 跨渠道一致拒绝时提前收束 exhaust walk：别让一个写错的请求体把全部渠道挨个撞一遍**：生产实证：请求 `87c7c1344790/2SrcK9MY4M-000456`（2026-12-18）因客户端请求体缺 `messages` 字段，上游一致报 `invalid_request field messages is required`，exhaust walk 却跨 12 个渠道重试 15 次、耗时约 16 秒才把 400 返回客户端；v4.108 前 c24 也曾对同一 max_tokens 400 连踩 5 个成员。根因：这类确定性请求形态 4xx（body 缺字段/参数非法）换渠道重试结果必然相同，但 walk 没有识别「问题在请求不在渠道」。修复：① `proxy_classify.go` 新增 `requestShapedErrorKey`（状态码 + 归一化错误文本：取 JSON error message、去 HTML/控制字符与逐请求 id、折叠空白、小写、截断 160 字符）与常量 `requestShapedConsensusChannels=3`；② `proxy_forward.go` 在 exhaust walk 收到 `isRequestShapedClientError`（400/413/415/422）时按 key 记录已返回相同错误的不同渠道集合，达到 3 个不同渠道即判定「请求体自身就是问题」，跳出 walk 并直接返回已持有的 4xx（不走方法/模型 fallback，fallback 也会因同一 body 再次被拒）；不同文本不计数，能力异构渠道间 failover 不受影响。无新迁移、无新路由、无新配置。测试：`internal/proxy/v4109_test.go` 2 例——三个渠道返回相同 400 文本时第 3 次即停（calls==3 且返回 400，未改动时该测试失败）；渠道间 400 文本不同时继续走完 failover 并落到 200 |
| v4.110.0 | **精确响应缓存的累计统计落库：命中率、合并数、省下的 token 不再跟着重启清零**：此前响应缓存的条目和统计（hits / misses / coalesced / saved_prompt_tokens / saved_completion_tokens / skipped_*）全在内存，进程一跳转就归零（部署后控制台「缓存命中率 / 省 token」卡片直接变 0，刚更新完根本看不出这功能是否在干活）。修复：① 迁移 168 新增单行表 `response_cache_totals`（id 固定为 1，含各计数器与 `since` 累计窗口起点、`updated_at`）；② `internal/store/response_cache_totals.go` 新增 `LoadResponseCacheTotals` / `SaveResponseCacheTotals`；③ `internal/httpapi/response_cache.go` 新增 `attachPersistence`：启动时把上一代进程的累计值并回内存计数器，后台每 15 秒仅在脏时落库一次（`flushMu` 串行化防并发写旧值），优雅停机时同步 flush 一次（`RegisterStopper`）；`stats` 接口新增 `since` 字段（累计窗口起点），`started_at` 仍表示本次进程起点；④ `relay.go` 的 `SetResponseCache` 在有 DB 时自动挂上 sink。缓存**条目**仍留在内存（重启即清缓存是有意为之），只持久化计数。测试：`internal/store/response_cache_totals_test.go`（往返/单行覆盖）、`internal/httpapi/response_cache_persist_test.go`（重启后计数接续、无 sink 时保持纯内存）。生产已开：`RELAY_RESPONSE_CACHE_SECONDS=3600`、`MAX_ENTRIES=512` |
| v4.108.0 | **524/522/504 这种「上游网关等到超时才回话」当成整渠道失败：别把同渠道兄弟变体挨个撞满 125 秒**：生产 7 天里 87 次 524（上游固定 ~125s 超时）全落在一个请求里连撞——典型链 `524:c11(125s) → 524:c11(125s) → 524:c11(125s) → 524:c11(125s) → 503:c14(46s) → 200:c21(21s)`，单请求花了 569 秒（9 分半）；87 次 524 累计白等 10909 秒（约 3 小时），71 个请求全因此变慢，channel 11 一家占 70 次。根因：失败作用域 switch 把所有 `Err==nil && status>=400`（401/403 除外）都归为 `memberScopedFailure=true`，于是 524 只淘汰命中的 member 并保留 `PreferChannel` 偏置，下一个就换同渠道兄弟成员再等 125s；但 524 是上游源站超时，同渠道所有变体指向同一源站，换兄弟只是重付一次超时窗口。修复：① `proxy_classify.go` 新增 `isGatewayTimeoutStatus`（504/522/524），`exhaustFailoverChannelWide` 对 `Err==nil` 且网关超时状态返回 true（与 401、account_error、探活拦截同级）；② `proxy_forward.go` 失败作用域 switch 在通用 4xx/5xx 分支之前新增 `case result.Err == nil && isGatewayTimeoutStatus(result.StatusCode)` → `memberScopedFailure=false`，本请求直接排除整个渠道换下一家，命中 member 仍按原逻辑冷却与计数。无新迁移、无新路由、无新配置。测试：`internal/proxy/v4108_test.go` 1 例（高优先渠道 2 次 524 后必须直接落到低优先渠道，同渠道兄弟不得被重试、也不得被这次渠道级超时冷却；未改动时该测试失败） |
| v4.107.0 | **429 明说「1分钟内最多请求10次」是账号/Key 级限流：冷却整个渠道，别再把同渠道的兄弟成员挨个撞一遍**：生产渠道 3（南梁API）的 429 正文是 `您已达到请求数限制：1分钟内最多请求10次 (request id: …)`，这是上游同一个 key/账号共享的请求数窗口，但失败登记只按 member（渠道×映射）算：7 天 305 次 429 落在 114 个请求里（平均 2.7 次/请求），同一请求先撞 1 次 429，再按 `PreferChannel` 换同渠道其它成员（同 route 6 个成员共用一个上游账号）继续撞 429，最后才落到备份渠道；而且每次 429 都走 `recordMemberFailure(countChannel=true)`，一个请求就能给渠道连续失败计数 +2/+3，突发流量撞上游 RPM 上限可能把好渠道推到自动禁用。修复：① 新增 `recordChannelRateLimit`，对「429 + 正文能解析出限流窗口（`retryHintFromText > 0`）」的情况用 `CoolByChannel` 冷却该渠道**全部**成员（跨 route），并和 `recordAccountError` 一样不计入渠道连续失败；② 失败登记链新增 `rateLimitedChannel` 分支；③ 失败作用域 switch 新增 `case rateLimitedChannel && !modelScoped` → `memberScopedFailure=false`（本请求内排除整个渠道，直接换别的渠道），并在 `exhaustFailover` 的强制回落条件里排除该情况；④ 没有限流提示的普通 429 完全保持原样（只冷却命中的 member、仍计数），模型级不可用文案（`modelScoped`）优先走原路径。无新迁移、无新路由。测试：`internal/proxy/v4107_test.go` 2 例——带提示的 429 冷却命中成员/同渠道兄弟/同渠道另一 route 成员（`upstream_status_429`、60s），本请求不再试兄弟直接切备份渠道，渠道 `consecutive_failures=0` 且仍 `enabled`；无提示 429 仍只冷命中 member 且 `consecutive_failures=1` |
| v4.106.0 | **告警没送到时记下到底哪个通道、为什么失败，不再只写 `delivery_failed`**：`alert_events` 里 121 条告警事件中唯一一条未送达（id 113，01:16 `渠道可用性过低`）只留下 `delivery_error='delivery_failed'`——`webhook.Notifier.SendAlert` 只回 bool，渠道返回什么状态码、body 说了什么、超时还是连不上全丢了，而且容器一键更新后 `docker logs` 已轮转，事后根本查不出原因；另外 `SendAlert` 因内容签名冷却（signature cooldown）主动跳过时也返回 `false`，被 `alerts` 服务误记成一次投递失败。修复：① 新增 `webhook.AlertResult{Delivered, Reason}` 与 `Notifier.SendAlertResult`（`SendAlert` 保留 bool 兼容）；② 五个投递函数（webhook/bark/serverchan/telegram/smtp）改为返回 `error`，失败原因带通道名与摘要：非 2xx 为 `HTTP 400: <body 摘要>`、网络错误为客户端/拨号错误文本、SMTP 为各步骤错误；多通道全部失败时按通道名排序以 `; ` 拼接，`clipReason` 截到 240 字符；无通道为 `no_channel`，被内容签名冷却跳过为 `cooldown_suppressed`；③ `alerts` 服务把该原因写入 `alert_events.delivery_error`（为空时回退 `delivery_failed`），并在 `alerts: rule ... fired` 日志里带上 `reason=`。`delivery_error` 列已是 TEXT（迁移 156），无新迁移。测试：`notifier_result_test.go` 5 例（webhook 400 带 body 摘要、无通道、冷却跳过、不可达、`clipReason` 截断），`delivery_reason_test.go` 验证失败原因落库与空原因回退 |
| v4.105.0 | **错误摘要（`error_brief`）去掉易变的请求 ID，同类失败不再被拆成一条一条**：`internal/proxy/error_brief.go` 的 `fallbackErrorBrief` 直接拿上游报错原文做摘要，而渠道 32（`zero-code.cc`）的 400 正文是 `{"error":{"message":"Invalid request parameters (request id: 202612211143389880817378268d9d6DvIxNZls)","type":"invalid_request"}}`——每次请求 ID 都不同，于是 `error_brief` 变成 `invalid_request Invalid request parameters (request id: …)` 这种一次性标签，`TopFailBriefs`、告警正文「常见错误」和日志页的分组统计全部按「1 次」计，看不出其实 24 小时里有 6 次、14 天里有十几条同一原因的失败；同时 `jsonErrorMessage` 只认 `{"error":{"message":"…"}}`，遇到部分上游的字符串信封 `{"error":"max_tokens (1048576) exceeds …"}` 时整段 JSON 原样进摘要（生产里渠道 24 那 12 条 400 就是这样）。修复：① 新增 `volatileRefPattern`，把 `(request id: …)`、`request_id=…`、`trace_id=…`、`(ref: 6f0a)` 这类带键名的请求/追踪标识从摘要里剔除并折叠空白（原始完整正文仍保留在 `proxy_logs.error_detail`，不丢信息）；② `jsonErrorMessage` 改用 `json.RawMessage` 解析 `error` 字段，兼容字符串信封，摘要显示可读消息而不是裸 JSON。只影响 `error_brief` 展示与聚合，不改 `error_detail`、重试、冷却与计费。测试：`TestFallbackErrorBrief` 增 6 例（渠道 32 生产原句两种 request id 折叠成同一标签、`field messages is required` 原句、`request_id=` 写法、字符串信封 + `(ref: …)`、字符串信封普通消息） |
| v4.104.0 | **识别「maximum output tokens (393216)」这种括号写法：`max_tokens` 超上限时能自动钳到上限并学习，不再白送 400**：请求参数自适应（`internal/proxy/request_adapt.go` 的 `maxOutputTokensFromError`）靠一组正则从 400 正文里抠上游给出的输出上限，但生产渠道 24（模型 `alma`）返回的是 `max_tokens (1048576) exceeds model's maximum output tokens (393216) for model deepseek-v4.1-flash:1017 (ref: …)`——上限数字被放在 `output tokens (393216)` 的括号里，而 `reOutputTokensLimit` 只认 `maximum output tokens is 393216` 这类紧跟数字的写法，`reMaxTokensAtMost`/`reMaxTokensGreater` 也都不匹配，于是 `maxOutputTokensFromError` 返回 0：既不会把 `max_tokens` 钳到 393216 重发一次，也不会写进 `model_capabilities.max_output_tokens`。30 天内 12 条这样的 400 全集中在 2026-12-21 10:47–10:51，客户端（`max_tokens=1048576`）每次都直接拿到 400。修复：新增 `reOutputTokensParen` 匹配 `maximum/max output tokens (N)`、`max_output_tokens (N)`、全角括号与 `maximum number of output tokens (N)`，并刻意要求出现 `output` 一词，避免把 `max_tokens (1048576)` 里的**请求值**误当成上限。命中后走原有路径：钳值重发一次同 key + 学习进能力表。未新增路由（docsgen 无 diff）。测试：`TestMaxOutputTokensFromError` 增 5 例（生产原句、`max_output_tokens (65536)`、`maximum number of output tokens (4096)`、全角 `（8192）`、只有请求值无上限时返回 0），新增 `TestAdaptRequestParamsClampsParenthesizedOutputLimit` 验证端到端钳到 `393216` |
| v4.103.1 | **探测失败不再只写 `upstream_status`：把上游 HTTP 状态码留下来**（v4.103.0 因控制台 Prettier 格式门禁失败未构建镜像，本版只补格式）：渠道探测（`/v1/models`）和新建渠道的模型预检失败时，`categoryForListError` 除 401/403 的凭据特判外一律归类成 `upstream_status`，真正的状态码被丢掉——生产里渠道 26「0910公益站」的 `last_probe_error` 就只有 `upstream_status`，控制台和「渠道可用性过低」告警都看不出是 404（路径/模型不存在）、429（被限流）还是 Cloudflare 的 521/522（源站挂了），只能 SSH 进容器翻日志。修复：其余 HTTP 状态保留状态码（`upstream_status_404` / `_429` / `_521`），401/403 与网络层错误的分类完全不变；新分类会同时进入 `channels.last_probe_error`、health 历史、`job_runs` 的 sweep 失败摘要与告警正文。控制台 `statusLabel` 增加 `upstream_status_<code>` 的兜底渲染（中英各加一条 `status.upstream_status_code`），显示「不可达（上游 HTTP 502）」而不是裸 token。测试：`TestCategoryForListErrorKeepsStatusCodes`（404/429/521/401/403/无状态码/transport/非 adapter 共 8 例），前端 `tsc` 与 635 个 vitest 用例全绿 |
| v4.102.0 | **渠道诊断补 `rate_limited`：能把「上游在限流我们」和「上游真坏了」分开看**：`GET /admin/channels/{id}/diagnostics` 原来只分 header 超时 / 首字超时 / 流中断 / 空响应 / 总错误数；生产 6 小时内就有 58 条 `upstream_status_429` 与 6 条 524，运维在诊断卡里只看到 errors 涨，分不清是限流（该错峰/提额度）还是硬故障（该换渠道）。修复：`store.ChannelModelDiagnostics` 在错误统计里新增 `RateLimited` 计数（`status == 429 || error_brief == "upstream_status_429"`，仍计入 `errors`），HTTP 响应的 `models[]` 与 `totals` 同步带 `rate_limited` 字段；原有字段与过滤语义不变，纯读、无新路由。测试：`TestChannelDiagnosticsCountsRateLimited`（2×429 + 1×502 + 成功行）与 `TestChannelDiagnosticsExposeRateLimited`（HTTP 层 totals/models 断言） |
| v4.101.0 | **`GET /admin/model-cooldowns` 补上 `channel_id` 与 `channel_name`：看到 `member_id` 冷却时不用再反查是哪条渠道**：v4.98.0 加的模型级冷却快照只回 `member_id`/`model`/`until`/`remaining_seconds`，`member_id` 是路由成员主键，运维看到「member 1351 的某模型冷却 600 秒」还得去路由成员表反查它挂在哪条渠道上，才能决定要不要手动清健康或换渠道。修复：`listModelCooldowns` 读取一次 `Channel.List()` 建 ID→名称映射，对每条按 `RouteMember.GetByID(member_id)` 补 `channel_id`（成员已删则为 0）与 `channel_name`（渠道已删则为空串），`h.db == nil` 的单元测试场景安全降级为 0/空串，过滤参数与空列表 `{"items":[]}` 语义不变。纯读接口、无新增路由。测试：新增 `TestListModelCooldownsIncludesChannelInfo`（真实库建渠道+路由+成员，断言 channel_id/channel_name） |
| v4.100.0 | **`GET /admin/model-blocks` 补上 `channel_name` 与 `age_seconds`：不用再拿渠道 ID 对照、也能一眼看出一个 404 屏蔽压了多久**：模型×渠道 404 屏蔽（`channel_model_blocks`）只按 `MODEL_BLOCK_RETENTION_DAYS`（默认 7 天）到期清理，列表接口却只回 `channel_id`/`model`/`reason`——生产里就有一条 6 天前落下的 `channel 3 / deepseek-v4-pro-0813 (upstream_status_404)` 挂着，运维得先去别处查 channel_id 3 是谁，也没法直观判断是不是快到 7 天自然清理、还是该立刻手动解屏。修复：`listModelBlocks` 读取一次 `Channel.List()` 建 ID→名称映射，给每条补 `channel_name`（渠道已删则为空串，条目仍保留不做丢弃）和 `age_seconds`（由 `created_at` 现算，负值/零值归 0），空表仍返回 `{"items":[]}`。纯读接口、无新增路由（docsgen 无 diff）。测试：新增 `TestListModelBlocksEnrichesChannelNameAndAge`（正常渠道名 + 已删渠道空名 + 空表数组） |
| v4.99.0 | **「Insufficient account balance」纯文本 403 没被认成账户级错误：同一个余额耗尽的渠道被连打 5 次、还不吃 30 分钟冷却**：生产日志实测（2026-12-21 02:01–03:20，`gemini-3-pro-image`，1.5 小时内 97 条 403 失败）：上游 new-api 风格网关返回 HTTP 403 + 纯文本 `Insufficient account balance`（无 JSON error.code），`isAccountLevelError` 的关键词表只有 `insufficient balance`（词序固定），配不上 `insufficient account balance`，于是被判成普通 `upstream_status_403`——同一个请求在该渠道上依次试了 5 个成员（attempt 3–7，全部失败）才轮到下一个渠道成功；该渠道也没进入 30 分钟账户级冷却，下一个请求继续重复这套 5 连撞。修复：`isAccountLevelError` 增加 `insufficient account balance`、`insufficient credit`、`insufficient funds`、`out of credits`、`credit limit` 关键词，并加一条词序兜底（`insufficient` + `balance`/`credit`/`funds`/`quota` 任一即判账户级）；`error_brief.go` 的 `classifyErrorBriefText` 同步补上这些词，日志标签从裸句子变成 `account_error`。误判风险低：`insufficient permissions` 之类不含余额/额度名词的短语不命中（有测试）。测试：`TestIsAccountLevelError` 增补 8 个用例，新增 `TestPlainTextInsufficientAccountBalanceFailsOverWithLongCooldown`（纯文本 403 分类 + error_brief 标签 + 只打一次就换渠道 + 成员进冷却） |
| v4.98.0 | **新增只读接口 `GET /admin/model-cooldowns`：把「成员×模型」的临时冷却摊到明面**：上游返回「无可用渠道」一类失败时，路由只把这个成员对这个模型临时停用（内存 `modelCooldowns`），控制台里成员健康显示正常、请求却一直跳过它，只有翻日志才能看到。修复：`Service.ModelCooldowns()` 返回仍生效的冷却快照（`member_id`/`model`/`until`/`remaining_seconds`，剩余时间长的在前，顺带清掉已过期条目），`AdminHandler` 通过 `ModelCooldownSource` 接口注入（`router.go` 接线），新增 `GET /admin/model-cooldowns`，支持 `member_id` 与 `model`（大小写不敏感）过滤，`member_id` 非法返回 400；未接线（单测）返回 `{"items":[]}`。docsgen 同步 admin-api.md（注册数 268→269）。测试：新增 `TestModelCooldownsListsOnlyActiveEntries`、`TestModelCooldownsSortedByRemaining`、`TestListModelCooldowns` |
| v4.97.0 | **「清除健康」不再只清数据库：同步清掉内存里的失败计数与模型冷却**：`POST /admin/route-members/{id}/clear-health` 原本只清 `route_members` 的健康列，但路由侧还留着三份内存状态：`transportFails[memberID]`（传输失败连续计数，不清则下一次传输失败直接吃冷却、丢掉首败豁免）、`accountFails[channelID]`（account_error 连续计数，不清则下一次 account_error 直接跳到翻倍惩罚 1h 而不是 30m 基准）、`modelCooldowns[memberID×model]`（模型级冷却，不清则该成员对该模型继续被跳过直到冷却自然过期）——控制台点了「清除健康」却像没生效。修复：`proxy.Service` 新增 `ClearMemberRuntime(memberID, channelID, accountError)`，清 transport 连续计数与全部模型冷却，`accountError=true` 时再清该渠道的 account 连续计数；`AdminHandler` 通过 `MemberHealthClearer` 接口注入（`router.go` 接线），`clearRouteMemberHealth` 落库后调用；`DELETE /admin/route-members/{id}` 删除不存在的成员改为 404（原来静默 200），删除成功也顺手清掉该成员的内存状态（`route_members.id` 是 AUTOINCREMENT，不会复用）。测试：新增 `TestClearMemberRuntimeDropsStreaksAndCooldowns`、`TestClearMemberRuntimeKeepsChannelAccountStreakForPlainClear`、`TestClearRouteMemberHealthResetsRuntimeState` |
| v4.96.0 | **给「渠道 × 模型」内存表加上限，防止客户端乱传 model 名把内存撑大**：`errorEMA`、`latencyEMA`（路由评分用的失败率/延迟 EWMA）与 `rateLimits`（上游限流响应头观测，每行带完整 header map）都以 `(channel, model)` 为 key，而 model 在路由没有上游映射时就是客户端请求里的原始字符串。这些表此前只增不删，渠道删除、模型改名或客户端循环发送随手编的 model 名（上游 404 也会走到 `observeError` 与 `observeRateLimitHeaders`）都会让旧 key 永久滞留。修复：新增 `trimChannelModelStats`，表超过 4096 条时随机丢掉一半（Go map 遍历顺序随机，不会偏向某个渠道或模型）；`rateLimits` 单独上限 1024 条，超限时先删 `ObservedAt` 超过 24h 的旧快照，仍超再减半。三张表只喂路由启发式评分与运维观测，裁掉最多少几条旧样本，不影响请求成功与否。测试：新增 `TestObserveErrorAndLatencyBoundTrackedModels`、`TestObserveRateLimitHeadersBoundsSnapshots`、`TestRateLimitSnapshotsDropStaleObservations` |
| v4.95.0 | **非流式→流式合成保留 finish_reason 并为 tool_calls 补 index**：`synthesizeStreamFromCompletion` 原先把末帧 `finish_reason` 硬编码成 `"stop"`，上游返回 `tool_calls` / `length` / `content_filter` 时客户端会误判；且直接把非流式 `message.tool_calls`（无 `index` 字段）塞进 delta，OpenAI SDK 按 index 累积并行工具调用时会全部并到 0 号。现保留上游 `finish_reason`（空则默认 `stop`），并给每个 tool_call 复制补 `index=i`（不修改原 map）。另：`POST /admin/models/unify/batches/{id}/undo` 对不存在批次由 400 校验错误改为 404 `unify batch not found`（先 `GetUnifyBatch` 预检，与 ops/前轮只读接口语义一致）；修正 `aggregateChatStream` 被 `usageHasAnyCount` 挤走错位的文档注释。测试：新增 `TestSynthesizeStreamFromCompletionToolCalls`（两个并行 tool_call 的 index 为 0/1、finish_reason 保留 `tool_calls`），`TestAdminReadMissingParentResourceReturn404` 增补 undo 404 断言 |
| v4.94.1 | **流式聚合忽略零值占位 usage 帧**：部分 OpenAI 兼容上游会在真实 usage 帧之后（或之前）再发一个 `usage: {prompt_tokens:0, completion_tokens:0, total_tokens:0}` 占位帧，`aggregateChatStream` 原先无条件 `usage = chunk.Usage`，后到的全零帧会把已收集的真实 token 数覆盖成 0，导致「强制流式上游 + 非流式客户端」拼出的 chat.completion 丢 usage；现仅在尚未有 usage 或新帧至少含一个正 token 计数（`usageHasAnyCount`：prompt/completion/total/input/output）时替换，真实计数不被占位帧冲掉。测试：新增 `TestAggregateChatStreamZeroPlaceholderUsage`（占位帧在前/在后两种顺序均保留真实计数）。来源：对标 Menci/Floway PR #943 的零占位 usage 问题 |
| v4.94.0 | **继续补齐只读子资源缺失父资源的 404 语义**：`GET /admin/models/unify/batches/{id}/ops` 对不存在的批次原先返回 `200 null`（`var result []domain.UnifyOp` 未初始化），同时存在批次无操作时也是 `null` 而非 `[]`，现改为缺失批次 404 `unify batch not found`、存在批次空结果返回 `[]`（`store.GetUnifyBatch` 复用 `getUnifyBatch`）；`GET /admin/proxy-logs/{id}/body` 对不存在的日志原先返回 200 `{"available":false}`，与“日志存在但未采集正文”无法区分，现先查 `ProxyLogStore.Exists(id)`，缺失返回 404 `proxy log not found`、存在但未采集仍 200 `available:false`。测试：`TestAdminReadMissingParentResourceReturn404` 增补两个新断言 |
| v4.93.0 | **管理端只读子资源补齐缺失父资源的 404 语义，并去掉重复注册的 auto-match 路由**：`GET /admin/channels/{id}/diagnostics` 对不存在的 channel 返回 200 空诊断（调用方误以为“渠道存在但最近没数据”），现改为 404 `channel not found`；`GET /admin/routes/{routeId}/members` 对不存在的 route 返回 200 空列表，现改为 404 `route not found`；同时删除 `POST /admin/routes/{id}/auto-match` 在 router 中的重复注册（docsgen 注册数 269→268，行为不变）。测试：新增 `TestAdminReadMissingParentResourceReturn404`（两个缺失 id 均 404，真实 route 成员列表仍 200）；原 `TestChannelDiagnosticsEndpoint` 改为先真实创建渠道再写诊断日志 |
| v4.92.0 | **更新缺失的告警规则 / Prompt 防护规则返回 404 而非假 200**（续 v4.87.0–v4.88.0 的缺失资源语义）：`PUT /admin/alert-rules/{id}` 与 `PUT /admin/prompt-guards/{id}` 对不存在的 id 走 `Upsert` 的 UPDATE 分支，`Exec` 影响 0 行但错误为 nil，handler 直接 200 回显请求体（生产实测 `PUT /admin/alert-rules/999999` → 200，但 `SELECT COUNT(*) FROM alert_rules WHERE id=999999` = 0，规则实际没有保存，调用方却以为更新成功）。修复：`AlertRuleStore.Upsert` / `PromptGuardStore.Upsert` 在 UPDATE 分支检查 `RowsAffected()==0`，返回 `ErrAlertRuleNotFound` / `ErrPromptGuardNotFound`；两个 handler 用 `errors.Is` 映射为 404 `alert rule not found` / `prompt guard not found`（与 `updateErrorRule` 的 404 语义一致）。测试：`internal/httpapi/admin_missing_resource_test.go` 新增 `TestAdminUpdateMissingAlertRuleAndPromptGuardReturn404`（两个缺失 id 均 404，且真实创建/更新 prompt guard 仍 200） |
| v4.91.1 | **修复 v4.91.0 的 HEAD 中间件在生产被插件兜底路由架空**（v4.91.0 发布后生产实测 `HEAD /landing`、`HEAD /`、`HEAD /admin-ui`、`HEAD /metrics` 仍是 404，只有显式 `r.Head` 的 `/healthz`、`/readyz`、`/console/` 生效）：原因是启用插件时 `pluginHandler.RegisterPublic(r)` 注册了 `r.Handle("/*", forwardAPIPrefix)`（mALL 全方法通配路由），chi 的 `middleware.GetHead` 先用 `rctx.Routes.Match(HEAD, path)` 预判"是否已有显式 HEAD 路由"，全方法兜底路由让任意路径都匹配 HEAD，于是 GetHead 永远跳过改写、HEAD 直接落进兜底 handler 返回 404（本地测试未开插件所以没暴露）。修复：去掉 `chimw.GetHead`，改用自制 `headAsGet` 中间件——HEAD 请求无条件把 `rctx.RouteMethod` 设为 `GET`，路由与鉴权完全走 GET 路径（`net/http` 自动丢弃 HEAD 响应体，审计中间件已把 HEAD 视同 GET 跳过成功读请求），显式 `r.Head` 路由保留。新增 `internal/httpapi/head_as_get_test.go` 的 `TestHeadAsGetRoutesThroughCatchAll`：带 `r.Handle("/*", ...)` 兜底路由 + 挂载子路由（需鉴权）的回归测试，断言 `HEAD /landing`→200、`HEAD /console/`→307、`HEAD /admin/sites` 无 token 401 / 带 token 200、未知路径 404 且响应体为空 |
| v4.91.0 | **所有 GET 路由统一支持 HEAD**：v4.90.1 只给 `/healthz`、`/readyz` 补了 HEAD，但根路径 `/`、`/console/`、`/admin-ui`、`/landing`、`/metrics`、`/v1/*`、`/admin/*` 的 HEAD 仍然 404（生产实测 `HEAD /` → 404 而 `GET /` → 307 `/console`；`HEAD /metrics` → 404 而 `GET /metrics` → 401）；很多拨测/监控默认用 HEAD 探站点根路径，仍会把健康实例误判为宕机。修复：根路由中间件加 `chimw.GetHead`（HEAD 无专属路由时转发到匹配的 GET handler，各路由自己的鉴权/中间件照常执行，`net/http` 自动丢弃 HEAD 响应体；`/console/` 因有 `/console/*` 全方法兜底路由会抢在 GetHead 之前返回 SPA 200，单独注册 `r.Head("/console/", redirectConsole)` 让 HEAD 与 GET 一致 307）；审计中间件把 HEAD 视同 GET，成功的 HEAD 读请求不再记审计事件。测试：`TestOperationsEndpointsAndAdminAudit` 断言 `HEAD /`→307、`HEAD /console/`→307、`HEAD /admin-ui`→308、`HEAD /landing`→200、`HEAD /metrics` 无 token 401 / 带 token 200、`HEAD /admin/sites` 无 token 401 / 带 token 200 且不产生审计事件，所有响应体为空 |
| v4.90.1 | **健康探针支持 HEAD 请求**（v4.90.0 因 CI「Verify generated docs are current」失败重发：把匿名探针 handler 抽成具名 `healthz`/`readyz` 后，`docs/reference/admin-api.md` 里两处 handler 名从 `—` 变成具名，已同步生成文件）：`/healthz` 与 `/readyz` 只注册了 GET，chi 不做 HEAD→GET 的自动映射，负载均衡/监控用 `HEAD /healthz` 探活会拿到 404，把健康的网关误判为宕机（生产实测 `HEAD /healthz` → 404，`GET /healthz` → 200）。现已为两个探针同时注册 `r.Head`（与 GET 共用同一 handler，`net/http` 自动丢弃 HEAD 响应体；日志降噪逻辑仍按路由 `/healthz`、`/readyz` 命中）。测试：`internal/httpapi/operations_integration_test.go` 断言 `HEAD /healthz`、`HEAD /readyz` 返回 200 且响应体为空 |
| v4.89.0 | **凭据明文读取校验路径里的 siteId**：`POST /admin/sites/{siteId}/credentials/{id}/reveal` 原来只用 `{id}` 查凭据、完全忽略路径中的 `{siteId}`——把 A 站点的凭据 id 配到 B 站点的路径下，仍会返回 A 站点的明文 secret；现已要求 `cred.SiteID == siteId`，不匹配返回 404 `credential not found`（与创建/更新接口的父资源语义一致，避免错误父 id 静默拿到别的站点密钥）。测试：`internal/httpapi/key_reveal_test.go` 新增 `TestRevealCredentialSecretScopesToSite`（两站点 + 凭据：错站点 404，正确站点 200 且 secret 一致） |
| v4.88.0 | **在缺失父资源下创建子资源返回 404 而非 500**（续 v4.87.0 的缺失资源语义）：`POST /admin/routes/{routeId}/members` 在 route 不存在时直接插 `route_members` 触发外键约束，返回 500 `database operation failed`；`POST /admin/sites/{siteId}/credentials` 在 site 不存在时先加密 secret 再插库，同样 500。修复：两个 handler 在解码前先 `GetByID` 父资源，缺失返回 404 `route not found` / `site not found`（顺带避免无谓的密钥加密）。测试：`internal/httpapi/admin_missing_resource_test.go` 新增 `TestAdminCreateChildOfMissingParentReturns404` |
| v4.87.0 | **管理接口更新缺失资源返回 404 而非 500**：`PUT /admin/sites/{id}` 与 `PUT /admin/routes/{id}` 在 id 不存在时先执行空 UPDATE，再回查 `GetByID` 得到 nil，最终返回 500 `site vanished after update` / `route vanished after update`（生产实测确认）。改为在解码前先 `GetByID` 预检，缺失直接 404 `site not found` / `route not found`，与 `updateChannel`/`updateRouteMember` 及 v4.81 的 404/409 语义保持一致。测试：`internal/httpapi/admin_missing_resource_test.go` 新增 `TestAdminUpdateMissingSiteAndRouteReturn404` |
| v4.86.0 | **GC 补全孤儿派生数据清理**：删除渠道/站点/凭据/用户/探活任务后，没有 `ON DELETE CASCADE` 的派生表会留下"看不见但占空间"的孤儿行——生产实测 `route_request_outcomes` 5455 行（对应已删渠道 17/18/34）、`model_health` 2 行、`probe_results` 2 行；`keepalive_events`、`finance_snapshots`、`site_probe_external(_history)`、`site_announcements`、`price_quotes`、`team_requests` 也都没有级联或孤儿清理。修复：GC 事务内新增 `model_health`/`probe_results`/`keepalive_events`/`finance_snapshots`/`site_probe_external(_history)`/`team_requests` 孤儿删除，并把 `route_request_outcomes` 的清理从仅按 `route_id` 扩展到同时按 `channel_id`（保留 id=0 的全局/非渠道级行）；`site_announcements`、`price_quotes` 的孤儿清理放在时间型 prune 之后执行，避免同一条过期+孤儿记录被重复计数；GC 日志格式化输出新增计数。测试：`TestGCDeletesOrphanedDerivedTables` 为 10 张表各造孤儿行与合法行（含 `site_id=0` 全局报价、`key_id=0`、`credential_id=0` 行），断言删除计数正确且合法行保留（参考 apache/maka PR #8352 对已升级库做自愈清理的思路） |
| v4.85.1 | **备份目录清理 SQLite 伴生文件（`-wal`/`-shm`/`-journal`），并让校验不再产生新垃圾**（v4.85.0 因 staticcheck S1017 要求用无条件 `strings.TrimSuffix`，本版改写后重发）：生产 `backups/` 目录里 190 个条目只有 12 个 `.db`，其余 178 个是备份或校验时 SQLite 留下的 `.tmp-shm`/`.tmp-wal` 以及 `<backup>.db-shm`/`-wal`（WAL 模式的快照/只读打开都会生成伴生文件）；原来的 `snapshot` 只 `os.Remove` 临时主文件，`cleanupLocked` 又只按 `safeName`（`meta-gateway-….db`）匹配，所以这些点文件/带后缀文件永远不会被清掉、也没计入 `BACKUP_MAX_TOTAL_MB` 预算，长期累积占磁盘。修复：`createLocked`/`Restore` 在退出时删除临时路径的伴生文件；`cleanupLocked` 额外扫描并删除历史遗留的 `.<name>.tmp-{wal,shm,journal}` 与 `<name>-{wal,shm,journal}`；`Verify` 改用 `mode=ro&immutable=1` 打开自包含快照，校验时不再生成 `-shm`/`-wal`。测试：`TestBackupLeavesNoTemporarySidecars`（连续备份后目录无点文件、旧遗留伴生文件被 `Cleanup` 清掉、对快照副本 `Verify` 不产生伴生文件）+ 伴生文件命名判定用例（参考 Apolloon24Hr PR #392 的同类问题：WAL 头继承导致只读校验留垃圾） |
| v4.84.1 | **`auto_prompt_cache` 注入与客户端已有断点共享 Anthropic 的 4 个 `cache_control` 上限**：`internal/proxy/prompt_cache.go` 原来只在入口检查一次 `countCacheBreakpoints >= 4`，然后仍会给 system/tools/messages 各加一个断点；客户端自己带了 2 个断点时总断点数会到 5，超过 Anthropic 每请求最多 4 个的硬限制，上游直接 400。修复：改成先算 `remaining = 4 - 已有断点`，三个目标依次消费预算、花完就停，客户端原有块的 `ttl`/结构保持不动。测试：`prompt_cache_test.go` 新增 `TestApplyPromptCacheSharesBreakpointBudgetWithClient`（客户端 2 个断点时总数为 4 且最后一个 user 轮保持原样、客户端 4 个断点时请求体不动；v4.84.0 因最后一次 `remaining--` 触发 staticcheck SA4006，本版删掉后重发） |
| v4.83.1 | **docker-compose 补齐 9 个只差透传的保留期/清理变量**：`internal/config` 会读 `BACKUP_MAX_TOTAL_MB`、`HEALTH_HISTORY_OK_RETENTION_DAYS`、`HEALTH_SWEEP_MAX_INTERVAL_SECONDS`、`JOB_RUN_RETENTION_DAYS`、`MODEL_BLOCK_RETENTION_DAYS`、`MODEL_CHANGE_STALE_DAYS`、`PROBE_RETENTION_DAYS`、`PROXY_LOG_RETENTION_DAYS`、`UNIFY_BATCH_RETENTION_DAYS`，文档也告诉运维可以设置，但 `docker-compose.yml` 从未把它们传进容器——写进 `.env` 静默无效，实际一直用默认值（例如想缩短 `PROXY_LOG_RETENTION_DAYS` 控盘、想调低 `BACKUP_MAX_TOTAL_MB` 省备份空间都不生效）。修复：全部按 config 默认值透传；新增 `internal/config/compose_env_test.go::TestDockerComposePassesEveryEnvVar`，用反射对比 `Config` 的 env tag 与 compose environment 键，缺一个就失败，杜绝以后加配置忘记透传（v4.83.0 打包时误把仓库根的 Dockerfile/AGENTS.md/LICENSE 等构建文件一并删除，本版已恢复并重发） |
| v4.82.0 | **工厂重置补齐后加的派生/历史表，避免「清空一切」后还留着请求正文和过期看板**：`FactoryReset` 原先只清早期就存在的业务表，之后新增的 `proxy_log_bodies`（抓到的请求/响应正文，属敏感数据且会对不上已删的 `proxy_logs`）、`alert_events`（还指着被删掉的告警规则）、`route_request_outcomes`、`model_health`、`model_capabilities`、`probe_tasks/probe_results`、`keepalive_events`、`finance_snapshots`、`price_quotes`、`model_aggregates`、`model_unify_batches/ops`、`model_changes`、`discovery_snapshots`、`credential_models`、`site_probe_*`、`site_announcements`、`console_pins`（引用会从 1 重新编号的行 id，留着会误固定新行）都没在清理清单里，重置后仪表盘/计费快照/健康状态仍是旧数据。修复：把它们全部加入 `businessTables`（配置类：sites、runtime_settings、admin_totp、webdav/plugin、announcements、billing_rules、team 账号等继续保留）；新增 `TestFactoryResetWipesDerivedTablesAddedLater` 逐表种一行后断言重置归零 |
| v4.81.0 | **管理接口对不存在的资源返回 404/409 而不是 500，兑换码生成返回真实 id**：控制台或脚本对已删除的错误透传规则再次更新/删除、对不存在的兑换码点删除、或删除一枚已被兑换的兑换码时，后端原来都落到 `writeStoreError` 的兜底分支返回 500 `database operation failed`，前端弹「服务异常」、监控里多出 5xx 噪声，实际只是资源不存在或状态冲突。修复：`ErrorPassRuleStore.Update/Delete` 返回哨兵错误 `store.ErrErrorRuleNotFound`，`DeleteRedemptionCode` 区分「id 不存在」(`ErrRedemptionCodeNotFound`) 与「已兑换」(`ErrRedemptionCodeRedeemed`)；`PUT/DELETE /admin/error-rules/{id}` 映射为 404，`DELETE /admin/redemption-codes/{id}` 映射为 404 / 409 `redemption code already redeemed`；同时修掉 `CreateRedemptionCodes` 不回填自增 id 的问题（`POST /admin/redemption-codes` 返回的 `id` 原来全是 0，拿它立刻作废会 404）。测试：新增 `internal/httpapi/admin_missing_resource_test.go` 的 `TestAdminMissingResourceStatusCodes`（PUT/DELETE 缺失规则 404、缺失兑换码 404、兑换后再删 409），`redemption_code_test.go` 断言生成带真实 id、已兑换返回 `ErrRedemptionCodeRedeemed`、未知 id 返回 `ErrRedemptionCodeNotFound`，`error_rule_test.go` 断言重复删除与更新缺失规则均为 `ErrErrorRuleNotFound` |
| v4.80.0 | **依赖安全升级：`go-chi/chi` v5.3.1 → v5.5.0、`golang.org/x/crypto` v0.54.0 → v0.62.0，`govulncheck` 清零**：升级前 `govulncheck ./...` 报「2 vulnerabilities in packages you import and 4 vulnerabilities in modules you require」：`github.com/go-chi/chi/v5` v5.3.1 命中 GO-2026-6824（`middleware.SupressNotFound` 修改共享路由上下文，v5.5.0 修复）与 GO-2026-6823（`ClientIPFromXFF` 信任 X-Forwarded-For 可伪造客户端 IP，v5.4.0 修复）；`golang.org/x/crypto` v0.54.0 命中 GO-2026-6355 / GO-2026-6354（ssh 死锁通道 DoS）、GO-2026-6303（ssh 源地址校验绕过）与 GO-2026-5932（openpgp 不再维护）。本仓实际只用到 chi 的 `RouteContext` + 几个 middleware、x/crypto 只用到 `bcrypt`，并未调用受影响函数，但依赖扫描会把版本标红，且升级无 API 破坏。升级后 `go vet`、`go test ./...` 全过，`govulncheck ./...` 输出 “No vulnerabilities found”；`golang.org/x/sys` 随 x/crypto 升到 v0.51.0，`go.sum` 同步 |
| v4.79.0 | **GC 不再删除已删下游 Key / 渠道的历史用量与费用记录**：`db_gc` 的孤儿清理原来会执行 `DELETE FROM usage_records WHERE channel_id NOT IN (SELECT id FROM channels) OR downstream_key_id NOT IN (SELECT id FROM downstream_keys)`，下游 Key 轮换/删除或渠道删除后，历史 `usage_records` 被静默删掉，而对应的 `proxy_logs` 还在——日志里的费用查不到、账单汇总与花费统计凭空缩水。生产核对：近 3 天有 9 条成功请求（`proxy_logs` 有 token 数）找不到 `usage_records`，它们的 `downstream_key_id` 全部指向已删除的 Key（8、10）；这些行集中在两次部署/Key 删除前后。修复：从 GC 任务列表移除 `usage_records` 清理（代码注释说明这是计费台账），按 Key 的展示只看仍存在的 Key（用量相关查询本来也不 JOIN Key 表），聚合总额不再随 Key 删除而变小。`GCResult` 去掉 `usage_records` 字段，控制台 GC 摘要与类型同步移除。测试：`internal/store/gc_test.go` 新增 `TestGCKeepsUsageLedgerAfterKeyAndChannelDeletion`（构造指向已删 Key / 已删渠道的两条用量行，`GC()` 后都还在） |
| v4.78.0 | **流式首帧错误帧携带的账户级错误按账户级冷却处理**：部分中转上游（new-api 系）会把 `quota_exceeded` 包成 HTTP 200 的 SSE 错误帧，消息形如 `upstream HTTP 429: {"error":{"message":"quota exceeded","type":"quota_exceeded","code":"insufficient_user_quota"}}`。这类错误此前被一律归到 `stream_error_frame`（短成员冷却、仍允许同 key 重试），不走 `account_error` 的整渠道长冷却，也不解析 429 正文里的重试提示，于是同一个请求会反复撞上已经没额度的账号。生产 2026-12-19 请求 `6e79bdf63342/zBf1Uy6tWy-000948` 就是典型：渠道 11 连续 3 次 524（每次 125s）夹着一次 58s 的 429 `stream_error_frame`，最后才轮到渠道 14 成功，整条请求耗时约 7 分钟；近 4 天同类 429 错误帧有 5 条。修复：`proxy_forward.go` 记录首帧错误帧的消息，若 `isAccountLevelError(内嵌状态, 消息)` 成立则 category 改为 `account_error`（走整渠道 30m 起跳长冷却、断掉同 key 重试），非账户级 429 错误帧也把消息交给 `retryHintFromText` 取冷却下限（与普通 429 正文同口径）。测试：新增 `stream_error_account_test.go` 的 `TestStreamErrorFrameAccountErrorCoolsWholeChannel`（首帧 429 quota_exceeded → 命中成员 30m 冷却、last_error=account_error、不重试同 key 直接换渠道、渠道 consecutive_failures 仍为 0）与 `TestStreamErrorFrameRateLimitHintSetsCooldown`（429 rate_limit 错误帧 `retry after 5 minutes` → 冷却 5m） |
| v4.77.0 | **多渠道路由失败时，客户端格式错误不再被末跳 5xx 掩盖**：一次请求在候选渠道间失败转移时，返回给客户端的是**最后一次尝试**的响应；如果前面渠道已经返回了请求形状的 4xx（400/413/415/422），后面渠道却报 5xx/传输失败（例如上游把 400 改写成 500、或末个渠道 503「模型无可用渠道」），客户端就只能看到 503，真正能指导修正请求的报错被埋掉。生产 2026-12-18 就有请求（`87c7c1344790/2SrcK9MY4M-000456`，17 次尝试）其中 12 次 400（10 次报 `invalid_request field messages is required`）、2 次 500 同一报错，末跳渠道返回 503「没有可用渠道」，客户端拿到的是 503；全库统计有 5 个请求命中这种掩盖。修复：`proxy_forward.go` 走完全部候选后若末跳是 5xx 或传输错误、而之前出现过请求形状 4xx，则返回最后一次这类 4xx（走同一 `finishAfterWalk` 路径，覆盖路由耗尽提前返回与循环结束返回两处出口）；同时新增 `store.ProxyLog.PromoteAttempt` 把该 4xx 行提升为存活行（清自身 `merged_into`，其余尝试指向它），日志列表的 `Final` 标记也改为跟随存活行而不是按 id 取最后一个，保证控制台、`route_request_outcomes` 记账与客户端实际看到的状态一致。测试：`proxy_test.go` 新增 `TestRequestShapedClientErrorWinsOverTrailing5xx` 与 `...TrailingTransportError`（断言返回 400 且日志存活行 status=400、2 个 attempt 折叠），`proxylog_merge_test.go` 新增 `TestPromoteAttemptRepointsSurvivingRow`（越界/空 request 无副作用、仅首 hop Final） |
| v4.76.0 | **站点探测报告去掉定价 N+1 查询（接口 0.88s → ~0.2s）**：`/admin/site-probe/report` 每次请求都调用 `BuildResolver`，对每个路由成员逐个调 `ResolveBillingLayer`（`billing_rules` 空表时也要 3 次规则查询 + 1 次 legacy 成员价 + 2 次 model_metadata），生产 1,056 个 enabled 成员 ≈ 6,300+ 次 SQL，实测接口稳定 0.88s（本机副本 BuildResolver 占 193ms / 全接口 220ms）。新增 `internal/store/billing_snapshot.go`：`LoadBillingSnapshot()` 3 条查询一次性加载 `billing_rules`、`model_metadata` 与 `route_members` 价格列，`(*BillingSnapshot).Resolve` 复刻 `ResolveBillingLayer` 的全部语义（member 规则 → 非 inherit 直接返回 → legacy 成员价 → model 规则 → metadata 价，含成员的 legacy 解析错误仅在该成员被解析时上报）；`internal/siteprobe/match.go` 的 `BuildResolver` 改用快照。本机副本 BuildResolver 193ms→52ms。测试：新增 `billing_snapshot_test.go` 的 `TestBillingSnapshotMatchesResolveBillingLayer`，逐一对比单条与快照解析结果（legacy 成员价、未定价、metadata、upstream fallback、free/inherit 规则、model 规则） |
| v4.75.0 | **决策快照瘦身不再每小时全表解码（GC 从 ~19s 降到毫秒级）**：每小时 `db_gc` 里的 `SlimLegacyDecisionSnapshots` 原来无过滤地 `SELECT id, payload FROM decision_snapshots`，对每一行 gunzip + JSON 解析找 legacy 字段——生产已有 8,936 条快照（12MB），全部早就是精简形态，却每小时白烧约 19s CPU/IO（本机复现 5.3s，后续每次仍 5.3s）。迁移 167 给 `decision_snapshots` 加 `slim INTEGER NOT NULL DEFAULT 0`（存量行默认 0，新写入行显式 1）与 `WHERE slim=0` 的部分索引；瘦身 SQL 只扫 `slim=0`，每扫过一行（无论是否重写）都标记 `slim=1`，于是只有一次性回填成本（实测本机 5.7s→第二次 136µs），之后每小时接近 0。本机对生产库副本三次调用：5.71s / 136µs / 38µs。测试：`v421_test.go` 断言瘦身后 `slim=0` 行为 0 且二次瘦身为 0；`wantMigrations` 168→169 |
| v4.74.0 | **流量可用性信号不再把客户端 400/422 算成渠道故障**：`TrafficAvailability`（零成本可用性信号，站点探测报告里按渠道×模型算可用率）的失败判定写着「与控制台失败率口径一致」，但实际漏了 `status NOT IN (400,422)`——控制台 `FailRate/TopFailing` 早已按 `clientErrorPredicate` 排除客户端请求格式错误，这里却会把客户端发来的 400 invalid_request 记到渠道头上，拉低可用率（生产 7 天内已有渠道×模型对受影响，如渠道 8 的某模型由 100% 被压到 96%）。改为失败计数加 `AND status NOT IN (400,422)`，400/422 仍留在 `samples` 里不改变流量分母，与 `FailRate` 完全同口径。测试：新增 `internal/store/traffic_test.go` 的 `TestTrafficAvailabilityExcludesClientErrors`（channel 5：400+200→0 失败 ratio 1；channel 6：422+502→1 失败 ratio 0.5；499 canceled 不计入样本） |
| v4.73.0 | **诊断卡分类计数同样排除客户端噪声 + 行数上限测试化（CI 提速）**：v4.72.0 只让 `errors` 与 `last_error_brief` 排除客户端取消/400/422，但 `header_timeouts` / `first_byte_timeouts` / `stream_interruptions` / `empty_responses` 四个分类计数没走同一门槛——生产上渠道 27 有 3 条 `completion_outcome=canceled`、`error_brief=stream_interrupted`、`error_detail=proxy: stream closed before first byte: context canceled`（客户端主动断开），却被算成上游流中断；现改为只有 `diagnosticCountsAsError` 为真的行才进入分类计数（`offline_disconnects` 与完成态无关，保持原样）。另把诊断采样上限 `channelDiagnosticsRowLimit`（默认 200000）改成包级 var，测试里降到 3 行使 `TestChannelDiagnosticsReadsNewestRows` 从造 20 万行（CI `-race` 下多耗约 10 分钟）变为 0.02s。测试：`TestChannelDiagnosticsIgnoresClientNoise` 增加客户端取消的 `stream_interrupted` 用例并断言 `StreamInterruptions==0` |
| v4.72.0 | **渠道诊断卡只看真实渠道故障、并保留最新 20 万行**：`ChannelModelDiagnostics` 原先把「客户端取消（outcome=canceled/pending）」和「客户端请求错（400/422）」也算进 `errors`，生产上渠道 3 最近 7 天 22 个错误里混着 499 `client_canceled`、400 `invalid_request`，真实的 524/429 被噪声淹没，`last_error_brief` 也可能显示成 `client_canceled`；改为与渠道失败率/告警一致的口径（排除 canceled/pending 与 400/422，仍保留 502/524/429 等真实上游错误），并在行序翻转后取「最新一条非空错误」作 `last_error_brief`。另外原先 SQL 是 `ORDER BY id ASC LIMIT 200000`——单渠道窗口内超过 20 万行时统计的是**最旧**的 20 万行，最近新爆的故障完全不会出现；改为 `ORDER BY id DESC LIMIT 200000`（p50/p95 与计数不受顺序影响）。测试：`internal/store/channel_diagnostics_test.go` 新增 `TestChannelDiagnosticsIgnoresClientNoise` 与 `TestChannelDiagnosticsReadsNewestRows`（20 万旧成功 + 1 条新失败，断言仍能看到该失败） |
| v4.71.0 | **GC 清理「没有日志行的请求正文」**：`proxy_log_bodies` 存着请求/响应原文（`RELAY_BODY_CAPTURE_MODE=failures_only` 时尤其多），一直只按 `created_at` 到期清理（`DeleteBodiesBefore`）；而 GC 按 `channel_id NOT IN (SELECT id FROM channels)` 删掉被删渠道的 `proxy_logs` 后，挂在这些日志上的正文既查不到（控制台按日志查正文）也不会被删——生产实测 **34 条正文里有 15 条是这种孤儿（另 5 条 `log_id=0` 的路由前截获，属正常）**，占正文存储 720KB 中的 **643KB（89%）**，最长还要滞留到 90 天保留期结束。新增 GC job `proxy_log_bodies`：`DELETE FROM proxy_log_bodies WHERE log_id <> 0 AND log_id NOT IN (SELECT id FROM proxy_logs)`（保留 `log_id=0` 的合法无主行；排在 `proxy_logs` 删除之后、同一次事务内；幂等）。`/admin/jobs` 的 db_gc 摘要与 `GCResult.ProxyLogBodies`、维护日志同步显示。测试：`gc_test.go` 新增 `TestGCDeletesOrphanedProxyLogBodies`（保留行 / 孤儿行 / 路由前行三种，断言只删孤儿且二次 GC 为 0），`jobs.test.ts` 的删除合计断言补上该字段 |
| v4.70.0 | **启动时修复历史日志的 total_ms / tok/s 脏数据（幂等）**：v4.68.0 之前的流式行里 `total_ms` 漏算「响应头→首字节」等待，生产有 **201 条 `first_byte_ms > total_ms`**（物理上不可能，日志页直接展示）；另有 **1,180 条** `completion_outcome` 为 `canceled` 的行仍挂着 tok/s，以及 v4.68.0 期间约 1,600 条突发流被撑到 77k 级 tok/s，90 天内共 **2,139 行** 的 tok/s 与统一口径偏差超过 5%。新增 `ProxyLogStore.NormalizeTimings()`，在 `cmd/server/main.go` 启动时（stale pending 清理之后）执行：① 对 `stream=1 且 first_byte_ms > total_ms` 的行补回被丢掉的等待（`total_ms + (first_byte_ms - latency_ms)`，下限 `first_byte_ms`）；② 按统一规则（`tpsWindowSQL` + 非 `ok` 归零）重算偏差 >5% 或 >0.5 tok/s 的行，其余行不动；重复执行无副作用。测试：`store_test.go` 新增 `TestNormalizeTimingsRepairsLegacyRows`（三类脏行 + 二次执行返回 0/0 验证幂等） |
| v4.69.0 | **修 v4.68.0 引入的 tok/s 虚高 + 中断流的 tok/s 归零**：v4.68.0 把 tok/s 改成按「`total_ms - first_byte_ms` 生成窗口」算，但生产 3 天内 1,597 条流式行里有 **1,544 条（97%）** 首字节出现在总耗时一半之后（上游把答案整包/突发返回，如 id 11176：5,485ms 的请求，首字节 5,473ms，生成窗口仅 12ms），于是 tok/s 被撑到 77,833。现在规则是：生成窗口必须 ≥ 总耗时的一半才当解码窗口用，否则退回端到端吞吐（completion / total_ms）；`store.tpsWindowSQL` 把这条规则集中成一段 SQL，`usage.go` 与 `UpdateTokensByRequestID` 共用。另外，`completion_outcome` 不是 `ok` 的流（客户端中断/中途断开）不再保留 tok/s，直接写 0——被中断的请求不是有效吞吐样本，以前断流还会显示几万 tok/s。测试：`TestObservedDeliveryNoTPSForCanceledStream`（中断流 tok/s 必须为 0）、`TestUpdateTokensUsesGenerationWindow` 增加突发回退用例（total=5000, first_byte=4800 → 20 tok/s）、`TestObservedDeliveryTotalMsAnchoredOnFirstByte` 断言新的窗口回退规则 |
| v4.68.0 | **修流式请求的 `total_ms` 与 tok/s（两个口径都算错）**：`total_ms`（迁移 153 引入）以前是「`deliveryStart` 之后的送达耗时 + `latency_ms`」，而 `deliveryStart` 是在 forward **已经窥探完流式首字节**之后才取的，`latency_ms` 只是「到响应头」，于是「响应头→首字节」这段等待被漏掉，日志里出现 2,540 条 `first_byte_ms > latency_ms`（含 166 条 `first_byte_ms > total_ms`，物理上不可能）。`total_ms` 现在以 `first_byte_ms`（没有首字节时才退回 `latency_ms`）为基准累加送达耗时。顺带修 tok/s：`first_byte_ms` 由 `onUsage` 里的 `UpdateMetaByRequestID` 写入，而 tok/s 在同一步的 `usage.go` 回填里就已经算完，此时 `first_byte_ms` 还是 NULL，公式 `completion / (latency_ms - first_byte_ms)` 退化成了 `completion / TTFB`——生产 id 10982 显示 53.6 tok/s（269 tokens ÷ 5.014s 首字耗时），而真实生成窗口只有 239ms（≈1,125 tok/s），排障时被彻底误导。现在送达收尾的 UPDATE 会用「`total_ms - first_byte_ms`」重算 tok/s，`usage.go` / `UpdateTokensByRequestID` 的兜底公式也改成 `COALESCE(NULLIF(total_ms,0), latency_ms) - COALESCE(first_byte_ms,0)`。测试：`availability_delivery_test.go` 新增 `TestObservedDeliveryTotalMsAnchoredOnFirstByte`（断言 `total_ms >= first_byte_ms` 且 tok/s 等于生成窗口口径），`store_test.go` 新增 `TestUpdateTokensUsesGenerationWindow`（断言回填优先用生成窗口、无 `total_ms` 时才退到 TTFB） |
| v4.67.2 | **修日志页选「1000」就报错 + CSV 导出不再被页大小截断**：日志页的每页下拉提供 `100/200/500/1000` 四档，但后端 `/admin/proxy-logs` 一直把 `limit` 卡在 500，选 1000 时直接 400、整张表报错；更隐蔽的是 `ProxyLogStore.ListFilter` 里还有一层 `limit > 500 → 500` 的静默截断，只放开 handler 仍只回 500 行（v4.67.1 先改 handler，v4.67.2 补上 store clamp）。现在两处上限统一为 1000（`maxProxyLogLimit`，与前端最大档对齐），错误文案同步；「导出 CSV」也改为按当前筛选再拉一次 `limit=1000` 的结果再导出（拉取失败时退回屏幕上的行），避免默认 100 行时只导出半截（例如「仅故障转移」233 条只导 100 条）。测试：`integration_test.go` 断言 `limit=1000` 返回 200，`proxylog_merge_test.go` 断言 650 行数据在 `limit=1000` 下不被截成 500，`Logs.test.tsx` 断言点击导出会发出 `limit=1000` 的请求 |
| v4.66.0 | **告警新增 `failover_rate` 指标（静默降级可见）**：上游开始间歇性失败时，网关会悄悄把请求故障转移到备用渠道，最终仍返回 2xx，所以 `request_fail_rate` 一直贴在 0 附近，用户在延迟变差之前完全看不到退化。新增告警指标 `failover_rate`（窗口内需要故障转移的请求 / 总请求，口径与 `request_fail_rate` 一致：排除客户端 400/422 与 canceled），取值来自 `ProxyLogStore.FailoverRate`（存活行 + `attempt > 1`，即不是一次打通的），超过阈值即告警；详情由 `TopFailoverSources` 列出「被换下的渠道 Top」，直接点名退化上游。规则校验、指标列表、控制台下拉自动带上该指标 |
| v4.65.0 | **日志页新增「仅故障转移」筛选**：一次请求换渠道/被内容预筛拒绝后会留下多行尝试（存活行 `attempt` 记录它落在第几轮），但控制台只能逐条翻看，无法直接筛出「哪些请求不是一次打通的」——排障、评估上游稳定性时很费事。现在 `GET /admin/proxy-logs` 支持 `failover=1`（`pl.attempt > 1`），日志页快速筛选区新增「仅故障转移」勾选框（与「仅缓存」「仅并发合并」并列，进 URL、可清空、随「清空筛选」重置）。生产实测命中 233 条（约占全部请求的 2.4%）。测试：`proxylog_merge_test.go` 新增 `TestProxyLogFailoverOnlyFilter`，`Logs.test.tsx` 新增勾选→带参→清空用例 |
| v4.64.0 | **响应缓存不再跨下游 key 串号（授权绕过）**：精确响应缓存（生产 `RELAY_RESPONSE_CACHE_SECONDS=300` 已开启）原来只用 `sha256(path + body)` 做 key，完全不含下游 key 的授权上下文（key id、route group、allowed/denied models），而缓存查找发生在 `proxy.ForwardWithMeta` 的模型白名单校验**之前**——于是受限 key B 只要发一个与 key A 相同的 body，就能在 TTL 内拿到 A 才被允许的模型答案。现在 `responseCacheKey` 额外折入 `responseCacheScope(keyID, routeGroup, allowed, denied)`；同 key 内缓存仍命中，跨 key/改策略即失效。测试：`response_cache_unit_test.go` 新增 scope 敏感性用例，`response_cache_test.go` 新增双 key 集成测试（B 必回源、A 二次 HIT） |
| v4.63.0 | **渠道删除后 GC 不再让故障转移请求凭空消失**：GC 按 `channel_id NOT IN (SELECT id FROM channels)` 清 `proxy_logs`，而一次请求的「存活行」（最后一次尝试）若正好落在被删渠道上就被删掉——同一请求其余尝试行都带 `merged_into` 指向它，于是控制台（只列存活行 `merged_into IS NULL`）把整条请求隐藏，且 `merged_into` 悬空。生产实测 8 个请求因此消失、11 条指针悬空。修复：GC 删完孤儿日志后运行 `proxy_log_merge_repairs`，把每条故障转移链里 id 最大的剩余尝试提升回存活行、其余改指向它（幂等；生产库 ~184ms）；`/admin/jobs` 的 db_gc 摘要显示「修复 N 条故障转移链路」 |
| v4.62.0 | **会话「错误数」不再把故障转移当成多次错误**：`/admin/sessions` 的「错误数」原来对 `proxy_logs` 所有行 `SUM(status>=400)`，而一次请求换渠道重试会留下多行（被跳过的行带 `merged_into`），于是出现「错误数 > 请求数」的荒谬结果——生产实测 6 个会话如此（如某会话 `1 请求 / 3 错误`，某会话 536 请求却报 26 错，全是成功前的换渠道）；现在只按存活行（`merged_into IS NULL`）判定请求最终成败，并沿用控制台统一的失败口径（排除客户端 400/422 与 canceled/pending 的取消/进行中）。修完生产 6 个「错误>请求」会话全部归零 |
| v4.61.1 | **离开未保存页面不再误弹确认 + CI 去抖动**：未保存改动注册表原先在 passive effect 里增删，刚点保存（dirty true→false）或刚输入（false→true）就导航时，守卫仍看到旧状态——刚保存完也会弹「有未保存修改」，CI 较慢的机器上让 `OAuthPanel` 测试间歇性失败（本轮 v4.61.0 的 CI/Release 就因此挂掉）；改为 `useLayoutEffect` 在提交阶段同步增删，并新增回归测试用兄弟组件的 layout effect 断言注册表已更新 |
| v4.61.0 | **会话列表查询不再聚合全库**：`/admin/sessions` 原来用 CTE 一次性把全库 `proxy_logs`（按 request_id 去重）再 JOIN `usage_records` 汇总每个会话，纯 Go sqlite 驱动下要 ~190ms；排序（按最后活动时间）与用量无关，改为「先取当页会话，再只对当页 session_key 汇总用量」（`sessionUsage`），并让 `ChannelIDs`/`Models` 输出排序稳定；同一生产库 190ms → 87ms（limit=200 130ms），6 组筛选（默认/分页/since/搜索/越界 offset）与旧实现结果一致 |
| v4.60.0 | **SSE 终态/失败判定不再被模型正文误触发**：流式响应嗅探原先用裸子串匹配 `[DONE]`、`message_stop`、`response.completed`、`response.failed`，模型正文只要提到这些词（如用户问 Responses API/SSE 时输出 `response.failed`）就会被误判为协议失败或提前判定完成——正常流被记成 failed、截断流被记成 completed 并跳过补帧/重试；现改为按 SSE `event:` 行、`data: [DONE]` 整行与 JSON `type` 字段精确匹配（`sseEventPresent`/`sseDataDone`/`jsonStringFieldValue`），并补 spaced JSON 的 `"type": "error"` 支持 |
| v4.59.0 | **每日摘要投递失败不再吞掉一整天**：v4.58.x 的调度把「有 job_run 记录」等同于「已发送」，webhook/Telegram 偶发失败时那条 `sent:false` 的记录也会被当成上次发送时间 → 整整 24h 不再重试；现在 `lastOutcome` 按 `{"sent":true/false}` 区分尝试与成功投递，失败后 15 分钟重试（`dailySummaryRetry`），并记为 `status=failed` 的 job_run（带错误原因，`/admin/jobs` 可见）；没有配置任何告警渠道时不写空记录、不空转，配置渠道后立即补发 |
| v4.58.1 | **补 v4.58.0：首次到期立即发**：生产 env 里 `ALERT_DAILY_SUMMARY_INTERVAL_SECONDS=0`、配置来自 DB，进程启动后 `SetAlert` 才把 86400s 设进来；v4.58.0 的 arm 对「从未发过」仍等满一个间隔，而每小时更新会不断重启，导致每日摘要实际上永远发不出去。现在 arm 直接按 `dueIn`（从未发送/已超过间隔 → 0）立刻触发首条摘要，之后按 24h 周期；新增 `TestDailySummaryLaterEnableSendsFirstDigest` 覆盖该路径 |
| v4.58.0 | **每日摘要发送时间持久化（重启不再每小时补发）**：`DailySummary` 以前靠进程内 ticker 计间隔，且启用后每次进程启动立刻 `runOnce`；由于每小时巡检都会一键更新重启进程，`每日摘要` 实际上每次部署都被重发（一天好几条），「每日」语义形同虚设。现在把上次发送时间记进 `job_runs`（job=`daily_summary`，`GET /admin/jobs` 也能看到），启动时只有距上次发送 ≥ 间隔（或从未发过）才发送，loop 改成按剩余到期时间 arm 定时器（支持 SetInterval 重算），并删掉旧的 ticker 辅助 |
| v4.57.0 | **每日摘要失败数改用真实请求日志统计**：v4.56.0 的用量摘要把「2xx/4xx/5xx」取自 `usage_records`，但该表只落可计费的 2xx 请求（生产 5807 条全是 200），失败数永远是 0，会把当天真实的失败请求藏掉。现在请求总数与失败数改用 `ProxyLogStore.FailRate(since)`（与 `request_fail_rate` 告警同口径：排除客户端 400/422 与 canceled），摘要行变成 `近24小时请求: N（失败 M）`；token/花费/缓存/耗时仍取 `usage_records` 汇总 |
| v4.56.0 | **每日摘要新增近 24h 用量/花费/提示缓存命中摘要**：每日摘要（`alert_daily_summary_interval_seconds`，生产每天推 TG）此前只报渠道健康计数，看不出当天用了多少 token / 花了多少钱 / 提示缓存命中率。现在在渠道健康行后追加「近24小时请求（2xx/4xx/5xx）· Token（prompt/completion/合计）· 提示缓存命中%（读取 tokens）· 估算花费 · 成功请求平均耗时」，数据来自现有 `UsageStore.SummarySince`；窗口内无请求时不输出摘要段（不打印零值）。生产这些模型缓存读取占 prompt 约 88%，缓存失效会先体现在费用而非失败率上 |
| v4.55.0 | **流中断错误帧按下游协议输出**：上游流被截断（没收到 `finish_reason`/`[DONE]`/`message_stop`/`response.completed`）时，网关补发的错误帧此前固定是 OpenAI chat 形状的 `data: {"error":...}`。对 `/v1/messages`（Anthropic）客户端该帧被 SDK 忽略——缺 `event: error` 和 `{"type":"error","error":{...}}` 信封；对 `/v1/responses` 客户端也不是合法错误事件（应为 `event: error` + `type/code/message/param`）。现在按客户端协议选帧：Anthropic→`event: error`+`{"type":"error","error":{"type":"api_error",...}}`，Responses→`event: error`+`{"type":"error","code":"stream_interrupted",...}`，chat/completions 保持原帧；翻译路径（OpenAI→Anthropic、Chat→Responses）本就会发各自协议的 failed 事件，不受影响 |
| v4.54.0 | **Anthropic→OpenAI 流式终态 usage 继承 message_start 输入侧**：Anthropic 流只在 `message_start` 里带 `input_tokens`/`cache_read_input_tokens`/`cache_creation_input_tokens`，`message_delta` 通常只给 `output_tokens`。此前翻译成 OpenAI 流时，终态 chunk 的 usage 会写成 `prompt_tokens:0` 且缺 `total_tokens`（本地 tee 因零值跳过合并仍能正确计费，但下游客户端看到的终态用量是残的）。现在翻译器记住 `message_start` 的 prompt/cache 计数，`message_delta` 缺省时回填并补 `total_tokens`；`message_start` 仅有 cache 计数（prompt=0）时也不再丢弃 |
| v4.53.0 | **流式并行 tool call 复用 index 修复 + usage 计数容错**：部分 OpenAI 兼容上游把多个并行 tool call 都塞在 `index=0`（或干脆不带 index），只靠 `id` 区分调用。新增 `toolCallDeltaStartsAnotherCall`（id 变化、或参数已开始后 name 变化即视为新调用），在 Anthropic 流式翻译（`tool_use` 新 block）、Responses 流式翻译（新 `function_call` item）、`aggregateChatStream`（新 tool_call slot）三处按 id 重绑 index，避免第二个调用的参数被拼进第一个或整段丢失；usage 解析新增 `tokenCount` 自定义类型，容忍 `12.0`、`"12"` 这类非整数计数与非法/负值（坏字段归 0 不再让整个 usage 反序列化失败而丢掉计费） |
| v4.52.0 | **CI 稳定性 + Anthropic 错误信封加固**：`TestLoginLockoutIsPerClientNotGlobal` 改为统计整轮 150 次洪泛的拒绝率（≥75%）且尾部 10 次至少 8 次 429，不再断言「第 150 次恰好 429」——race 慢跑时 per-IP 桶 30/min 会 refill 出 token，边界上偶发 401 会把 tag CI 的 race job 卡挂（v4.51.0 发布时真实踩到，rerun 才过）；错误信封改写响应体时顺手清掉 `Content-Encoding`/`Content-Range`/`Content-Length` 等旧响应体头，避免上游压缩错误被二次解码，补 1 个测试 |
| v4.51.0 | **Anthropic 端点错误响应统一为 Anthropic 错误信封**：`/v1/messages` 与 `/v1/messages/count_tokens` 上所有 `status >= 400` 的响应（本地校验/鉴权/限流/路由失败、上游 OpenAI/new-api 错误、纯文本 401/404）统一重写为 `{"type":"error","error":{"type":"<not_found_error 等>","message":"..."}}`，按状态码映射 Anthropic 错误类型并保留上游 message；已是合法 Anthropic 信封的上游错误原样透传，200 流式响应不受影响。修掉 Anthropic SDK / Claude Code 这类客户端无法按错误类型区分 401/404/429 的问题（由冷门项目 llm-gateway-conformance 的 `gwcheck.py` 对生产实测发现） |
| v4.50.0 | **流式内容判定补齐 refusal/reasoning/audio**：`classifyStreamFrames` 把 `delta.refusal`/`delta.reasoning`/`delta.audio` 视为真实内容，拒答流不再被当作空响应重试；`aggregateChatStream` 聚合 `message.refusal`（纯拒答 content=null）与 `reasoning` 别名 |
| v4.49.0 | **Responses 拒答内容保留**：chat 上游 `message.refusal` / `delta.refusal` 翻译为 Responses message item 的 `refusal` content part（非流式 + 流式 `response.refusal.delta`/`.done` 事件），不再丢成空消息；纯拒答流不生成空 `output_text` 消息 |
| v4.48.0 | **流式请求改写保留大整数精度**：注入 `stream_options.include_usage` 与渠道强制 `stream` 改写改用 `map[string]json.RawMessage` 只动目标字段，`seed`/工具 schema 中的 64 位整数不再经 float64 丢精度；已带 `include_usage` 时不再整包重写 |
| v4.47.0 | **Anthropic 工具语义补齐**：① 工具定义双向透传 `strict`（chat→Anthropic 的 `function.strict`、Anthropic→chat 的 `tool.strict`，未设置不补字段）。② `parallel_tool_calls: false` → Anthropic `tool_choice.disable_parallel_tool_use: true`（无 tool_choice 补 `auto`，`none` 除外）；反向 `disable_parallel_tool_use: true` → `parallel_tool_calls: false` |
| v4.46.0 | **翻译层 token 上限别名 + 图片透传**：① chat→Anthropic 与 chat→Gemini 按 `max_tokens → max_completion_tokens → max_output_tokens` 取第一个正数（不再忽略现代 SDK 的 `max_completion_tokens` 回落到默认上限，别名不外泄）。② chat→Anthropic 的 user/assistant/tool content 数组里 `image_url` 转 Anthropic `image` block（data URL→base64 source、http(s)→url source，`image/jpg`→`image/jpeg`），有图时 user 与带图 `tool_result` 都发 content blocks 数组；chat→Gemini 的 `image_url` 转 `inlineData`/`fileData`。③ Anthropic→OpenAI Chat 的 `image` block 转 `image_url`（base64→data URL、url 原样），不再只取 text |
| v4.45.0 | **Responses 自定义工具（custom / freeform）跨 chat 翻译 + Anthropic 初始工具参数**：① `custom` 工具（如 Codex 的 `apply_patch`）不再被当 dropped：请求侧包装成单字符串参数 `input` 的 chat function，`tool_choice:{"type":"custom",…}` 同步映射；历史里的 `custom_tool_call` / `custom_tool_call_output` 转成 assistant `tool_calls` / `tool` 消息（与并行调用一起折叠），`*_call_output` 的 `output` 也接受 content parts 数组。② 响应侧经 `ResponseWithCustomTools` / `StreamWithCustomTools` 透传 custom 工具名：非流输出 `custom_tool_call` item（拆出 freeform `input`），流式发 `response.custom_tool_call_input.delta` / `.done` 与 `custom_tool_call` 的 `output_item.added/done`；有 custom 工具时等拿到 name 再分类，普通 function 照旧流式。③ `AnthropicToOpenAIStream` 转发 `content_block_start` 里非空的 `input`（兼容不发 `input_json_delta` 的 Anthropic 兼容上游）。参考 new-api #8520 / gpt-load #997、bifrost #9824 |
| v4.44.0 | **Responses 并行工具调用合并 + 截断标记 incomplete + usage 明细**：① `responsesInputToMessages` 把相邻 `function_call` 折叠进同一 assistant 消息的 `tool_calls`（并行调用不再拆成多个 assistant turn，chat 上游不再 400、Anthropic 不再缺紧邻 `tool_result`）；`role:"tool"` message 带 `tool_call_id`。② `finish_reason: length/content_filter` → Responses `status:"incomplete"` + `incomplete_details`（`max_output_tokens` / `content_filter`），输出 item 同步 `incomplete`，流式改发 `response.incomplete`（不再 `response.completed`）。③ 新增 `chatUsageToResponsesUsage`：流式/非流统一 output usage 形状，保留 `cached_tokens` 与 `reasoning_tokens` 明细。④ Anthropic `stop_reason:"refusal"` → `finish_reason:"content_filter"`。⑤ 上下文估算 data URI 正则支持 `;BASE64` 大小写与 URL-safe base64（`-_`） |
| v4.43.0 | **翻译层流完整性 + reasoning 透传 + SOCKS5 代理**：① Responses 翻译不再丢 reasoning（`ChatToResponses` 输出 reasoning item；`ChatStreamToResponsesStream` 发 `response.reasoning_summary_*` 事件），工具轮也不再吞正文；Anthropic → OpenAI 非流/流把 `thinking` 转成 `reasoning_content`。② 译流不再伪造完成：Responses 流截断改发 `response.failed`；Anthropic/Gemini → OpenAI 截断不再补 `[DONE]`（交给投递层追加带 `status:502` 的 `stream_interrupted` 帧并记 `failed`）；OpenAI → Anthropic 截断/流内错误帧改发 Anthropic `event: error`，不再合成 `message_stop`；Anthropic 流内 `error` 事件转 OpenAI 错误帧（不再被吞成 `[DONE]`）。③ 投递层识别 `response.failed` / `"type":"error"` / `"error":{` 协议失败事件：记 `failed`、不重复追加 `stream_interrupted`。④ `convertSuccessBody` 翻译分支补上 chat 守卫（`normalizeStreamErrorFrames` + DSML `StreamGuard` + `duplicateReasoningGuard`；非流 `RepairCompletion` + `isDuplicateReasoningCompletion`），Responses/Anthropic 客户端经过 chat 翻译也能命中 v4.42.0 兜底。⑤ 出站代理支持 `socks5://` / `socks5h://`（可带 userinfo 认证，代理跳同样过主机/IP 白名单；参考 tbphp/gpt-load #1044） |
| v4.42.0 | **「thinking 复制进正文 + 工具调用丢失」兜底**：识别「`content` 等于 `reasoning_content` 且无 `tool_calls`、`finish_reason=stop`」的上游故障。非流式/聚合流/合成流命中 `ErrDuplicateReasoning` 直接 failover（member 级冷却，打光后 502 明确报错）；流式新增 `duplicateReasoningGuard`：thinking 照常实时下发，正文在「仍是推理前缀」时先扣住，分叉或出现 tool_calls 就原序放行，若收尾仍是复制体则丢弃假正文+finish+`[DONE]` 并以无终止事件结束（aionrs 判 FailedEmpty 自动重试），同时该 member 冷却 5 分钟、不累计渠道自动禁用、`proxy_logs.error_brief=duplicate_reasoning_content`，且 `StreamAnomaly` 时不追加通用 `stream_interrupted` 帧、成功路径不清冷却/不绑 sticky |
| v4.41.0 | **出错就换个遍（全候选轮询 failover，默认关）**：新增运行时开关 `exhaust_channel_failover_enabled` 与可选预算 `failover_budget_seconds`（0 = 不额外限时，0–86400，迁移 166）。打开后可安全重放的请求不再受 `retry_times`/路由覆盖/团队限次限制：以 渠道×真实模型（member）为最小单位，失败只淘汰当前 member 并保持同站优先（同站其它模型变体先试，再换下一站），直到成功、候选打光、超预算或 500 次安全上限；轮询下每个 (渠道, real, key) 只打一次（`channel_retry_times` 归零，不同 key 仍各试一次）。只有连接阶段失败（DNS/拨号/代理 CONNECT/TLS）、401、`account_error`、`upstream_probe_blocked`、无凭据整站短路，其余全部 member 级；`attemptDeadlineFired` 按该 member 失败续走。200 SSE 首帧即 `data: {"error":...}` 且尚无内容时识别为该候选失败并换站（`firstFrameStreamError`，普通模式也生效）。防放大：单请求内同渠道失败/自动禁用计数最多 +1、请求型 4xx（400/413/415/422）不写冷却、同 (渠道, real) 重复 member 只打一次。控制台：设置 → 运行参数 → 跨渠道故障转移新增开关与预算输入框 |
| `9b69882` | **自动 Prompt 缓存注入 `auto_prompt_cache`**：渠道级 JSON，原生 Anthropic 渠道自动在 system 末块、最后一个 tool、最后一条 user 消息写 `cache_control: {type:"ephemeral"}`；`min_bytes` 以下不注入（参考 LiteLLM 的 `cache_control_injection_points`、Portkey 自动缓存） |
| `9b69882` | **成本感知路由 `routing_mode = cost`**：按 member 计费层价格（规则 → 模型元数据，1 分钟缓存）× 请求估算 token 算成本，权重 = `权重 × 最便宜/该 member`；无价格的 member 保留一半权重，全部无价格退回加权随机（参考 Portkey cost routing、LiteLLM lowest-cost router） |
| `9b69882` | **无 usage 的 2xx 不再免费**：上游 2xx 却没有任何 usage 块时，用 prompt 估算 + 写出字节数计费并标 `estimated`（此前只有流中断才估算） |
| `9b69882` | **能力感知路由**：请求带 `image`/`audio`/`video`/`file` 时，若模型的**人工/目录**能力行明确缺该模态就跳过该 member；分类器/发现行忽略，未标注的视觉模型不受影响（参考 bifrost model capabilities） |
| `9b69882` | **gzip/deflate 请求体**：压缩请求体按解压后大小套用 `max_request_body_bytes`，转发前去掉 `Content-Encoding`；未知编码 400 |
| v4.9.1 | **花费窗口告警 `spend_window`**：告警规则新增指标，窗口内 `usage_records.cost` 之和超阈值就触发，详情带请求数/token/最烧钱的模型（参考 LiteLLM budget 告警） |
| v4.9.1 | **模态自动标注**：`ClassifyModalities` 按模型家族名推断 `input_modalities`，能力感知路由在模型没有人工能力行时用家族表兜底 —— 视觉模型照常放行、纯文本模型提前跳过，不用逐个手填 |
| v4.9.1 | **精确响应缓存**：`RELAY_RESPONSE_CACHE_SECONDS` 打开后，字节相同的非流式请求在 TTL 内直接回放内存响应，不调上游、不计 token、`billing_status = cached`，响应头 `X-Meta-Cache: HIT/MISS`；只缓存 `temperature` 为 0/缺省的文本接口，`X-Meta-Cache-Control: no-store` 可单次绕过 |
| v4.10.0 | **上游账户级错误 `account_error`**：403/402/429 且文案是 `insufficient_quota` / `预扣费额度失败` / `余额不足` / `link_required` / `account suspended` → 归为可重试（换下一个渠道）、不重试同一个 key、整个渠道长冷却 30 分钟（Retry-After 更长时听它的）；控制台多一个错误类 |
| v4.10.0 | **并发相同请求合并（singleflight）**：`RELAY_REQUEST_COALESCE=true`（需先开响应缓存）后，同一个缓存键的并发未命中只有第一个打上游，其余等它的结果回放（`X-Meta-Cache: HIT`、`billing_status=cached`、0 token）；leader 失败时跟随者各自回退到自己请求 |
| v4.10.0 | **`/metrics` 新增计数 + 清缓存接口**：`meta_gateway_response_cache_requests_total{result}`、`meta_gateway_routing_decisions_total{mode}`、`meta_gateway_upstream_account_errors_total{status}`；`POST /admin/response-cache/clear` 清空精确响应缓存 |
| v4.10.0 | **OpenAI `prompt_cache_key` 自动注入**：渠道 `auto_prompt_cache` 策略里加 `"prompt_cache_key": true` 后，OpenAI 协议渠道在请求没带该字段时按静态前缀（system/instructions/tools/首条消息）hash 注入；客户端自带的不覆盖 |
| v4.11.0 | **响应缓存可观测 + 控制台卡片**：新增 `GET /admin/response-cache/stats`（命中率/命中数/未命中数/有效条目/估算省下 token），Dashboard 加「响应缓存」卡片（15s 刷新）和「清空缓存」按钮，不用再手敲 curl；命中口径与 `/metrics` 一致（含 singleflight 回放） |
| v4.11.0 | **model_change 待处理项分诊**：变更面板加「信号」筛选（反复上下线/稳定/无候选/有候选）和「全选当前筛选（N）/清空选择」，配合已有批量忽略/替换/丢弃，把大量 pending removals 按证据分桶后一键批处理 |
| v4.12.0 | **流式响应缓存 + 流式 singleflight**：响应缓存覆盖 SSE（边转发边 tee，完整送达才落缓存）；命中回放原始 SSE、`X-Meta-Cache: HIT`、0 token；从 SSE usage 事件累计省下 token |
| v4.12.0 | **model_not_found 文案扩展 + text-only 自动学习**：新增 `is not available for this group`/`Неизвестная модель`/`模型不存在` 等匹配；上游 400 说 `is text-only` 时自动落 `learned` 能力行（text-only），后续多模态请求直接跳过 |
| v4.12.0 | **429 正文限流提示解析**：从「请 2 秒后重试」「1分钟内最多请求10次」「retry after 5s」等正文抽冷却时长（1 秒~10 分钟），作为冷却下限 |
| v4.12.0 | **客户端取消不计失败**：`completion_outcome=canceled` 的 502 不再计入 `FailRate`/失败渠道/失败文案排行与失败率告警 |
| v4.13.0 | **请求参数自适应**：上游 400/422 点名拒绝可选参数时自动删除并同 key 重试一次；`max_tokens` 上限自动 clamp 并持久化学习；`max_tokens` ↔ `max_completion_tokens` 自动改名 |
| v4.13.0 | **请求/响应正文留存 + 重放**：`proxy_log_bodies` 表 + `RELAY_BODY_CAPTURE_MODE=off/failures_only/all`、截断上限与保留天数；日志详情两栏正文 + 诊断重放（不影响健康/不计费） |
| v4.13.0 | **模型级冷却（member × model）**：仅针对某模型无可用渠道的失败只冷却该成员的该模型，不再连带整条渠道；成功即清除 |
| v4.13.0 | **会话用量视角**：`GET /admin/sessions` 按 `session_key` 聚合请求/token/花费/缓存/渠道/模型；日志页新增「会话」页签与明细 |
| v4.13.0 | **上游限流响应头留痕**：解析 `x-ratelimit-*`/`anthropic-ratelimit-*`/`retry-after` 并按渠道×模型展示（纯观测，不主动限流） |
| v4.14.0 | **目录参考价估算**：没有显式计费规则时回退到 `price_quotes` 最近有效参考价估算花费，`billing_status=estimated` 且 evidence 标明来源；`RELAY_CATALOG_PRICE_ESTIMATE` 可关 |
| v4.14.0 | **SSE 终止信号判定**：嗅探 `[DONE]`/`finish_reason`/`stop_reason`/`message_stop`/`response.completed`，完整回答后客户端断开不再误记 `canceled` |
| v4.14.0 | **响应缓存可观测升级**：跳过原因计数（temperature/no-store/路径/无效）+ `started_at`；`RELAY_RESPONSE_CACHE_ALLOW_SAMPLING` 可选允许采样请求命中 |
| v4.14.0 | **多模态能力学习**：解析模态拒绝文案/请求携带模态，收窄 `input_modalities`/`output_modalities`（`source=learned`，不覆盖 manual） |
| v4.14.0 | **推理首字超时放宽 + 总耗时**：带 reasoning 字段的请求默认首字超时 ×3（`RELAY_REASONING_FIRST_BYTE_MULTIPLIER`）；`proxy_logs.total_ms` 记录完整请求耗时；渠道弹窗加模板按钮 |
| v4.15.0 | **目录参考价变体匹配**：大小写/去 provider 前缀/带分隔符前后缀变体回退匹配（最长优先），evidence 记 `reference_model` + `match_kind`；新增 `GET /admin/model-pricing/unmatched` 与 Dashboard 未匹配清单卡片 |
| v4.15.0 | **4xx 错误摘要兜底**：非 retryable 4xx 的 `error_brief` 从 `error_detail` 提清洗摘要（JSON message/去 HTML/控字/截断 120 字）或归为 account/model/modality/content 类别 |
| v4.15.0 | **推理响应头超时对齐**：`OUTBOUND_SLOW_HEADER_TIMEOUT_SECONDS`（默认 180s）长 header client；推理请求或渠道 timeout_policy 超过默认 header 超时时自动选用，普通流量仍走 60s client |
| v4.15.0 | **缓存命中也写请求日志**：回放命中补写 `proxy_logs`（`cache_hit=1`，迁移 154）+ 日志页「缓存」标签/「仅缓存命中」筛选 + 会话聚合忽略 channel 0 |
| v4.15.0 | **渠道超时诊断卡**：`GET /admin/channels/{id}/diagnostics` 按渠道×模型聚合 header/first-byte 超时、流中断、空响应与 p50/p95；渠道详情卡片 + 一键套用 90s/300s 模板 |
| v4.16.0 | **未匹配参考价清单按上游模型聚合**：`COALESCE(upstream_model, model)` 分组并返回 `requested_models` 别名，修正别名误报；Dashboard 卡片显示「上游模型 + 请求别名」 |
| v4.16.0 | **历史用量回填 + 计费覆盖率卡**：`POST /admin/usage/estimate-backfill`（幂等，只改 unpriced→estimated）+ `GET /admin/usage/billing-summary`；Dashboard 展示已结算/估算/未计价/缓存合并占比与回填按钮 |
| v4.16.0 | **反测活拦截换渠道重试**：上游 `anti_probe_blocked`/反测活文案归类为 `upstream_probe_blocked` 并换下一个渠道重试；不冷却、不禁用渠道 |
| v4.16.0 | **启动清理僵死 pending**：启动时把超 15 分钟的 `completion_outcome=pending` 标成 `canceled`，日志详情显式展示 pending/canceled 标签 |
| v4.16.0 | **并发合并与缓存命中分开统计**：合并等待者 `X-Meta-Cache: COALESCED`、新增 `coalesced` 计数/日志列（迁移 155）/筛选/badge，不再计入缓存命中 |
| v4.17.0 | **决策快照压缩**：`decision_snapshots.payload` >1KB 自动 gzip，读取透明解压，旧行兼容；DB 里 84MB 快照预计缩到 ~1/10 |
| v4.17.0 | **历史未计价用量自动回填**：启动时 + 每次 discovery 刷新后自动跑目录参考价回填（幂等、10 分钟节流），手动按钮回填后同步失效用量查询 |
| v4.17.0 | **`probe_disabled` 覆盖批量 discovery 刷新**：`RefreshAll` 跳过被标记关闭自动探测的渠道，返回 `skipped_count`；手动单渠道刷新仍可用 |
| v4.17.0 | **客户端取消记 499**：响应头前取消由 502 改为 499 + `client_canceled`，流中途取消保持 200；错误目录同步映射 |
| v4.17.0 | **告警事件留痕**：迁移 156 `alert_events` 表，落库规则/指标/送达状态，重启恢复冷却；`GET /admin/alert-rules/events` + 面板「最近告警」 |
| v4.17.0 | **日志模型筛选匹配上游模型**：`proxy-logs?model=` 同时匹配 `model` 和 `upstream_model` |
| v4.18.0 | **历史决策快照压缩回填**：GC 内置压缩旧明文快照并顺带 VACUUM，`GCResult.decision_snapshots_compressed`；生产 84.8MB → 9.4MB，备份同步变小 |
| v4.18.0 | **配置态探测竞态不再记失败**：`channel_disabled`/`channel_not_found` 及禁用后返回的探测结果不计失败、不写健康历史，可用率汇总过滤历史脏数据 |
| v4.18.0 | **告警同值重复通知抑制**：`alert_rules.repeat_after_seconds`（迁移 157），内容不变时按更长间隔提醒，变化仍按冷却；规则编辑器可配 |
| v4.18.0 | **告警事件接口筛选 + 面板消息**：`/admin/alert-rules/events?rule_id=` 过滤，「最近告警」展示完整 message + 规则下拉筛选 |
| v4.18.0 | **0-token 未计价用量归零**：无 token 的 unpriced 记录统一结算为 settled/0 成本（zero_tokens），回填与新写入均生效 |
| v4.19.0 | **健康历史瘦身 + 清历史假失败**：迁移 158 删除未使用的 `idx_health_history_kind` 索引；GC 清理 `channel_disabled`/`channel_not_found` 假失败行（`channel_health_false_failures`），`Recent` 同步过滤 |
| v4.19.0 | **探活日志降噪**：访问日志跳过成功的 `/healthz`、`/readyz` 探测（非 2xx 仍记录，metrics 不变） |
| v4.19.0 | **告警面板补全**：未发送事件显示 `delivery_error` 原因，规则行显示重复间隔徽标 |
| v4.20.0 | **健康历史成功样本提前清理**：`HEALTH_HISTORY_OK_RETENTION_DAYS`（默认 7 天，0 关闭）让每日 sweep 删除早于该窗口的 `ok=1` 探针，失败记录仍保留 90 天 |
| v4.20.0 | **路由决策快照瘦身**：快照候选只保留渠道 id/name、member id、上游模型、分数/原因等前端用到的字段，单条从 ~70KB 降到几 KB |
| v4.20.0 | **健康探测自适应降频**：连续健康 3 次后探测间隔翻倍、6 次后拉到上限 `health_sweep_max_interval_seconds`（默认 900s，迁移 159），失败立即回到基础间隔 |
| v4.20.0 | **第三方快照同步退避 + 日志降噪**：失败后按 15m/1h/6h 退避重试，同一错误只 WARN 一次，恢复写 INFO；状态里带 `next_retry_at` |
| v4.20.0 | **备份总量预算**：`BACKUP_MAX_TOTAL_MB`（默认 512MB，0 关闭）超预算自动删最旧备份，保留至少最新一份 |
| v4.20.1 | **修复备份预算接线**：自更新/管理两条构造路径统一走 `backup.NewFromConfig`，预算真正生效 |
| v4.21.0 | **旧决策快照回填瘦身**：GC 把 v4.20.0 之前的完整 channel/member 快照投影为 slim 候选并重压缩，已瘦身行跳过（幂等） |
| v4.21.0 | **model_change 抖动抑制**：`flap_count >= 2` 的模型移除直接记 `ignored`、不再生成 pending 提醒，存量 pending 也被自动忽略 |
| v4.21.0 | **model_change 告警默认每天一次**：迁移 160 把 `model_change_*` 规则的重复间隔从 0 调到 86400 秒 |
| v4.21.0 | **定时发现与探活去重**：`discovery_cron` 改为静默对账，不写健康历史、不覆盖渠道状态，自动禁用渠道交给恢复循环 |
| v4.21.0 | **`proxy_logs` 保留期**：`PROXY_LOG_RETENTION_DAYS`（默认 90 天，0 关闭）每日清理旧日志、正文留存与 FTS 索引 |
| v4.22.0 | **model_change 告警遵循规则窗口**：只统计窗口内新检测的 pending 移除，旧的 pending 留在面板里不再每次评估重复告警 |
| v4.22.0 | **渠道探测告警确认**：`channel_error` 需连续 2 次探测失败；可用性告警窗口内至少 2 次失败样本才参与，单次抖动不再拉响两条告警 |
| v4.22.0 | **部分 key 发现合并快照**：`PartialDiscovery` 时并回上一轮模型，key 临时失败不再误删 `models_csv`/`discovered_models` 或生成假移除 |
| v4.22.0 | **客户端 4xx 不计入失败统计**：`FailRate`/失败渠道/失败摘要/「仅失败」筛选排除上游 400/422，日志与状态筛选仍可见 |
| v4.22.0 | **GC 清理过期报价与陈旧公告**：删除已过期且未被计费规则引用的 `price_quotes`，清理 90 天未再抓取的 `site_announcements` |
| v4.23.0 | **渠道×模型黑名单过期**：`MODEL_BLOCK_RETENTION_DAYS`（默认 7 天，0 关闭）每日清理过期 `channel_model_blocks`，一次 404 不再永久屏蔽 |
| v4.23.0 | **探活反测活拦截不算模型失败**：4xx 反测活拦截保留 `probe_results` 但不写 `model_health` 失败、不计入自动禁用连击；超过 24h 的模型健康状态视为未知 |
| v4.23.0 | **模型移除告警只算已确认缺失**：`windowedModelChanges` 要求 `miss_count >= 3`，单次快照抖动不再告警 |
| v4.23.0 | **每日维护补齐清理**：sweep 自动执行审计清理（沿用 runtime 配置）并清理过期 probe 历史与已撤销 model-unify 批次 |
| v4.23.0 | **空模型列表保护**：上游 `/v1/models` 返回空列表时保留上一轮快照，不再清空 `models_csv` 或批量生成移除记录 |
| v4.24.0 | **慢探测与真实错误分离**：新增 `channels.last_probe_verdict`（迁移 161 回填 `probe_slow`），`last_probe_error` 只保留真实失败，概览接口返回 verdict |
| v4.24.0 | **长期 pending 模型变更自动忽略**：`MODEL_CHANGE_STALE_DAYS`（默认 7 天，0 关闭）sweep 把超期 pending 移除翻成 `ignored`，不动路由 |
| v4.24.0 | **后台任务运行记录**：`job_runs` 表 + `GET /admin/jobs`，记录 GC/discovery/健康探测/站点探测/余额 sweep/目录同步/备份的运行结果，`JOB_RUN_RETENTION_DAYS` 默认 14 天清理 |
| v4.25.0 | **健康探测任务记录按轮聚合**：健康 sweep 不再每渠道每探测写一条 `job_runs`（之前稳态约 2200 行/天），改为每 5 分钟聚合一条摘要（探测数/正常/异常/失败清单），失败探测会反映到任务状态 |
| v4.25.0 | **`/admin/jobs` 支持 `?job=` / `?status=` 过滤**，`discovery_refresh` 摘要新增失败渠道清单（`failures`）并输出失败日志 |
| v4.25.0 | **控制台「后台任务」页签**：展示各任务最近一次与最近运行（状态/耗时/摘要，可按任务与状态筛选）；GC 上次结果重启后从 `job_runs` 兜底回显，维护卡片删除总数补齐全部计数项 |
| v4.25.0 | **渠道详情展示 `last_probe_verdict`**：慢探测不再被隐藏，前端类型补全并去掉 `probe_slow` 特判 |
| v4.26.0 | **探测失败退避降频**：健康 sweep 的间隔不再只按连续健康递增，连续失败也对称退避（基础→2x→封顶），坏渠道不再比好渠道被探测得更频繁，避免高频打扰已封号/失效的上游 |
| v4.26.0 | **清理旧版逐渠道探测记录**：迁移 163 删除 v4.24 遗留的 `job_runs` 逐渠道 `health_sweep` 行，历史只保留聚合格式 |
| v4.27.0 | **健康 sweep 整轮状态改为多数失败才判 failed**：单个长期坏渠道不再让任务面板永久飘红，仅当失败探测超过半数才记 failed，少量失败仍进摘要 `failures` |
| v4.27.0 | **探测被拦归类 `probe_forbidden`**：上游 `/v1/models` 返回拦截页（403 Forbidden / Cloudflare 挑战 / 验证码等）时不再误报 `invalid_payload`，且不触发 `channel_error` 告警、健康探测退避拉到 1 小时，避免持续敲一扇正在拒绝探测的门（降噪 + 降低反测活/封号风险） |
| v4.28.0 | **model_change 告警 repeat 抑制改用内容指纹**：`repeat_after_seconds` 不再比对含「连续缺失 N 次」的 message（miss_count 持续涨导致 message 一直变、抑制失效、每小时重发），改比对「被移除的 channel+model 集合」指纹，同一批模型只告警一次 |
| v4.29.0 | **model_change 告警指纹降到渠道粒度**：内容指纹从「channel+model 集合」改为「受影响渠道的去重集合」，目录天天在变的公益站渠道持续掉模型时不再每小时重发（~100 条/天 → ~2 条/天），新增受影响渠道才重新告警 |
| v4.29.0 | **第三方目录 404/410 视为永久下线**：站点观测第三方快照目录回答 404/410 时返回 `permanentlyGoneError`，重试退避拉到 24 小时且不递增失败计数，不再每 6 小时敲一扇已经关掉的门 |
| v4.29.1 | **model_change 告警重启后不再误重发一次**：启动恢复 repeat 键时对 model_change 规则直接重算内容指纹（而非取含窗口计数的 message），修复每次重启/更新后首个 Tick 误重发一次的问题 |
| v4.29.2 | **第三方目录 403 也按 24h 退避**：`getBody` 非 2xx 统一返回 `probeStatusError`（带状态码），目录同步对 403/404/410 一律 24h 退避、不递增失败计数（实测 watchbot 对探测 UA 返 403），其余瞬时错误仍走阶梯退避 |
| v4.30.0 | **channel_error / channel_availability 告警的 repeat 抑制改用受影响渠道集合指纹**：文案里的连续失败次数 / 最近探测时间 / 可用性百分比每轮探测都在变，导致 `repeat_after_seconds` 失效（生产里 rule 2 每 30 分钟、rule 3 每小时重发）；改为按受影响渠道去重集合比对，同一批坏渠道在重复窗口内只告警一次，出现新坏渠道立刻告警；重启恢复时同步重算这两类指纹 |
| v4.31.0 | **account_error 冷却阶梯升级 + 截断的 SSE 流记 failed 并补流内 error 帧**：连续 account_error（额度耗尽的账号）冷却 30m → 1h → 2h → 4h → 8h → 16h → 24h 封顶，成功清零（不再每半小时被重新选中一次）；SSE 流结束时必须看到终止信号才算 ok，没终止信号的截断流（干净 EOF/读卡住）记 failed 并追加 `data: {"error":{...,"code":"stream_interrupted"}}` 让 OpenAI SDK 抛错（客户端取消不写） |
| v4.32.0 | **account_error 冷却整个渠道的所有 member + 不再计入连续失败（不自动禁用）**：account_error 是账号级失败，之前冷却只写到被命中的那一行 `route_members`（同渠道兄弟 member、其他 route 的 member 仍 `eligible:true`，下一个请求照样选回死账号再 403；生产 ch34 实锤 13:51→14:03、15:36→15:44）。新增 `RouteMemberStore.CoolByChannel` 把该 channel 所有 route 的所有 member 一起冷却（`fail_count` 沿用过期重置语义）；且 account_error 不再调 `recordChannelFailure`（不累 `consecutive_failures`、不触发 auto_disable 告警）——额度耗尽由 30m→24h 阶梯冷却兜底，恢复后自然回池，符合「降权不禁用」 |
| v4.33.0 | **健康巡检降噪三件套**：① `probe_slow` 抖动去抖——Degraded ↔ Operational 需连续 2 次采样才翻转（Error 立即），不再因单次慢采样反复发「渠道性能降级/恢复」Telegram（24h 全站 138 次翻转、ch27 一家 57 次，29 段降级里 25 段只慢 1 次）；② `health_sweep` 的 job_runs 加最小样本门槛（`probed>=3` 才判 failed），不再出现「1 of 1 probes failed」把整轮标红；③ 清除单个 route member 健康时若其 `last_error=account_error`，顺带清同 channel 所有 account_error 成员（v4.32.0 全渠道冷却后点一次就能放出渠道） |
| v4.34.0 | **model_change 告警指纹不再随 24h 窗口滚动**：指纹改用「全部 pending+confirmed removed 变更的渠道集合」（不看窗口），修复窗口滚动导致 `repeat_after_seconds=86400` 失效、同批渠道每小时重发（12-17 一天 13 轮 26 条，占当天全部告警）；顺带 `PruneSiteProbe` 清掉超期未刷新的 `site_probe_external` 陈旧快照（watchbot 403 后 122 行挂了一个多月还标 fresh） |
| v4.40.0 | **流内错误帧补数字状态码**：chat/completions SSE 上游中途补的 `data: {"error":...}` 帧若没有数字型 code/status 就补 `"status":502`（限流线索→429、超时线索→504），其余字段原样；已带数字状态 / `error:null` / 非错误事件逐字节透传；网关自己的 `stream_interrupted` 断流帧也加 `"status":502`，按数字状态分类的客户端不再归成 UNKNOWN_UPSTREAM_ERROR |
| v4.39.1 | **DSML 修复误伤：正文引用标记不再被截断**：触发判定从「出现标记」收紧为「出现真实 DSML 标签」（标记前为 `<`/`</` 且后接 ` invoke`/` parameter`/` calls`/` function_calls` 关键字，流式允许关键字前缀），跨 chunk 切分把 `<`/`</` 与标记前缀一起回握；修复 v4.39.0 把「解释 DSML 时引用标记」误判为泄露、导致回复在引用处截断的回归 |
| v4.39.0 | **畸形 DSML tool-call 泄露修复（流式 + 非流式）**：新增 `internal/dsml` 包。上游模型偶发把 DSML 标记（`U+FF5C` 全角竖线）当正文写进 `content`/`reasoning_content`（含孤儿闭标签链、`finish_reason=stop` 无 `tool_calls`）时，`RepairCompletion` 解析完整 `invoke` 恢复标准 `tool_calls` + `finish_reason=tool_calls` 并只保留标记前散文；`NewStreamGuard` 跨 chunk 嗅探标记并在流末补发 tool_calls delta（无 invoke 则 stop 收尾），干净流逐字节原样透传；集成在聚合/合成/非流转换与 chat 流式，修复后空回复仍走 failover |
| v4.38.0 | **出站丢弃空 text part + Chat↔Responses 保留 cache 控制内核**：① 对标 axonhub #3215，`ResponsesToChat` 多模态分支不再外泄 `{"type":"text","text":""}`，`ChatToAnthropicMessages` 不再生成空 text 块/`content:""`（空 assistant/空 user/无可用工具轮跳过），防严格上游 400；② 对标 new-api #8376，`responsesRequest` 加 `prompt_cache_options`，`ResponsesToChat` 从结构化缓存提示推导 chat 能表达的 `prompt_cache_retention`（`24h`/`in_memory`，`prompt_cache_options` 本体不外泄，explicit/prewarm/breakpoint 等忽略） |
| v4.37.0 | **聚合自动收录三件套 + Sticky 迟到命中保护**：① 手动删除的自动收录成员记入新表 `aggregate_auto_skips`（迁移 165），下一轮对账不再重挂，直到重新保存 `auto_pattern` 才清空（`DeleteMemberGroup` 按 group 批量记墓碑）；② 自动成员判重改用「有效真实模型」（成员 `mapping_json.real` > 路由 `mapping_json.real` > `model_pattern`，`json_extract` 容忍空白 JSON），修复同名不同真实模型漏挂 / 同真实模型重复挂；③ 新增 `StickyStore.Refresh`，转发成功时仅当「选择时命中的条目仍在且仍指向同一渠道」才延长 TTL——飞行途中被并发 failover 改绑或已过期则不覆盖，避免慢请求迟到成功把会话从新渠道拽回旧渠道（对标 gpt-load #1055） |
| v4.36.0 | **JSON path 通配符 `#` 补齐 set/delete**：`jsonPathSet`/`jsonPathDelete` 数组 `#` 逐元素递归（支持嵌套；末段 set 逐元素深拷贝、末段 delete 清空数组；缺失容器建空数组），修复 `payload_rules` / `post_body_overrides` / `upstream_map` 中 `messages.#.x` 的 delete 静默无操作与 set 整条被跳过（对标 axonhub #3238）；非通配路径行为不变 |
| v4.35.1 | **依赖安全 + Responses→Chat 透传提示字段**：`react-router-dom` 锁文件 7.18.2 → 7.18.8（清 6 条 react-router 公告，`npm audit --omit=dev` 归零）；`ResponsesToChat` 透传 `prompt_cache_key` / `prompt_cache_retention` / `service_tier` / `user` / `metadata`（空值不输出），`prompt_cache_retention` 加入自适应丢弃参数 |
| v4.35.0 | **聚合模型「自动收录」（`auto_pattern` 正则）**：`model_aggregates.auto_pattern`（迁移 164）；auto 渠道 discovery 对账时命中正则的模型在同一事务里自动挂进该聚合 route（`mapping_json={"real":…}`），已有成员不变、重跑幂等、手动渠道不参与；创建/更新聚合立刻按当前 `discovered_models` 快照（enabled + auto）回填并返回 `auto_members_added`，非法正则 400，省略保留/空串关闭；控制台聚合列表支持内联设置自动收录 |

### 探测与自动化

| 提交 | 内容 |
| :--- | :--- |
| `3c2cb32` | **渠道级 `probe_disabled`**：给单个渠道关掉**全部自动探测**（健康巡检、自动恢复探测、定时模型探测），但正常转发照旧。用于把自动测活当违规、会封号的上游。手动点「立即探测」仍然执行 |
| `a58d558` | **额度耗尽的渠道不再被自动恢复探测"复活"** + 告警去重：之前一批额度用完的渠道会被探测唤醒、再次失败、再次告警，无限循环 |
| `5d1fc15` | **渠道删除后停止遗留的健康巡检循环** + 告警投递失败写日志（此前静默丢弃，出问题查不到） |

### 通知

| 提交 | 内容 |
| :--- | :--- |
| `1543067` | 告警正文带上**渠道名与失败详情**，不必再回控制台对着 ID 查 |

### 部署

| 提交 | 内容 |
| :--- | :--- |
| `1c231b4` | `docker-compose.yml` 的宿主端口改为 `4000:4100`，与生产一致 |
| `d8efe42`~`849b556` | 「一键更新」改走本 fork 自己的镜像：`image:` 指向 `ghcr.io/pz-forge/meta-gateway`，新增 `UPDATE_CHECK_REPO`（默认 `pz-forge/meta-gateway`），`release.yml` 改推 GHCR（`packages: write` + `GITHUB_TOKEN`） |

### 关于探测的默认值

这个 fork 的代码没有改探测的默认节奏，但生产实例在**运行设置**里关掉了定时模型探测（`probe_cron` 为空、`probe_auto_disable=0`）—— 那是库里的数据，不是这里的代码，重新部署不会带回来。

### 新加的渠道级配置速查

这几项都能在控制台「编辑渠道 → 高级设置」里直接填，全部存成 JSON：

| 字段 | 作用 | 例子 |
| :--- | :--- | :--- |
| `exclude_request_types` | 请求带这些类型就跳过该渠道（选渠道之前，不消耗重试） | `["image","audio"]` |
| `exclude_request_rules` | 按内容条件跳过该渠道 | `[{"name":"no-tools","match":{"payload":{"tools":{"exists":true}}}}]` |
| `max_request_body_bytes` | 请求体超过这个大小就跳过该渠道 | `65536` |
| `post_body_overrides` | 每条走该渠道的请求都注入的字段 | `{"stream_options.include_usage": true}` |
| `timeout_policy` | 按模型/默认覆盖超时（首字、空闲、总预算） | `{"default":{"first_byte_seconds":90},"models":{"claude-opus-*":{"idle_seconds":600}}}` |
| `auto_prompt_cache` | 仅 Anthropic：自动写 prompt cache 断点 | `{"enabled":true,"min_bytes":2048,"targets":["system","tools","message"]}` |
| `payload_rules`（上游已有） | 按条件改写/删除/拦截请求体 | 见官方文档站 |

`payload_rules` 与 `post_body_overrides` 的分工：前者**按条件**改写，后者**无条件**注入。两者都在转发前生效，`post_body_overrides` 先跑，`payload_rules` 可以再覆盖它。

上下文窗口感知路由不需要配置：它读的是模型元数据里的 `ContextWindow`，元数据没写就不拦。

---

## 部署与升级

### 镜像从哪来

`docker-compose.yml` 里的 `image:` 指向 `ghcr.io/pz-forge/meta-gateway:${IMAGE_TAG:-latest}`，镜像由 GitHub Actions 在推 `v*` tag 时构建（linux/amd64 + linux/arm64）。**部署不需要本地编译**：`VERSION` 是 tag 名（如 `v4.8.6`），`COMMIT` 是构建时的 sha，都由 CI 注入。

```bash
curl -s http://127.0.0.1:4000/healthz
# {"commit":"3380c18c912b…","status":"ok","version":"v4.8.6"}
```

GHCR 上现在有 `4.8.4` / `4.8.5` / `4.8.6` / `4.9.0` / `4.9.1` / `4.10.0` / `4.11.0` / `4.12.0` / `4.13.0` / `4.14.0` / `4.15.0` / `4.16.0` / `4.17.0` / `4.18.0` / `4.19.0` / `4.20.0` / `4.20.1` / `4.21.0` / `4.22.0` / `4.23.0` / `4.24.0` / `4.25.0` / `4.26.0` / `4.27.0` / `4.28.0`、`4.29.0`、`4.29.1`、`4.29.2`、`4.30.0`、`4.31.0`、`4.32.0`、`4.33.0`、`4.34.0`、`4.35.0`、`4.35.1`、`4.36.0`（以及滚动的 `4.20`、`4.21`、`4.22`、`4.23`、`4.24`、`4.25`、`4.26`、`4.27`、`4.28`、`4.29`、`4.30`、`4.31`、`4.32`、`4.33`、`4.34`、`4.35`、`4.35.1`、`4.36`、`latest`、`beta`）。`IMAGE_TAG` 指到具体版本号就等于钉住版本：

```bash
IMAGE_TAG=4.8.5 sudo -E docker compose up -d --no-deps meta-gateway
```

`--no-deps` 是有意的：只重建网关本身，不连带重启 `compose-updater` 侧车。漏了它，侧车会跟着一起重建，正在跑的一键更新任务就断了。

### 服务器上的源码目录不跟着镜像走

`/opt/meta-gateway` 只是仓库的一份 checkout。一键更新只 `pull` 镜像，**不会**改这里的文件——`README.md`、`docker-compose.yml` 都会停在当初 `git pull` 的那个提交上（本文件就踩过这个坑：镜像已经是 v4.8.6，目录里的 README 还写着 8 个补丁）。所以升级镜像后顺手同步一下：

```bash
cd /opt/meta-gateway && git pull --ff-only origin master
```

有本地改动时先看 `git status`；`--ff-only` 不会覆盖未提交的修改，但会拒绝合并。

### 端口

`docker-compose.yml` 里固定 `4000:4100`（宿主 4000 → 容器 4100）。容器内 `HTTP_ADDR=:4100`，健康检查也打 4100，改宿主机端口只影响外部访问。

### 必填环境变量

`.env` 不入库（在 `.gitignore` 里），首次部署从 `.env.example` 抄一份：

```bash
ADMIN_TOKEN=$(openssl rand -hex 16)      # 控制台登录密码
MASTER_KEY=$(openssl rand -hex 16)       # 32 字符，加密上游凭据
METRICS_TOKEN=$(openssl rand -hex 16)    # /metrics 抓取令牌
```

> **`MASTER_KEY` 必须和数据库一起备份、一起迁移。** 换一个 `MASTER_KEY` 打开同一个库，所有已存的上游 API Key 都解不开，只能逐个重填。

### 从源码本地构建（一般用不到）

只有在改代码、或者 CI 不可用时才需要。两阶段构建（`node:24-alpine` 里生成前端产物 → `golang:1.26-alpine` 交叉编译），1GB 内存的机器上大约 12 分钟，前端改一行也要全量重建：

```bash
cd /opt/meta-gateway
git pull
sudo VERSION=dev-$(git rev-parse --short HEAD) \
  docker compose build meta-gateway
sudo docker compose up -d --no-deps meta-gateway
```

`VERSION` / `COMMIT` 会通过 `-ldflags` 编译进二进制，`GET /healthz` 原样返回。注意 `commit` 是**构建那一刻**的 `HEAD`，不是当前 `git rev-parse HEAD` —— 拉了新代码但没重建，它会诚实地报旧 commit，正好用来判断"我到底有没有真的重新构建过"。

---

## 升级与同步上游

`origin` 指向本 fork，`upstream` 指向上游官方：

```bash
git remote -v
# origin    https://github.com/pz-forge/meta-gateway.git
# upstream  https://github.com/ZiChuanLan/meta-gateway.git
```

吃掉一个新版本：

```bash
git fetch upstream --tags
git checkout -b sync/vX.Y.Z
git merge upstream/vX.Y.Z          # 冲突大概率集中在 internal/store/*.sql 与 store_test.go
```

合并时最常撞的两处：

- **迁移编号冲突** —— 本 fork 占了 `145`~`150`（`145_route_fallback_models`、`146_proxy_log_fallback_from`、`147_channel_probe_disabled`、`148_channel_request_filters`、`149_channel_timeout_policy`、`150_channel_prompt_cache`）。上游如果也用了这几个号，把本 fork 的往后挪，并同步改 `internal/store/store_test.go` 里的 `wantMigrations` 常量（当前是 `152`）。
- **`docker-compose.yml`** —— 端口 `4000:4100`、`image:` 指向 `ghcr.io/pz-forge/meta-gateway`、`UPDATE_CHECK_REPO` 指向本 fork，这三处是本 fork 改的，冲突时保留本 fork 的版本。

改完照常验证，再发版：

```bash
go build ./... && go vet ./... && go test ./...
(cd web && npm run typecheck && npm test -- --run)
```

验证过了就打 tag（见下面「发版与一键更新」）：`git tag vX.Y.Z && git push origin vX.Y.Z`，Actions 会构建镜像并建 Release，面板上一键更新即可。

## 发版与「一键更新」

那个按钮执行的是 `docker compose pull` + `up -d --no-build`，**拉的就是 `docker-compose.yml` 里 `image:` 那一行**，所以它装的是这个 fork 自己的镜像，不是上游的。整条链路上有三样东西，缺一个都会"看着成功、其实不对"：

| 环节 | 在哪 | 说明 |
| :--- | :--- | :--- |
| 出镜像 | `.github/workflows/release.yml` | 推 `v*` tag 才跑：等 CI 绿 → 构建 `ghcr.io/pz-forge/meta-gateway`（`:X.Y.Z`、`:X.Y`、`:latest`）→ 建 GitHub Release。推 master 不出镜像，永远不会成为一键更新的目标 |
| 检查更新 | `UPDATE_CHECK_REPO`（默认 `pz-forge/meta-gateway`） | 面板拿它去问 GitHub「有没有新版本」。指向上游的话会提示上游版本号、拉下来却是本 fork 的镜像，所以默认已经指到本 fork |
| 拉取执行 | `compose-updater` 侧车 | 只跑 `compose pull` + `up -d`，不认识镜像名，也不看版本号 |

发一个版本：

```bash
git tag v4.8.6 && git push origin v4.8.6
```

Actions 跑完（约 10 分钟：先等 CI 绿，再构建多架构镜像、建 Release）后，面板出现 v4.8.6，点更新 → 拉 `ghcr.io/pz-forge/meta-gateway:latest` → 重建容器，`/healthz` 的 `version` 变成 `v4.8.6`。

已经手动做过的两件事（换新机器或换仓库时才需要重做）：

- **确认 GHCR 包是 public**。workflow 用 `GITHUB_TOKEN` 推，推上去的包默认 private —— 第一次推完去仓库的 Packages 页面把 `meta-gateway` 的可见性改成 public。（或在那台机器上 `docker login ghcr.io` 一次，但那要把凭据放进生产，不推荐。）
- **首次切换镜像要手动 `docker compose pull && docker compose up -d`**：compose 里 `image:` 换了，侧车不会自己发现。之后就都能用按钮了。

实际验证过的完整链路（v4.8.5 / v4.8.6 各跑过一次）：`POST /admin/update-check/refresh` 返回 `latest=4.8.6, has_update=true` → `POST /admin/self-update/apply {"target":"v4.8.6"}` 返回 `{"started":true,"backup":"meta-gateway-…db"}` → 约 40 秒后 `/healthz` 的 `version` 变成 `v4.8.6`，`self-update` 状态里的 `pull=ok up=ok exit=0`。

不想用 GitHub Actions 也行：`image:` 指到你自己的仓库，本地 `docker build` 再 `docker tag` / `docker push` 同样成立 —— 按钮只认 `image:` 这一行。

上游的 `.github/workflows/release.yml` 只改了三处：登录从 Docker Hub 换成 GHCR（用 `GITHUB_TOKEN`，不需要任何 secret）、`images:` 换成 `ghcr.io/${{ github.repository }}`、权限加上 `packages: write`。CI 门禁、CHANGELOG 抽取、Release 创建和"Release 是否真的发出去了"的校验都原样保留。

每个版本的改动记在 [CHANGELOG.md](CHANGELOG.md)，`v*` tag 与 GitHub Release 一一对应。目前发布过：`v4.8.4`（一键更新改走 GHCR）、`v4.8.5`（请求内容预筛 + `post_body_overrides`）、`v4.8.6`（`timeout_policy` + 上下文窗口感知路由）、`v4.9.0`（自动 prompt 缓存 + `routing_mode=cost` + 无 usage 兜底计费 + 能力感知路由 + gzip 请求体）、`v4.9.1`（花费窗口告警 + 模态自动标注 + 精确响应缓存）、`v4.10.0`（账户级错误长冷却 + 并发相同请求合并 + 缓存/路由指标 + OpenAI `prompt_cache_key` 注入）、`v4.11.0`（响应缓存命中率卡片 + model_change 待处理项分诊）、`v4.12.0`（流式响应缓存 + model_not_found 文案扩展/text-only 自动学习 + 429 正文限流提示 + 取消不计失败）、`v4.13.0`（请求参数自适应 + 正文留存/重放 + 模型级冷却 + 会话用量视角 + 限流响应头留痕）、`v4.14.0`（目录参考价估算 + SSE 终止判定 + 响应缓存可观测升级/采样开关 + 多模态能力学习 + 推理首字超时放宽/总耗时）、`v4.15.0`（目录参考价变体匹配/未匹配清单 + 4xx 错误摘要兜底 + 推理响应头超时对齐 + 缓存命中写日志 + 渠道超时诊断卡）、`v4.16.0`（未匹配清单按上游模型聚合 + 历史用量回填/计费覆盖率卡 + 反测活拦截换渠道重试 + 启动清理僵死 pending + 并发合并与缓存命中分开统计）、`v4.17.0`（决策快照 gzip 压缩 + 用量估算自动回填 + probe_disabled 覆盖批量 discovery 刷新 + 客户端取消记 499 + 告警事件留痕 + 日志模型筛选支持上游模型）、`v4.18.0`（历史决策快照压缩回填 + 配置态探测竞态过滤 + 告警重复通知抑制 + 告警事件筛选/消息展示 + 0-token 用量归零）、`v4.19.0`（健康历史索引瘦身与假失败清理 + 探活日志降噪 + 告警面板补全）、`v4.20.0`（健康历史成功样本清理 + 决策快照瘦身 + 探测自适应降频 + 第三方快照退避 + 备份总量预算）、`v4.20.1`（修复备份预算在自更新路径的接线）、`v4.21.0`（旧决策快照回填瘦身 + model_change 抖动抑制与告警每日一次 + 定时发现静默对账 + proxy_logs 保留期清理）、`v4.22.0`（model_change 告警窗口过滤 + 探测告警确认 + 部分发现合并快照 + 4xx 客户端错误不计失败 + GC 过期报价/陈旧公告清理）、`v4.23.0`（渠道×模型黑名单过期 + 探活反测活拦截不算模型失败 + 模型移除告警只算已确认缺失 + 每日维护补齐审计/探活/已撤销批次清理 + 空模型列表保护）、`v4.24.0`（慢探测 verdict 与真实错误分离 + 长期 pending 模型变更自动忽略 + 后台任务运行记录与 `/admin/jobs`）、`v4.25.0`（健康探测任务记录按轮聚合 + `/admin/jobs` 过滤与 discovery 失败明细 + 控制台后台任务页签与 GC 持久化回退/统计补全 + 渠道详情慢探测 verdict 展示）、`v4.26.0`（探测失败退避降频 + 清理旧版逐渠道探测记录）。

---

## 回滚

每次升级前打一个 tag，出问题直接切回去：

```bash
REPO=ghcr.io/pz-forge/meta-gateway
sudo docker tag "$REPO:latest" "$REPO:rollback-$(date +%Y%m%d-%H%M)"
```

回滚有两条路：

- **只回滚镜像**（最快）：`IMAGE_TAG` 指到那个 tag 再 `up -d`：

  ```bash
  IMAGE_TAG=rollback-20261215-072855 sudo -E docker compose up -d --no-deps meta-gateway
  ```

- **回滚代码 + 镜像**：在 `/opt/meta-gateway` 里 `git checkout <旧提交>`，再按上面的本地构建流程重建。

注意**迁移不会回退**：库里的 `schema_migrations` 记着已经加过的列，回滚镜像后新列还在，只是旧代码不读它 —— 通常无害，但要心里有数。

旧快照都在 `zichuanlan/meta-gateway` 名下（换镜像之前打的）；`image:` 换成 ghcr 之后想用它们回滚，先补一个同名的 tag（`sudo docker tag zichuanlan/meta-gateway:rollback-xxx ghcr.io/pz-forge/meta-gateway:rollback-xxx`），或者把 `IMAGE_TAG` 临时指回 `zichuanlan/meta-gateway`。

现有的锚点（都是升级前的快照，按加补丁的顺序）：

| Tag | 说明 |
| :--- | :--- |
| `zichuanlan/meta-gateway:rollback-pre-patches` | 上游 4.8.3 原样，一条补丁都没有 |
| `zichuanlan/meta-gateway:rollback-28d4210` | 更早的一次构建（`bf9f8becb25d`） |
| `zichuanlan/meta-gateway:rollback-pre-fallback` | 加 `fallback_models` 之前 |
| `zichuanlan/meta-gateway:rollback-pre-fallback-from` | 加 `fallback_from` 之前 |
| `zichuanlan/meta-gateway:rollback-pre-fb-allowlist` | 修白名单漏洞之前 |
| `meta-gateway:rollback-pre-probe-disabled` | 加渠道级探测开关之前（`fad569557ebb`，**没有仓库前缀**，用 `IMAGE_TAG` 引用前先 `docker tag` 补上） |

用 `IMG=$(sudo docker images --format '{{.Repository}}:{{.Tag}}' | grep meta-gateway)` 先看一眼手上到底有哪些，别照着记忆猜名字。

另外，升级前后的数据库备份由一键更新自己管：每次 apply 会先在数据卷里留一份 `meta-gateway-<时间戳>.db`，出问题时可以从那儿捞。

---

## 排障常用

```bash
curl -s http://127.0.0.1:4000/healthz          # {"commit":...,"status":"ok","version":...}
curl -s http://127.0.0.1:4000/readyz           # {"status":"ok"}，库不通时 503
sudo docker ps --format '{{.Names}} {{.Image}} {{.Status}}' | grep meta-gateway
sudo docker logs --tail 100 meta-gateway-meta-gateway-1

# 源码目录是不是和镜像同步（README/compose 停在哪一版）
git -C /opt/meta-gateway log --oneline -1

# 库在哪（容器卷）
sudo sqlite3 /var/lib/docker/volumes/meta-gateway_meta-gateway-data/_data/meta-gateway.db

# 迁移到哪一条了
sudo sqlite3 <db> 'select * from schema_migrations order by rowid desc limit 3;'
# 表结构（别猜列名）
sudo sqlite3 <db> "select * from pragma_table_info('channels');"
```

数据库是 `sudo` 才能读的（`0600`，属主是容器内的 `10001`）。迁移文件名是主键，所以 `schema_migrations` 的行数等于 `internal/store/*.sql` 的文件数。

---

## 许可

上游以 **MIT License** 发布，本 fork 沿用同一许可，原始版权声明保留在 [LICENSE](LICENSE)。

仓库里不含任何上游密钥、服务器地址或用户数据；实例内的凭据由 `MASTER_KEY` 加密后存放在本地 SQLite。

上游项目：[ZiChuanLan/meta-gateway](https://github.com/ZiChuanLan/meta-gateway) · [文档站](https://zichuanlan.github.io/meta-gateway/)
