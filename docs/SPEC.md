# cowork_meet_ab 数据契约与数学规格

## 1. 请求与分桶契约 (`room_req_router`)
- **输入规范化**：
  - `attendee_count`：经 NFKC 归一与正整数提取，合法区间 `[1, 500]`；越界或非法格式标记 `CAPACITY_OUT_OF_RANGE` / `INVALID_ATTENDEE_COUNT` 并置 `valid=False`。
  - `duration_minutes`：合法区间 `[15, 480]`，非 15 分钟整数倍时对齐至最近 15 分钟粒度并附 `DURATION_ROUNDED_TO_15M`。
  - `projection_mode`：映射至 `none` / `hdmi_screen` / `wireless_cast` / `dual_4k_vc`；当 `video_conf_required=True` 且投影为 `none` 时自动升档至 `dual_4k_vc`。
- **确定性分桶**：
  - `bucket = int.from_bytes(sha256(f"{salt}|{layer_id}|{entity_key}")[:8], "big") % total_buckets`，默认 `total_buckets = 1000`。

## 2. 互斥仲裁与半开时间窗 (`space_mutex_matrix`)
- **优先级排序键**：`(PRIORITY_TIER_RANK[tier], -priority_weight, layer_id, rule_id)`，其中：
  - `EMERGENCY_FREEZE = 0`
  - `MUTEX_DOMAIN_EXCLUSIVE = 1`
  - `ORTHOGONAL_LAYER = 2`
  - `BASELINE_FALLBACK = 3`
- **半开区间约束**：规则生效需满足 `start_epoch_utc <= query_epoch_utc < end_epoch_utc` 且 `bucket_start <= bucket < bucket_end`。同 `(layer_id, mutex_domain)` 内两条规则当且仅当 `max(s1, s2) < min(e1, e2)` 且 `max(b1_start, b2_start) < min(b1_end, b2_end)` 时判定 `TIME_WINDOW_OVERLAP`。

## 3. SRM 卡方检验与 Welford 方差 (`srm_traffic_probe`)
- **Pearson 卡方统计量**：$\chi^2 = \sum_{i=1}^{k} \frac{(O_i - E_i)^2}{E_i}$，其中 $E_i = N \cdot \frac{r_i}{\sum_j r_j}$；自由度 $df = k - 1$，通过正则化上尾不完全 Gamma 函数 $Q(df/2, \chi^2/2)$ 精确求解 $p$ 值。
- **单趟 Welford 更新**：
  - $\delta_n = x_n - \mu_{n-1}$，$\mu_n = \mu_{n-1} + \delta_n / n$，$M_{2,n} = M_{2,n-1} + \delta_n (x_n - \mu_n)$。
  - 样本标准差 $\sigma = \sqrt{\max(0, M_2 / (n - 1)) + \varepsilon}$，当 $M_2 / (n - 1) \le 10^{-15}$ 时判定 `ZERO_VARIANCE_METRIC` 并安全输出 `z_score = 0.0`。

## 4. 平移 LogSumExp、Wilson 区间与 Helmholtz 自由能 (`room_uplift_eval`, `room_guard_eval`)
- **平移 LogSumExp**：$\text{LSE}(x) = m + \ln\sum_i \exp(x_i - m)$，$m = \max_i x_i$；相对 60 位 `Decimal` 基线最大误差 `< 1e-6`。
- **Wilson 95% 置信区间**：对 `total == 0` 短路返回 `(0.0, 0.0, 0.0)`；零转化对照组输出 `relative_uplift = None` 与 `ZERO_CONVERSION_CONTROL`。
- **Helmholtz 自由能**：$F(x; T) = -T \cdot \text{LSE}(x / T)$，当 $F(x; T) > \tau_{\text{energy}}$ 时标记 `HIGH_FREE_ENERGY_OOD` 并隔离至基线。

## 5. 事务乐观锁与台账快照 (`meet_exp_registry`, `cowork_ab_ledger`)
- **乐观锁**：`BEGIN IMMEDIATE` 下校验 `expected_version == active_version`，失配抛 `StaleRevisionError`（HTTP 409）。
- **哈希链与原子导出**：每条凭证以 `GENESIS_HASH = "0" * 64` 起链计算 `sha256(canonical_json)`；导出经同目录临时文件 `fsync` 后通过 `os.replace` 原子替换目标文件。

## 6. 恢复判定与半开阶梯放量 (`recovery_ramp_gate`)
- **判定来源**：恢复判定消费既有护栏检查接口 `NoshowBreakerGateService.evaluate`（`POST /api/breaker/check`）产出的 `BreakerVerdict`，不另建信号阈值；数据面 `RoomRoutingOrchestrator.route_meeting_request` 与 `POST /api/recovery/decision` 严格按 `RecoveryDecision.mode` 接流。
- **三态恢复相位** `RecoveryMode`：
  - `BASELINE_HOLD`（对应熔断 `OPEN_ROLLED_BACK`）：全部请求走 `baseline_safe_fallback`，不消耗探活额度。
  - `HALF_OPEN_PROBE`（对应 `HALF_OPEN_PROBE`）：由系统按 `RecoveryRampConfig.stages` 决定放量档位；每个滚动窗口 `[w·k, w·(k+1))` 内最多放行 `RampStage.probe_quota` 个探活请求，额度计数在 `RLock` 内原子完成（`ThreadingHTTPServer` 并发安全）；超出额度的并发请求返回 `RECOVERY_PROBE_QUOTA_EXHAUSTED_BASELINE` 并走基线。额度为绝对槽位而非流量比例，低峰期到达多少请求即可在额度内放行多少，避免百分比放量在冷时段几乎不放探活；窗口绝对上限同时避免同一时段集中放量。
  - `FULL_EXPERIMENT`（对应 `CLOSED`）：全量接实验流量，额度字段为 `-1`。
- **连续健康批次与相位纪元**：每次 `OPEN → HALF_OPEN` 跳变开启新的 `phase_epoch`（单调递增）并清空连续计数与批次水位；进入半开的那次健康且样本充足的护栏检查计为当前相位第 1 个健康批次。仅当当前相位内累计 `required_healthy_batches`（默认 2）个**新鲜且健康**的探活批次后才转 `FULL_EXPERIMENT`，并把熔断器权威状态 reconcile 为 `CLOSED`；未达标时即使底层状态机按单次健康检查回到 `CLOSED`，编排层也会将其校正回 `HALF_OPEN_PROBE`。半开期间出现含越界原因码（`GUARDRAIL_BREACH_REASON_CODES`）或样本不足的批次，连续计数清零、档位回 0，判定重回保守探活/熔断保持。
- **迟到旧样本不计入**：`ProbeBatch` 携带 `phase_epoch`、`batch_seq`、`observed_at_epoch`。满足任一条件即忽略且不改变连续计数：`phase_epoch` 与当前纪元不符（`RECOVERY_STALE_PHASE_BATCH_IGNORED`）；`batch_seq <= last_batch_seq`（`RECOVERY_DUPLICATE_BATCH_IGNORED`）；观测时间早于 `phase_started_epoch - clock_skew_tolerance_seconds` 或距当前超过 `max_batch_lateness_seconds`（`RECOVERY_LATE_OLD_SAMPLE_IGNORED`）。相同 `batch_id` 重放返回首次裁决（附 `RECOVERY_BATCH_IDEMPOTENT_REPLAY`），不重复计数。
- **持久化与发布不变性**：`recovery_runtime` 表按 `experiment_id` 持久化相位、纪元、连续批次数、档位、批次水位与窗口计数；`breaker_states` 同步保存权威熔断态。编排器启动时先恢复断路器快照再加载恢复运行时，因此**服务重启后熔断保持、实验流量继续走基线**。`publish_policy` / 缓存失效广播只更新 `config_hash` 与阈值缓存，`_sync_policy_settings` 以原地 `update_default_thresholds` / `update_config` 更新策略，不重建断路器与恢复服务，因此**发布无关图层后熔断与半开进度不丢失**。
- **急停冻结层的判定优先**：熔断回切会写入 `EMERGENCY_FREEZE` 规则；当恢复判定放行（半开探活或全量）且首选规则正是该实验的冻结规则时，路由以 `use_cache=False` 对剔除该冻结规则后的原始实验层重新仲裁（`recovery_bypass_freeze=true`），使探活请求真正命中恢复中的推荐策略；判定拒绝时直接返回基线，冻结层与恢复闸门共同保证安全。
