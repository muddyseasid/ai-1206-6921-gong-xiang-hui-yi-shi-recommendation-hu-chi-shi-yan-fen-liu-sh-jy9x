# 共享会议室推荐互斥实验分流与爽约取消率护栏熔断 设计文档

## 1. 项目定位与核心目标
- 应用领域：AI/ML - 搜索与推荐
- 工程定位：面向企业行政共享会议室推荐场景的零第三方依赖实验分流、互斥仲裁、爽约率护栏熔断与防篡改台账引擎，基于 SQLite WAL 事务与内存态 `config_hash` 协同机制保证线上策略一致性。
- 目标场景：行政空间运营人员与推荐策略工程师提交共享会议室实验规则、评估预订转化提升、隔离分布外跨区流量，并在爽约率或取消率超限以及流量分配失衡时自动回切基线策略。

## 2. 系统模块划分与调用入口
| 子系统模块 | 核心职责 | 对外入口 | 核心实现 | 测试套件 |
|---|---|---|---|---|
| `room_req_router` | 会议人数/时长/投屏需求规范化与 SHA-256 盐值正交分桶 | `CLI route` / `POST /api/router/assign` | `src/cowork_meet_ab/room_req_router/service.py` | `tests/test_room_req_router.py` |
| `space_mutex_matrix` | 四档优先级冲突仲裁与半开 UTC 窗口重叠校验 | `POST /api/matrix/arbitrate` | `src/cowork_meet_ab/space_mutex_matrix/service.py` | `tests/test_space_mutex_matrix.py` |
| `srm_traffic_probe` | 卡方 SRM 流量偏差检验与单趟 Welford 爽约率监控 | `CLI srm` / `POST /api/srm/probe` | `src/cowork_meet_ab/srm_traffic_probe/service.py` | `tests/test_srm_traffic_probe.py` |
| `noshow_breaker_gate` | 爽约率/取消率/超时占用率超限自动熔断状态机 | `POST /api/breaker/check` | `src/cowork_meet_ab/noshow_breaker_gate/service.py` | `tests/test_noshow_breaker_gate.py` |
| `recovery_ramp_gate` | 基于护栏裁决的恢复判定、半开系统阶梯放量、并发探活额度与当前相位连续健康批次校验 | `GET /api/recovery/status` / `POST /api/recovery/decision`（裁决随 `/api/breaker/check` 返回，接流在 `/api/pipeline/route`） | `src/cowork_meet_ab/recovery_ramp_gate/service.py` | `tests/test_recovery_ramp_gate.py`、`tests/test_recovery_integration.py` |
| `room_uplift_eval` | 平移 LogSumExp 转化校准与退化分桶除零防护 | `CLI uplift` / `POST /api/uplift/evaluate` | `src/cowork_meet_ab/room_uplift_eval/service.py` | `tests/test_room_uplift_eval.py` |
| `meet_exp_registry` | SQLite WAL 乐观锁换版、熔断回切与三路缓存失效广播 | `CLI publish` / `POST /api/registry/publish` | `src/cowork_meet_ab/meet_exp_registry/service.py` | `tests/test_meet_exp_registry.py` |
| `cowork_ab_ledger` | SHA-256 哈希链裁决/熔断凭证记录与 `os.replace` 原子导出 | `GET /api/ledger/entries` / `POST /api/ledger/export` | `src/cowork_meet_ab/cowork_ab_ledger/service.py` | `tests/test_cowork_ab_ledger.py` |
| `room_guard_eval` | 温度校准 ECE 计算、Helmholtz 自由能 OOD 拒判与流量隔离 | `CLI eval-guard` / `POST /api/guard/evaluate` | `src/cowork_meet_ab/room_guard_eval/service.py` | `tests/test_room_guard_eval.py` |

## 3. 关键边界条件与防错设计
| 边界场景 | 潜在风险 | 本项目设计策略 | 代码实现 | 验证测试 |
|---|---|---|---|---|
| 同请求命中急停、互斥与正交多条规则 | 按规则列表顺序覆盖导致胜出策略随输入排列漂移 | 按 `(PRIORITY_TIER_RANK, -priority_weight, layer_id, rule_id)` 显式排序仲裁并输出冲突记录 | `src/cowork_meet_ab/space_mutex_matrix/service.py` | `tests/test_space_mutex_matrix.py::TestSpaceMutexMatrix::test_priority_arbitration_invariant_to_rule_order` |
| 混合时区实验窗口与边界贴合或局部重叠 | 闭区间误判交接时刻或漏报跨时区重叠时段 | 统一解析至 UTC Epoch 秒并执行 `[start, end)` 半开判定，同时扫描同域重叠分桶 | `src/cowork_meet_ab/space_mutex_matrix/service.py` | `tests/test_space_mutex_matrix.py::TestSpaceMutexMatrix::test_half_open_utc_boundary_and_overlap_scan` |
| 多方并发提交策略换版或熔断回切 | 过期提交覆盖当前已激活版本或已回切版本 | 在 SQLite WAL `BEGIN IMMEDIATE` 事务中核对 `expected_version == active_version`，不匹配直接回滚并抛出冲突异常 | `src/cowork_meet_ab/meet_exp_registry/service.py` | `tests/test_meet_exp_registry.py::TestMeetExpRegistry::test_optimistic_lock_rejects_stale_version` |
| 候选 Logits 出现 `±500` 量级极端值 | 直接计算指数引发上溢异常或全负下溢 `0/0` | 减去最大值 `peak` 执行平移 `shifted_logsumexp` 与 `shifted_softmax` | `src/cowork_meet_ab/room_uplift_eval/service.py` | `tests/test_room_uplift_eval.py::TestRoomUpliftEval::test_shifted_logsumexp_matches_decimal_oracle` |
| 大常数偏移指标或恒定零方差分桶监控 | 两趟方差出现负值 `NaN` 或标准差分母为零 | 单趟 Welford 在线累计 `M2`，开方内部叠加 `eps` 并对零方差输出 `z_score=0.0` | `src/cowork_meet_ab/srm_traffic_probe/service.py` | `tests/test_srm_traffic_probe.py::TestSrmTrafficProbe::test_welford_large_offset_and_zero_variance` |
| 冷门时段空实验组或零转化/全转化对照组 | 相对提升率或双比例检验抛出除零异常 | 显式识别 `EMPTY_*_ARM`、`ZERO_CONVERSION_CONTROL` 与退化方差态并安全返回 Wilson 区间 | `src/cowork_meet_ab/room_uplift_eval/service.py` | `tests/test_room_uplift_eval.py::TestRoomUpliftEval::test_empty_and_zero_conversion_guards` |
| 跨区访客请求或低证据平坦 Logits 污染实验 | 未校准概率误放行导致实验指标污染与误判 | 温度缩放校准后计算 Helmholtz 自由能并联合园区白名单执行 OOD 拒判与基线隔离 | `src/cowork_meet_ab/room_guard_eval/service.py` | `tests/test_room_guard_eval.py::TestRoomGuardEval::test_helmholtz_free_energy_and_cross_region_isolation` |
| 换版或熔断回切后下游缓存仍保留旧策略 | 请求继续命中失效实验桶或按旧阈值放行 | `meet_exp_registry` 提交新版本后生成 `config_hash` 并广播失效矩阵、熔断器与台账三处缓存 | `src/cowork_meet_ab/meet_exp_registry/service.py` | `tests/test_end_to_end.py::TestEndToEndCoworkMeetAB::test_breaker_rollback_invalidates_downstream_caches` |
| 服务重启后熔断内存态丢失，恢复中的实验被误放全量 | 重启进程只读到 SQLite 台账，断路器快照与半开批次进度均在内存 | `breaker_states` 与新增 `recovery_runtime` 表持久化权威相位/纪元/连续批次/窗口额度；编排器构造末尾先 `restore_persisted_state` 再 `recovery.load_row` | `src/cowork_meet_ab/router_app.py`、`src/cowork_meet_ab/wal_vault.py` | `tests/test_recovery_integration.py::TestRecoveryIntegration::test_restart_keeps_breaker_open_and_traffic_on_baseline` |
| 发布无关图层触发 `config_hash` 变更与策略同步 | `_sync_policy_settings` 重建熔断器会清空 `OPEN/HALF_OPEN` 快照，无关发布意外解除熔断 | 策略同步改为 `breaker.update_default_thresholds` 与 `recovery.update_config` 原地更新，服务实例与运行时保持不变；缓存失效只清阈值缓存 | `src/cowork_meet_ab/router_app.py`、`src/cowork_meet_ab/noshow_breaker_gate/service.py` | `tests/test_recovery_integration.py::TestRecoveryIntegration::test_publishing_unrelated_layer_keeps_breaker_tripped` |
| 半开期低峰探活过少拖慢恢复，或集中放量让同一时段预订共同受损；并发突发超出探活额度 | 按流量比例放量在冷时段近乎零探活，无额度上限又会把恢复流量集中灌入同一时间窗 | `RecoveryRampGateService` 按阶段绝对槽位 + 滚动窗口在 `RLock` 内原子计数：额度内放行探活、超额并发一律回基线；批次健康后阶梯升档，额度为绝对数而非比例 | `src/cowork_meet_ab/recovery_ramp_gate/service.py` | `tests/test_recovery_ramp_gate.py::TestRecoveryRampGateUnit::test_half_open_quota_admits_only_quota_and_overflow_goes_baseline`、`test_concurrent_requests_never_exceed_probe_quota` |
| 全量恢复被迟到的旧批次（跨熔断相位/乱序/旧时间戳）骗取连续计数 | 重放或延迟上报的上一半开阶段样本使连续健康批次虚高，过早恢复全量 | 每个半开相位分配单调 `phase_epoch` 并重置批次序号水位；`ProbeBatch` 的纪元/序号/观测时间三重校验，过期批次以 `*_IGNORED` 原因码丢弃且不改计数；同 `batch_id` 幂等 | `src/cowork_meet_ab/recovery_ramp_gate/service.py` | `tests/test_recovery_ramp_gate.py::TestRecoveryRampGateUnit::test_stale_phase_batch_and_late_old_sample_do_not_count` |
| 熔断回切写入的 `EMERGENCY_FREEZE` 层在半开放量后仍压住实验策略 | 恢复闸门已放行探活，但仲裁仍首选冻结规则，探活请求到不了推荐策略 | 恢复判定放行且首选为该实验冻结规则时，剔除冻结层并以 `use_cache=False` 重新仲裁原始实验层；判定拒绝时直接返回基线 | `src/cowork_meet_ab/router_app.py`、`src/cowork_meet_ab/space_mutex_matrix/service.py` | `tests/test_recovery_integration.py::TestRecoveryIntegration::test_half_open_system_ramp_quota_then_consecutive_batches_full_recovery` |

## 4. 核心一致性与工程不变式
- **版本单调与传播一致性**：`registry_head` 与 `exp_revisions` 在 `BEGIN IMMEDIATE` 锁下严格递增 `version_id`，任何成功换版或回切同步更新 `cache_epochs` 并广播新 `config_hash` 至 `space_mutex_matrix`、`noshow_breaker_gate`、`cowork_ab_ledger`。
- **确定性与链式防篡改**：相同 `(salt, layer_id, entity_key)` 在任意运行次序下映射同一分桶槽位；`cowork_ab_ledger` 每条记录基于规范化 JSON 计算 SHA-256 并链接 `prev_hash`，任意篡改均在全链校验时被精确定位。

## 5. 当前范围与运行边界
- 全部核心算法、SQLite WAL 持久化、HTTP JSON API 与 `unittest` 测试套件仅依赖 Python 3.11 标准库，支持离线与跨架构容器（`arm64` / `amd64`）直接运行。
- 当前范围为策略分流裁决、护栏熔断与统计评估引擎，不包含会议室物理门禁硬件联动与实时日历锁房接口。
