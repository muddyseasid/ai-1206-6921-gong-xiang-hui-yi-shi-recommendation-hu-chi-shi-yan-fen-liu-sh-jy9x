> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# cowork_meet_ab

企业行政共享会议室推荐互斥实验分流与爽约取消率护栏熔断引擎（Python 3.11 纯标准库实现）。

## 核心能力

- **请求清洗与确定性分流**：`room_req_router` 清洗会议人数（含全角数字与中文后缀）、时长与投影投屏需求，并通过 SHA-256 盐值哈希完成正交层与互斥层分桶。
- **互斥域优先级仲裁与半开时间窗校验**：`space_mutex_matrix` 按 `EMERGENCY_FREEZE > MUTEX_DOMAIN_EXCLUSIVE > ORTHOGONAL_LAYER > BASELINE_FALLBACK` 四档优先级仲裁规则冲突，并将混合时区时间统一折算为 UTC 后执行 `[start, end)` 半开窗口校验与同层重叠扫描。
- **SRM 校验与 Welford 护栏监控**：`srm_traffic_probe` 使用纯标准库数学函数实现 Pearson 卡方 SRM 检验（含多自由度上尾不完全 Gamma 近似）与单趟 Welford 爽约率方差估计。
- **爽约/取消/超时占用自动熔断**：`noshow_breaker_gate` 维护四态熔断状态机，在样本量与多信号阈值越界时自动触发回切基线。
- **数值稳定转化提升评估**：`room_uplift_eval` 采用平移 LogSumExp 与 Max-Shift Softmax 处理极端 Logits，并对空实验组、零转化与全转化退化分桶执行除零防护及 Wilson 区间估计。
- **SQLite WAL 乐观锁与缓存失效广播**：`meet_exp_registry` 在 `BEGIN IMMEDIATE` 事务内校验 `expected_version` 防止过期提交覆盖，并在发布或熔断回切后更新 `config_hash` 同步失效下游三个子系统缓存。
- **哈希链台账与原子快照导出**：`cowork_ab_ledger` 维护 SHA-256 哈希链分流与熔断凭证，支持全链篡改检测与同目录临时文件配合 `os.replace` 原子导出。
- **分布外请求拒判与隔离**：`room_guard_eval` 基于温度缩放概率校准与 Helmholtz 自由能检测分布外低证据 Logits，并隔离跨区园区与异常流量请求。
- **恢复判定与半开阶梯放量**：`recovery_ramp_gate` 消费既有护栏检查裁决，按相位纪元维护当前半开阶段连续健康探活批次（迟到旧样本按纪元/序号/时间戳剔除），并以线程安全的滚动窗口绝对探活额度控制放量——额度内走实验探活、并发超额部分走基线；熔断相位与批次进度持久化到 SQLite，服务重启或发布无关图层后护栏仍保持熔断、流量继续走基线，连续健康批次达标后才恢复全量。

## 目录结构

```text
configs/                # 护栏阈值、恢复放量阶梯与实验层规则配置
docs/                   # DESIGN.md（架构设计）与 SPEC.md（数据契约与公式）
sample_data/            # 含正常请求与脏/退化边界的测试样例
src/cowork_meet_ab/     # 9 个独立领域子包 + 顶层编排/WAL/HTTP/CLI
tests/                  # 单元测试与端到端集成测试（unittest）
```

## 快速运行

```bash
# 运行完整单元测试（零第三方依赖）
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v

# 运行端到端样例演示（含分流、护栏熔断与原子导出）
PYTHONPATH=src python3 -m cowork_meet_ab.cli demo

# 运行退化与边界诊断场景
PYTHONPATH=src python3 -m cowork_meet_ab.cli degraded

# 启动标准库 HTTP API（默认监听 0.0.0.0:8000，Compose 映射 19421:8000）
PYTHONPATH=src python3 -m cowork_meet_ab.http_server --host 0.0.0.0 --port 8000
```

## 恢复判定与半开放量

熔断后 `/api/breaker/check` 的响应在原有 `breaker_verdict` 之外新增 `recovery_adjudication`：

```bash
# 1) 上报单个护栏批次（body 即 srm_noshow_dirty.json 的 telemetry_batches[i]）：
#    越界即熔断回切；健康且样本充足的批次开启/推进当前半开相位
curl -s http://127.0.0.1:8000/api/breaker/check -H 'Content-Type: application/json' -d '{
  "experiment_id": "exp_neural_proximity_v2", "layer_id": "layer_room_rank",
  "sample_count": 120, "treatment_noshow_rate": 0.06, "control_noshow_rate": 0.06,
  "cancel_rate": 0.10, "overtime_occupancy_rate": 0.05,
  "batch_id": "probe-batch-1", "batch_seq": 1
}'

# 2) 查看恢复相位、连续健康批次数与当前窗口探活额度
curl -s http://127.0.0.1:8000/api/recovery/status

# 3) 数据面分流：/api/pipeline/route 按恢复判定接流——
#    OPEN 全部走基线；HALF_OPEN 仅放行额度内探活，超额并发走基线；
#    连续 N 个当前相位的新鲜健康批次后恢复全量
curl -s http://127.0.0.1:8000/api/pipeline/route -H 'Content-Type: application/json' \
  -d '{"request":{"request_id":"r1","requester_id":"emp_2","campus_id":"BJ-HQ",
       "attendee_count":6,"duration_minutes":30,"slot_start_utc":"2026-12-06T03:00:00Z"}}'
```

放量阶梯与连续健康批次要求在 `configs/cowork_ab_policy.json` 的 `recovery_ramp` 中配置（`required_healthy_batches`、`window_seconds`、各档 `probe_quota`）。恢复相位持久化于 SQLite `recovery_runtime` 表，重启或发布无关图层均不解除熔断。

## 容器启动

```bash
docker compose up --build -d
curl -s http://127.0.0.1:19421/healthz
```
