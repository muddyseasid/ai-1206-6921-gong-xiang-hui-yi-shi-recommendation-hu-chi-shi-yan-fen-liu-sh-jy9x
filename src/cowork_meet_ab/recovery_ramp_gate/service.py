from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable

from .contracts import (
    GUARDRAIL_BREACH_REASON_CODES,
    RECOVERY_BATCH_UNHEALTHY_REOPEN,
    RECOVERY_BREAKER_OPEN_BASELINE,
    RECOVERY_DUPLICATE_BATCH_IGNORED,
    RECOVERY_FULL_RECOVERY,
    RECOVERY_FULL_TRAFFIC,
    RECOVERY_HEALTHY_BATCH_COUNTED,
    RECOVERY_IDEMPOTENT_REPLAY,
    RECOVERY_INSUFFICIENT_BATCH_SAMPLES,
    RECOVERY_LATE_OLD_SAMPLE_IGNORED,
    RECOVERY_PHASE_OPENED,
    RECOVERY_PROBE_ADMITTED,
    RECOVERY_PROBE_QUOTA_EXHAUSTED,
    RECOVERY_STALE_PHASE_BATCH_IGNORED,
    RECOVERY_STREAK_PENDING,
    ProbeBatch,
    RecoveryBatchOutcome,
    RecoveryDecision,
    RecoveryMode,
    RecoveryRampConfig,
    RampStage,
)


def _state_value(value: Any) -> str:
    if value is None:
        return ""
    return getattr(value, "value", None) or str(value)


def _utc_now_stamp() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


@dataclass
class _RecoveryRuntime:
    """Mutable per-experiment recovery state; guarded by the service lock."""

    experiment_id: str
    layer_id: str = "layer_room_rank"
    mode: RecoveryMode = RecoveryMode.FULL_EXPERIMENT
    phase_epoch: int = 0
    stage_index: int = 0
    healthy_streak: int = 0
    required: int = 2
    last_batch_id: str | None = None
    last_batch_seq: int = 0
    last_batch_event_epoch: float | None = None
    phase_started_epoch: float = 0.0
    window_index: int = 0
    window_start_epoch: float = 0.0
    window_admitted: int = 0
    total_probe_admitted: int = 0
    total_quota_overflow: int = 0
    total_hold_baseline: int = 0


class RecoveryRampGateService:
    """System-side recovery adjudication and half-open probe pacing.

    The service consumes verdicts from the existing ``noshow_breaker_gate``
    guardrail check interface, keeps a phase-scoped consecutive-healthy-batch
    streak, and answers per-request traffic admission with a concurrency-safe
    probe quota. Requests beyond the quota are refused and routed to baseline
    by the orchestrator.
    """

    def __init__(
        self,
        config: RecoveryRampConfig | None = None,
        clock: Callable[[], float] | None = None,
        breaker_state_provider: Callable[[str], str | None] | None = None,
    ) -> None:
        self._config = config or RecoveryRampConfig()
        self._clock = clock or time.time
        self._breaker_state_provider = breaker_state_provider
        self._lock = threading.RLock()
        self._runtimes: dict[str, _RecoveryRuntime] = {}
        self._batch_outcomes: dict[tuple[str, str], RecoveryBatchOutcome] = {}

    def attach_breaker_state_provider(self, provider: Callable[[str], str | None]) -> None:
        """Wire a read-only provider of the existing breaker's authoritative state."""
        self._breaker_state_provider = provider

    # ------------------------------------------------------------------ config
    @property
    def config(self) -> RecoveryRampConfig:
        return self._config

    def update_config(self, config: RecoveryRampConfig) -> None:
        """Replace ramp policy without dropping live recovery progress."""
        with self._lock:
            self._config = config
            for runtime in self._runtimes.values():
                runtime.required = config.required_healthy_batches

    def configure(self, config: RecoveryRampConfig) -> None:
        self.update_config(config)

    def _now(self, now: float | None) -> float:
        return float(now) if now is not None else float(self._clock())

    # ------------------------------------------------------------- persistence
    def _runtime(self, experiment_id: str, layer_id: str = "") -> _RecoveryRuntime:
        runtime = self._runtimes.get(experiment_id)
        if runtime is None:
            runtime = _RecoveryRuntime(
                experiment_id=experiment_id,
                layer_id=layer_id or "layer_room_rank",
                required=self._config.required_healthy_batches,
            )
            self._runtimes[experiment_id] = runtime
        elif layer_id:
            runtime.layer_id = layer_id
        return runtime

    def get_runtime(self, experiment_id: str) -> dict[str, Any]:
        with self._lock:
            runtime = self._runtimes.get(experiment_id)
            return self._runtime_dict(runtime) if runtime is not None else {
                "experiment_id": experiment_id,
                "mode": RecoveryMode.FULL_EXPERIMENT.value,
                "phase_epoch": 0,
                "ramp_stage": 0,
                "healthy_batches": 0,
                "required_batches": self._config.required_healthy_batches,
                "window_admitted": 0,
                "probe_quota": self._current_quota(_RecoveryRuntime(experiment_id=experiment_id)),
            }

    def list_status(self) -> list[dict[str, Any]]:
        with self._lock:
            return [self._runtime_dict(rt) for rt in sorted(self._runtimes.values(), key=lambda r: r.experiment_id)]

    def status_dict(self) -> dict[str, Any]:
        return {"config": self._config.to_dict(), "runtimes": self.list_status()}

    def snapshot_row(self, experiment_id: str) -> dict[str, Any] | None:
        with self._lock:
            runtime = self._runtimes.get(experiment_id)
            return None if runtime is None else self._row_dict(runtime)

    def load_row(self, row: dict[str, Any]) -> _RecoveryRuntime:
        """Restore a durable recovery runtime row (after process restart)."""
        with self._lock:
            runtime = _RecoveryRuntime(
                experiment_id=str(row["experiment_id"]),
                layer_id=str(row.get("layer_id") or "layer_room_rank"),
                mode=RecoveryMode(str(row.get("phase") or RecoveryMode.BASELINE_HOLD.value)),
                phase_epoch=int(row.get("phase_epoch", 0) or 0),
                stage_index=int(row.get("ramp_stage", 0) or 0),
                healthy_streak=int(row.get("healthy_batches", 0) or 0),
                required=int(row.get("required_batches", self._config.required_healthy_batches) or self._config.required_healthy_batches),
                last_batch_id=row.get("last_batch_id"),
                last_batch_seq=int(row.get("last_batch_seq", 0) or 0),
                last_batch_event_epoch=_optional_float(row.get("last_batch_event_epoch")),
                phase_started_epoch=float(row.get("phase_started_epoch", 0.0) or 0.0),
                window_index=int(row.get("window_index", 0) or 0),
                window_start_epoch=float(row.get("window_start_epoch", 0.0) or 0.0),
                window_admitted=int(row.get("window_admitted", 0) or 0),
                total_probe_admitted=int(row.get("total_probe_admitted", 0) or 0),
                total_quota_overflow=int(row.get("total_quota_overflow", 0) or 0),
                total_hold_baseline=int(row.get("total_hold_baseline", 0) or 0),
            )
            self._runtimes[runtime.experiment_id] = runtime
            return runtime

    def reset(self, experiment_id: str | None = None) -> None:
        """Test/ops helper: drop in-memory recovery progress."""
        with self._lock:
            if experiment_id is None:
                self._runtimes.clear()
                self._batch_outcomes.clear()
            else:
                self._runtimes.pop(experiment_id, None)
                for key in [k for k in self._batch_outcomes if k[0] == experiment_id]:
                    self._batch_outcomes.pop(key, None)

    def set_mode(
        self,
        experiment_id: str,
        mode: RecoveryMode | str,
        *,
        layer_id: str = "layer_room_rank",
        now: float | None = None,
        phase_epoch: int | None = None,
    ) -> RecoveryDecision:
        """Explicitly force a recovery mode (used by ops/tests and reconciliation)."""
        moment = self._now(now)
        with self._lock:
            runtime = self._runtime(experiment_id, layer_id)
            runtime.mode = RecoveryMode(mode)
            if phase_epoch is not None:
                runtime.phase_epoch = int(phase_epoch)
            if runtime.mode == RecoveryMode.BASELINE_HOLD:
                runtime.healthy_streak = 0
                runtime.stage_index = 0
                runtime.window_admitted = 0
            if runtime.mode == RecoveryMode.HALF_OPEN_PROBE and runtime.phase_started_epoch == 0.0:
                runtime.phase_started_epoch = moment
            return self._build_decision(runtime, allowed=runtime.mode == RecoveryMode.FULL_EXPERIMENT,
                                      codes=[RECOVERY_BREAKER_OPEN_BASELINE if runtime.mode == RecoveryMode.BASELINE_HOLD else RECOVERY_PHASE_OPENED],
                                      now=moment, request_id="", quota=-1, remaining=-1)

    # ----------------------------------------------------------- data plane
    def decide_request(
        self,
        experiment_id: str,
        *,
        layer_id: str = "layer_room_rank",
        request_id: str = "",
        now: float | None = None,
    ) -> RecoveryDecision:
        """Return the traffic decision for one request and consume probe quota when admitted."""
        moment = self._now(now)
        with self._lock:
            runtime = self._runtime(experiment_id, layer_id)
            config = self._config

            if config.enabled:
                self._sync_from_breaker(runtime, moment)

            if not config.enabled or runtime.mode == RecoveryMode.FULL_EXPERIMENT:
                return self._build_decision(
                    runtime,
                    allowed=True,
                    codes=[RECOVERY_FULL_TRAFFIC],
                    now=moment,
                    request_id=request_id,
                    quota=-1,
                    remaining=-1,
                )

            if runtime.mode == RecoveryMode.BASELINE_HOLD:
                runtime.total_hold_baseline += 1
                return self._build_decision(
                    runtime,
                    allowed=False,
                    codes=[RECOVERY_BREAKER_OPEN_BASELINE],
                    now=moment,
                    request_id=request_id,
                    quota=-1,
                    remaining=0,
                )

            stage = self._stage_for(runtime.stage_index)
            window_seconds = max(1.0, float(stage.window_seconds or config.window_seconds))
            window_index = int(moment // window_seconds)
            if runtime.window_index != window_index:
                runtime.window_index = window_index
                runtime.window_start_epoch = window_index * window_seconds
                runtime.window_admitted = 0

            quota = int(stage.probe_quota)
            if quota <= 0 or runtime.window_admitted >= quota:
                runtime.total_quota_overflow += 1
                return self._build_decision(
                    runtime,
                    allowed=False,
                    codes=[RECOVERY_PROBE_QUOTA_EXHAUSTED],
                    now=moment,
                    request_id=request_id,
                    quota=quota,
                    remaining=0,
                )

            runtime.window_admitted += 1
            runtime.total_probe_admitted += 1
            return self._build_decision(
                runtime,
                allowed=True,
                codes=[RECOVERY_PROBE_ADMITTED],
                now=moment,
                request_id=request_id,
                quota=quota,
                remaining=quota - runtime.window_admitted,
            )

    # Descriptive aliases for callers that prefer adjudication vocabulary.
    def admit_request(self, experiment_id: str, **kwargs: Any) -> RecoveryDecision:
        return self.decide_request(experiment_id, **kwargs)

    def route_decision(self, experiment_id: str, **kwargs: Any) -> RecoveryDecision:
        return self.decide_request(experiment_id, **kwargs)

    # ---------------------------------------------------------- control plane
    def adjudicate(
        self,
        experiment_id: str,
        verdict: Any | None = None,
        batch: ProbeBatch | dict[str, Any] | None = None,
        now: float | None = None,
        layer_id: str = "",
    ) -> RecoveryBatchOutcome:
        """Consume an existing guardrail-check verdict and update the recovery phase.

        The verdict is the output of ``NoshowBreakerGateService.evaluate`` (the
        existing guardrail check interface). The returned outcome is the
        authoritative recovery decision for the batch and tells the orchestrator
        which breaker state to persist/reconcile.
        """
        moment = self._now(now)
        if isinstance(batch, dict):
            batch = ProbeBatch.from_dict(batch)
        if batch is None:
            batch = ProbeBatch()

        verdict_state = _state_value(getattr(verdict, "next_state", "")) if verdict is not None else ""
        verdict_reasons = tuple(getattr(verdict, "reason_codes", ()) or ()) if verdict is not None else ()
        verdict_layer = str(getattr(verdict, "layer_id", "") or "") if verdict is not None else ""

        batch_id = batch.batch_id or f"auto-{experiment_id}-{int(moment * 1000)}-{len(self._batch_outcomes)}"
        idem_key = (experiment_id, batch_id)
        if batch.batch_id and idem_key in self._batch_outcomes:
            prior = self._batch_outcomes[idem_key]
            return self._replay_outcome(prior)

        with self._lock:
            runtime = self._runtime(experiment_id, layer_id or verdict_layer)
            mode_before = runtime.mode
            reason_codes: list[str] = []
            counted = False
            authoritative: str | None = None

            breach = any(code in GUARDRAIL_BREACH_REASON_CODES for code in verdict_reasons)
            healthy = bool(batch.healthy_override) if batch.healthy_override is not None else not breach

            if verdict_state == "OPEN_ROLLED_BACK":
                if mode_before == RecoveryMode.HALF_OPEN_PROBE:
                    reason_codes.append(RECOVERY_BATCH_UNHEALTHY_REOPEN)
                    runtime.healthy_streak = 0
                    runtime.stage_index = 0
                    runtime.window_admitted = 0
                    runtime.window_index = 0
                runtime.mode = RecoveryMode.BASELINE_HOLD
                authoritative = BreakerStateValue.OPEN
                reason_codes.extend(code for code in verdict_reasons if code)
                if not reason_codes:
                    reason_codes.append(RECOVERY_BREAKER_OPEN_BASELINE)

            elif verdict_state == "HALF_OPEN_PROBE":
                # The existing gate only enters HALF_OPEN after a healthy,
                # sufficiently sampled guard check: this opens a fresh phase epoch.
                runtime.phase_epoch += 1
                runtime.mode = RecoveryMode.HALF_OPEN_PROBE
                runtime.stage_index = 0
                runtime.healthy_streak = 0
                runtime.phase_started_epoch = moment
                entry_window = max(
                    1.0,
                    float(self._config.stages[0].window_seconds if self._config.stages else self._config.window_seconds),
                )
                runtime.window_index = int(moment // entry_window)
                runtime.window_start_epoch = runtime.window_index * entry_window
                runtime.window_admitted = 0
                # Batch sequence numbers are scoped to a phase epoch, so the
                # monotonic watermark restarts with the new phase.
                runtime.last_batch_seq = 0
                runtime.last_batch_id = None
                runtime.last_batch_event_epoch = None
                reason_codes.append(RECOVERY_PHASE_OPENED)
                counted = self._count_healthy_batch(runtime, batch, moment, healthy, reason_codes)
                if runtime.healthy_streak >= self._config.required_healthy_batches:
                    runtime.mode = RecoveryMode.FULL_EXPERIMENT
                    authoritative = BreakerStateValue.CLOSED
                    reason_codes.append(RECOVERY_FULL_RECOVERY)
                else:
                    authoritative = BreakerStateValue.HALF_OPEN

            elif verdict_state == "WATCHING":
                if runtime.mode == RecoveryMode.HALF_OPEN_PROBE:
                    # Continuity is broken by a non-clean probe observation;
                    # restart the consecutive streak at the most conservative rung.
                    runtime.healthy_streak = 0
                    runtime.stage_index = 0
                    runtime.window_admitted = 0
                    reason_codes.append(RECOVERY_BATCH_UNHEALTHY_REOPEN)
                    authoritative = BreakerStateValue.HALF_OPEN
                reason_codes.extend(code for code in verdict_reasons if code)

            elif verdict_state == "CLOSED":
                if runtime.mode == RecoveryMode.FULL_EXPERIMENT:
                    reason_codes.append(RECOVERY_FULL_TRAFFIC)
                elif runtime.mode == RecoveryMode.BASELINE_HOLD:
                    # Defensive divergence guard: the recovery gate stays conservative.
                    reason_codes.append(RECOVERY_BREAKER_OPEN_BASELINE)
                    authoritative = BreakerStateValue.OPEN
                else:
                    counted = self._count_healthy_batch(runtime, batch, moment, healthy, reason_codes)
                    if counted and runtime.healthy_streak >= self._config.required_healthy_batches:
                        runtime.mode = RecoveryMode.FULL_EXPERIMENT
                        authoritative = BreakerStateValue.CLOSED
                        reason_codes.append(RECOVERY_FULL_RECOVERY)
                    else:
                        if counted:
                            reason_codes.append(RECOVERY_STREAK_PENDING)
                        authoritative = BreakerStateValue.HALF_OPEN

            else:
                # No usable verdict state: leave the runtime untouched and report.
                reason_codes.append(RECOVERY_FULL_TRAFFIC if runtime.mode == RecoveryMode.FULL_EXPERIMENT else RECOVERY_STREAK_PENDING)

            outcome = RecoveryBatchOutcome(
                experiment_id=runtime.experiment_id,
                layer_id=runtime.layer_id,
                mode_before=mode_before,
                mode_after=runtime.mode,
                counted=counted,
                batch_id=batch_id,
                batch_sequence=int(batch.sequence) if batch.sequence is not None else int(runtime.last_batch_seq),
                phase_epoch=runtime.phase_epoch,
                consecutive_healthy_batches=runtime.healthy_streak,
                required_healthy_batches=runtime.required,
                ramp_stage=runtime.stage_index,
                healthy=healthy and counted if counted else healthy,
                reason_codes=tuple(dict.fromkeys(reason_codes)),
                authoritative_breaker_state=authoritative,
            )
            self._batch_outcomes[idem_key] = outcome
            return outcome

    # Aliases matching common vocabulary for the control-plane entry.
    def record_probe_batch(self, experiment_id: str, **kwargs: Any) -> RecoveryBatchOutcome:
        return self.adjudicate(experiment_id, **kwargs)

    def process_guard_verdict(self, experiment_id: str, **kwargs: Any) -> RecoveryBatchOutcome:
        return self.adjudicate(experiment_id, **kwargs)

    # ------------------------------------------------------------- internals
    def _sync_from_breaker(self, runtime: _RecoveryRuntime, moment: float) -> None:
        """Align the recovery runtime with the existing breaker's state.

        The recovery controller is the traffic authority, but a breaker driven
        directly through the guard interface (or restored from durable storage)
        must still force baseline while it is OPEN.
        """
        provider = self._breaker_state_provider
        if provider is None:
            return
        try:
            raw_state = provider(runtime.experiment_id)
        except Exception:  # pragma: no cover - provider is internal wiring
            return
        state = _state_value(raw_state)
        if state == BreakerStateValue.OPEN and runtime.mode != RecoveryMode.BASELINE_HOLD:
            runtime.mode = RecoveryMode.BASELINE_HOLD
            runtime.healthy_streak = 0
            runtime.stage_index = 0
            runtime.window_admitted = 0
        elif state == BreakerStateValue.HALF_OPEN and runtime.mode == RecoveryMode.FULL_EXPERIMENT:
            runtime.mode = RecoveryMode.HALF_OPEN_PROBE
            if runtime.phase_epoch == 0:
                runtime.phase_epoch = 1
            runtime.healthy_streak = 0
            runtime.stage_index = 0
            if runtime.phase_started_epoch == 0.0:
                runtime.phase_started_epoch = moment

    def _stage_for(self, stage_index: int) -> RampStage:
        stages = self._config.stages or DEFAULT_FALLBACK_STAGES
        return stages[min(max(0, stage_index), len(stages) - 1)]

    def _count_healthy_batch(
        self,
        runtime: _RecoveryRuntime,
        batch: ProbeBatch,
        now: float,
        healthy: bool,
        codes: list[str],
    ) -> bool:
        """Validate phase freshness and count one consecutive healthy batch."""
        config = self._config
        effective_seq = batch.sequence if batch.sequence is not None else runtime.last_batch_seq + 1

        # A batch tagged with an older half-open epoch is a late sample from a
        # previous recovery phase and must never count toward the new streak.
        if batch.phase_epoch is not None and int(batch.phase_epoch) != runtime.phase_epoch:
            codes.append(RECOVERY_STALE_PHASE_BATCH_IGNORED)
            return False

        if batch.sequence is not None and int(batch.sequence) <= runtime.last_batch_seq:
            codes.append(RECOVERY_DUPLICATE_BATCH_IGNORED)
            return False

        observed = batch.observed_at_epoch
        if observed is not None:
            if observed < runtime.phase_started_epoch - config.clock_skew_tolerance_seconds:
                codes.append(RECOVERY_LATE_OLD_SAMPLE_IGNORED)
                return False
            if now - observed > config.max_batch_lateness_seconds:
                codes.append(RECOVERY_LATE_OLD_SAMPLE_IGNORED)
                return False

        if not healthy:
            codes.append(RECOVERY_BATCH_UNHEALTHY_REOPEN)
            runtime.healthy_streak = 0
            runtime.stage_index = 0
            return False

        if batch.sample_count > 0 and batch.sample_count < config.min_batch_samples:
            codes.append(RECOVERY_INSUFFICIENT_BATCH_SAMPLES)
            runtime.healthy_streak = 0
            runtime.stage_index = 0
            return False

        runtime.healthy_streak += 1
        runtime.last_batch_id = batch.batch_id or f"phase{runtime.phase_epoch}-seq{effective_seq}"
        runtime.last_batch_seq = int(effective_seq)
        runtime.last_batch_event_epoch = observed if observed is not None else now
        if config.advance_stage_on_healthy_batch:
            # The first counted batch keeps the smallest rung; each further
            # healthy batch opens the next quota rung for the following window.
            runtime.stage_index = min(runtime.healthy_streak - 1, len(config.stages) - 1) if config.stages else 0
        codes.append(RECOVERY_HEALTHY_BATCH_COUNTED)
        return True

    def _build_decision(
        self,
        runtime: _RecoveryRuntime,
        *,
        allowed: bool,
        codes: list[str],
        now: float,
        request_id: str,
        quota: int,
        remaining: int,
    ) -> RecoveryDecision:
        return RecoveryDecision(
            experiment_id=runtime.experiment_id,
            layer_id=runtime.layer_id,
            mode=runtime.mode,
            allowed_to_experiment=allowed,
            route_target="baseline_safe_fallback" if not allowed else "experiment_flow",
            reason_codes=tuple(codes),
            phase_epoch=runtime.phase_epoch,
            ramp_stage=runtime.stage_index,
            probe_quota=quota,
            admitted_in_window=runtime.window_admitted,
            remaining_quota=remaining,
            window_start_epoch=runtime.window_start_epoch,
            consecutive_healthy_batches=runtime.healthy_streak,
            required_healthy_batches=runtime.required,
            request_id=request_id,
            decision_epoch=now,
        )

    def _runtime_dict(self, runtime: _RecoveryRuntime) -> dict[str, Any]:
        stage = self._stage_for(runtime.stage_index)
        return {
            "experiment_id": runtime.experiment_id,
            "layer_id": runtime.layer_id,
            "mode": runtime.mode.value,
            "phase_epoch": runtime.phase_epoch,
            "ramp_stage": runtime.stage_index,
            "current_probe_quota": int(stage.probe_quota),
            "window_seconds": float(stage.window_seconds or self._config.window_seconds),
            "healthy_batches": runtime.healthy_streak,
            "required_batches": runtime.required,
            "last_batch_id": runtime.last_batch_id,
            "last_batch_seq": runtime.last_batch_seq,
            "last_batch_event_epoch": runtime.last_batch_event_epoch,
            "phase_started_epoch": runtime.phase_started_epoch,
            "window_index": runtime.window_index,
            "window_start_epoch": runtime.window_start_epoch,
            "window_admitted": runtime.window_admitted,
            "remaining_in_window": max(0, int(stage.probe_quota) - runtime.window_admitted)
            if runtime.mode == RecoveryMode.HALF_OPEN_PROBE
            else None,
            "total_probe_admitted": runtime.total_probe_admitted,
            "total_quota_overflow": runtime.total_quota_overflow,
            "total_hold_baseline": runtime.total_hold_baseline,
            "updated_at_utc": _utc_now_stamp(),
        }

    def _row_dict(self, runtime: _RecoveryRuntime) -> dict[str, Any]:
        return {
            "experiment_id": runtime.experiment_id,
            "layer_id": runtime.layer_id,
            "phase": runtime.mode.value,
            "phase_epoch": runtime.phase_epoch,
            "ramp_stage": runtime.stage_index,
            "healthy_batches": runtime.healthy_streak,
            "required_batches": runtime.required,
            "last_batch_id": runtime.last_batch_id,
            "last_batch_seq": runtime.last_batch_seq,
            "last_batch_event_epoch": runtime.last_batch_event_epoch,
            "phase_started_epoch": runtime.phase_started_epoch,
            "window_index": runtime.window_index,
            "window_start_epoch": runtime.window_start_epoch,
            "window_admitted": runtime.window_admitted,
            "total_probe_admitted": runtime.total_probe_admitted,
            "total_quota_overflow": runtime.total_quota_overflow,
            "total_hold_baseline": runtime.total_hold_baseline,
            "updated_at_utc": _utc_now_stamp(),
        }

    @staticmethod
    def _replay_outcome(prior: RecoveryBatchOutcome) -> RecoveryBatchOutcome:
        from dataclasses import replace

        return replace(prior, reason_codes=tuple(list(prior.reason_codes) + [RECOVERY_IDEMPOTENT_REPLAY]))


class BreakerStateValue:
    """String constants matching noshow_breaker_gate.BreakerState values."""

    CLOSED = "CLOSED"
    HALF_OPEN = "HALF_OPEN_PROBE"
    OPEN = "OPEN_ROLLED_BACK"


DEFAULT_FALLBACK_STAGES: tuple[RampStage, ...] = (RampStage(stage_index=0, probe_quota=10**9),)


def _optional_float(raw: Any) -> float | None:
    if raw is None or raw == "":
        return None
    return float(raw)
