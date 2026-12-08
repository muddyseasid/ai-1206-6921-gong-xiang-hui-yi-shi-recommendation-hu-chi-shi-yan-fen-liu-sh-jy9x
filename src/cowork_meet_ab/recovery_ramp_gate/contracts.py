from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class RecoveryMode(str, Enum):
    """Authoritative recovery phase used by the data-plane traffic gate."""

    BASELINE_HOLD = "BASELINE_HOLD"
    HALF_OPEN_PROBE = "HALF_OPEN_PROBE"
    FULL_EXPERIMENT = "FULL_EXPERIMENT"


# Stable reason codes emitted by the recovery adjudication / admission path.
RECOVERY_FULL_TRAFFIC = "RECOVERY_FULL_TRAFFIC"
RECOVERY_BREAKER_OPEN_BASELINE = "RECOVERY_BREAKER_OPEN_HOLD_BASELINE"
RECOVERY_PROBE_ADMITTED = "RECOVERY_PROBE_QUOTA_ADMITTED"
RECOVERY_PROBE_QUOTA_EXHAUSTED = "RECOVERY_PROBE_QUOTA_EXHAUSTED_BASELINE"
RECOVERY_PHASE_OPENED = "RECOVERY_HALF_OPEN_PHASE_OPENED"
RECOVERY_HEALTHY_BATCH_COUNTED = "RECOVERY_HEALTHY_PROBE_BATCH_COUNTED"
RECOVERY_STREAK_PENDING = "RECOVERY_HEALTHY_STREAK_PENDING"
RECOVERY_FULL_RECOVERY = "RECOVERY_CONSECUTIVE_HEALTHY_BATCHES_FULL"
RECOVERY_BATCH_UNHEALTHY_REOPEN = "RECOVERY_UNHEALTHY_PROBE_BATCH_RESET"
RECOVERY_STALE_PHASE_BATCH_IGNORED = "RECOVERY_STALE_PHASE_BATCH_IGNORED"
RECOVERY_LATE_OLD_SAMPLE_IGNORED = "RECOVERY_LATE_OLD_SAMPLE_IGNORED"
RECOVERY_DUPLICATE_BATCH_IGNORED = "RECOVERY_DUPLICATE_BATCH_IGNORED"
RECOVERY_INSUFFICIENT_BATCH_SAMPLES = "RECOVERY_INSUFFICIENT_PROBE_BATCH_SAMPLES"
RECOVERY_IDEMPOTENT_REPLAY = "RECOVERY_BATCH_IDEMPOTENT_REPLAY"


# Breach reason codes produced by noshow_breaker_gate (kept local so the
# recovery package stays independently importable, like every other subsystem).
GUARDRAIL_BREACH_REASON_CODES: frozenset[str] = frozenset(
    {
        "SRM_ALLOCATION_MISMATCH",
        "HARD_NOSHOW_CAP_BREACHED",
        "NOSHOW_RATE_EXCEEDED",
        "NOSHOW_DELTA_OVER_CONTROL_EXCEEDED",
        "CANCEL_RATE_EXCEEDED",
        "OVERTIME_OCCUPANCY_EXCEEDED",
    }
)


def parse_epoch_utc(raw: Any) -> float | None:
    """Parse an epoch number or ISO-8601 timestamp (``Z`` / offset / naive UTC) to epoch seconds."""
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, (int, float)):
        return float(raw)
    text = str(raw).strip()
    if not text:
        return None
    try:
        return float(text)
    except ValueError:
        pass
    from datetime import datetime, timezone

    candidate = text[:-1] + "+00:00" if text.endswith("Z") else text
    try:
        parsed = datetime.fromisoformat(candidate)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.timestamp()


def _optional_int(raw: Any) -> int | None:
    if raw is None or raw == "":
        return None
    return int(raw)


@dataclass(frozen=True)
class RampStage:
    """One system-controlled ramp rung: at most ``probe_quota`` probe admissions per window."""

    stage_index: int
    probe_quota: int
    probe_ratio: float = 0.0
    window_seconds: float = 300.0

    @classmethod
    def from_dict(cls, raw: dict[str, Any], index: int = 0, default_window: float = 300.0) -> "RampStage":
        return cls(
            stage_index=int(raw.get("stage_index", index)),
            probe_quota=max(0, int(raw.get("probe_quota", 0))),
            probe_ratio=float(raw.get("probe_ratio", 0.0)),
            window_seconds=float(raw.get("window_seconds", default_window)),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "stage_index": self.stage_index,
            "probe_quota": self.probe_quota,
            "probe_ratio": self.probe_ratio,
            "window_seconds": self.window_seconds,
        }


DEFAULT_RAMP_STAGES: tuple[RampStage, ...] = (
    RampStage(stage_index=0, probe_quota=24, probe_ratio=0.05, window_seconds=300.0),
    RampStage(stage_index=1, probe_quota=60, probe_ratio=0.10, window_seconds=300.0),
    RampStage(stage_index=2, probe_quota=150, probe_ratio=0.25, window_seconds=300.0),
    RampStage(stage_index=3, probe_quota=400, probe_ratio=0.50, window_seconds=300.0),
)


@dataclass(frozen=True)
class RecoveryRampConfig:
    """Configuration for half-open pacing, batch confirmation and stale-sample exclusion."""

    enabled: bool = True
    required_healthy_batches: int = 2
    window_seconds: float = 300.0
    min_batch_samples: int = 80
    max_batch_lateness_seconds: float = 3600.0
    clock_skew_tolerance_seconds: float = 5.0
    advance_stage_on_healthy_batch: bool = True
    stages: tuple[RampStage, ...] = DEFAULT_RAMP_STAGES

    @classmethod
    def from_dict(cls, raw: dict[str, Any] | None) -> "RecoveryRampConfig":
        if not raw:
            return cls()
        window = float(raw.get("window_seconds", 300.0))
        stages_raw = raw.get("stages")
        if stages_raw:
            stages = tuple(
                RampStage.from_dict(item, index=i, default_window=window)
                for i, item in enumerate(stages_raw)
                if isinstance(item, dict)
            )
            if not stages:
                stages = DEFAULT_RAMP_STAGES
        else:
            stages = DEFAULT_RAMP_STAGES
        return cls(
            enabled=bool(raw.get("enabled", True)),
            required_healthy_batches=max(1, int(raw.get("required_healthy_batches", 2))),
            window_seconds=max(1.0, window),
            min_batch_samples=int(raw.get("min_batch_samples", 80)),
            max_batch_lateness_seconds=float(raw.get("max_batch_lateness_seconds", 3600.0)),
            clock_skew_tolerance_seconds=float(raw.get("clock_skew_tolerance_seconds", 5.0)),
            advance_stage_on_healthy_batch=bool(raw.get("advance_stage_on_healthy_batch", True)),
            stages=stages,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "enabled": self.enabled,
            "required_healthy_batches": self.required_healthy_batches,
            "window_seconds": self.window_seconds,
            "min_batch_samples": self.min_batch_samples,
            "max_batch_lateness_seconds": self.max_batch_lateness_seconds,
            "clock_skew_tolerance_seconds": self.clock_skew_tolerance_seconds,
            "advance_stage_on_healthy_batch": self.advance_stage_on_healthy_batch,
            "stages": [s.to_dict() for s in self.stages],
        }


@dataclass(frozen=True)
class ProbeBatch:
    """One guardrail check batch collected from half-open probe traffic.

    ``phase_epoch`` / ``sequence`` / ``observed_at_epoch`` let the controller
    reject late samples that belong to a previous half-open phase.
    """

    batch_id: str = ""
    sequence: int | None = None
    phase_epoch: int | None = None
    observed_at_epoch: float | None = None
    submitted_at_epoch: float | None = None
    sample_count: int = 0
    healthy_override: bool | None = None

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "ProbeBatch":
        if not isinstance(raw, dict):
            raise ValueError("ProbeBatch raw payload must be an object")
        observed = raw.get("observed_at_epoch")
        observed_epoch = float(observed) if isinstance(observed, (int, float)) and not isinstance(observed, bool) else parse_epoch_utc(
            raw.get("observed_at_utc", raw.get("batch_time_utc", raw.get("observed_at")))
        )
        submitted = raw.get("submitted_at_epoch")
        submitted_epoch = float(submitted) if isinstance(submitted, (int, float)) and not isinstance(submitted, bool) else parse_epoch_utc(
            raw.get("submitted_at_utc")
        )
        healthy = raw.get("healthy") if "healthy" in raw else raw.get("healthy_override")
        return cls(
            batch_id=str(raw.get("batch_id") or raw.get("probe_batch_id") or ""),
            sequence=_optional_int(raw.get("batch_seq", raw.get("batch_sequence", raw.get("sequence", raw.get("probe_batch_seq"))))),
            phase_epoch=_optional_int(raw.get("phase_epoch", raw.get("half_open_epoch", raw.get("recovery_epoch")))),
            observed_at_epoch=observed_epoch,
            submitted_at_epoch=submitted_epoch,
            sample_count=int(raw.get("sample_count", 0) or 0),
            healthy_override=None if healthy is None else bool(healthy),
        )

    @classmethod
    def from_telemetry(cls, raw: dict[str, Any], *, sample_count: int = 0) -> "ProbeBatch":
        batch = cls.from_dict(raw)
        if sample_count:
            object.__setattr__(batch, "sample_count", int(sample_count))
        return batch

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "sequence": self.sequence,
            "phase_epoch": self.phase_epoch,
            "observed_at_epoch": self.observed_at_epoch,
            "submitted_at_epoch": self.submitted_at_epoch,
            "sample_count": self.sample_count,
            "healthy_override": self.healthy_override,
        }


@dataclass(frozen=True)
class RecoveryDecision:
    """Per-request recovery adjudication: whether this request may take experiment flow."""

    experiment_id: str
    layer_id: str
    mode: RecoveryMode
    allowed_to_experiment: bool
    route_target: str
    reason_codes: tuple[str, ...]
    phase_epoch: int
    ramp_stage: int
    probe_quota: int
    admitted_in_window: int
    remaining_quota: int
    window_start_epoch: float
    consecutive_healthy_batches: int
    required_healthy_batches: int
    request_id: str = ""
    decision_epoch: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return {
            "experiment_id": self.experiment_id,
            "layer_id": self.layer_id,
            "mode": self.mode.value,
            "allowed_to_experiment": self.allowed_to_experiment,
            "route_target": self.route_target,
            "reason_codes": list(self.reason_codes),
            "phase_epoch": self.phase_epoch,
            "ramp_stage": self.ramp_stage,
            "probe_quota": self.probe_quota,
            "admitted_in_window": self.admitted_in_window,
            "remaining_quota": self.remaining_quota,
            "window_start_epoch": self.window_start_epoch,
            "consecutive_healthy_batches": self.consecutive_healthy_batches,
            "required_healthy_batches": self.required_healthy_batches,
            "request_id": self.request_id,
            "decision_epoch": self.decision_epoch,
        }


@dataclass(frozen=True)
class RecoveryBatchOutcome:
    """Result of adjudicating one guardrail check batch against the recovery phase."""

    experiment_id: str
    layer_id: str
    mode_before: RecoveryMode
    mode_after: RecoveryMode
    counted: bool
    batch_id: str
    batch_sequence: int
    phase_epoch: int
    consecutive_healthy_batches: int
    required_healthy_batches: int
    ramp_stage: int
    healthy: bool
    reason_codes: tuple[str, ...] = field(default_factory=tuple)
    authoritative_breaker_state: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "experiment_id": self.experiment_id,
            "layer_id": self.layer_id,
            "mode_before": self.mode_before.value,
            "mode_after": self.mode_after.value,
            "counted": self.counted,
            "batch_id": self.batch_id,
            "batch_sequence": self.batch_sequence,
            "phase_epoch": self.phase_epoch,
            "consecutive_healthy_batches": self.consecutive_healthy_batches,
            "required_healthy_batches": self.required_healthy_batches,
            "ramp_stage": self.ramp_stage,
            "healthy": self.healthy,
            "reason_codes": list(self.reason_codes),
            "authoritative_breaker_state": self.authoritative_breaker_state,
        }
