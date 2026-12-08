"""Top-level convenience alias for the recovery ramp gate subsystem.

The canonical implementation lives in :mod:`cowork_meet_ab.recovery_ramp_gate`
(following the repository's one-subpackage-per-capability layout); this module
re-exports its public API for callers that prefer the shorter import path.
"""

from __future__ import annotations

from cowork_meet_ab.recovery_ramp_gate.contracts import (
    DEFAULT_RAMP_STAGES,
    GUARDRAIL_BREACH_REASON_CODES,
    ProbeBatch,
    RampStage,
    RecoveryBatchOutcome,
    RecoveryDecision,
    RecoveryMode,
    RecoveryRampConfig,
    parse_epoch_utc,
)
from cowork_meet_ab.recovery_ramp_gate.service import RecoveryRampGateService

RecoveryGateService = RecoveryRampGateService
RecoveryRampCoordinator = RecoveryRampGateService
RecoveryCoordinator = RecoveryRampGateService
RecoveryController = RecoveryRampGateService
RecoveryRampPolicy = RecoveryRampConfig
RampStagePolicy = RampStage
RecoveryPhase = RecoveryMode
RecoveryBatchVerdict = RecoveryBatchOutcome

__all__ = [
    "DEFAULT_RAMP_STAGES",
    "GUARDRAIL_BREACH_REASON_CODES",
    "ProbeBatch",
    "RampStage",
    "RampStagePolicy",
    "RecoveryBatchOutcome",
    "RecoveryBatchVerdict",
    "RecoveryController",
    "RecoveryCoordinator",
    "RecoveryDecision",
    "RecoveryGateService",
    "RecoveryMode",
    "RecoveryPhase",
    "RecoveryRampConfig",
    "RecoveryRampCoordinator",
    "RecoveryRampGateService",
    "RecoveryRampPolicy",
    "parse_epoch_utc",
]
