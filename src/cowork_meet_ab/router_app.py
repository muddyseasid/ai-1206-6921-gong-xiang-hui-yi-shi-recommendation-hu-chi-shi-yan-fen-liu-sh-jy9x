from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from cowork_meet_ab.cowork_ab_ledger.contracts import LedgerEntry, LedgerEventKind
from cowork_meet_ab.cowork_ab_ledger.service import CoworkAbLedgerService
from cowork_meet_ab.meet_exp_registry.contracts import RevisionPublishRequest
from cowork_meet_ab.meet_exp_registry.service import MeetExpRegistryService
from cowork_meet_ab.noshow_breaker_gate.contracts import BreakerState, GuardrailSignal, GuardrailThresholds
from cowork_meet_ab.noshow_breaker_gate.service import NoshowBreakerGateService
from cowork_meet_ab.recovery_ramp_gate.contracts import (
    ProbeBatch,
    RecoveryMode,
    RecoveryRampConfig,
)
from cowork_meet_ab.recovery_ramp_gate.service import RecoveryRampGateService
from cowork_meet_ab.room_guard_eval.contracts import GuardEvalInput, GuardPolicyConfig
from cowork_meet_ab.room_guard_eval.service import RoomGuardEvalService
from cowork_meet_ab.room_req_router.contracts import LayerHashSpec, RawRoomRequest
from cowork_meet_ab.room_req_router.service import RoomReqRouterService
from cowork_meet_ab.room_uplift_eval.contracts import CohortConversionInput
from cowork_meet_ab.room_uplift_eval.service import RoomUpliftEvalService
from cowork_meet_ab.space_mutex_matrix.contracts import ExperimentLayerRule, PriorityTier
from cowork_meet_ab.space_mutex_matrix.service import SpaceMutexMatrixService
from cowork_meet_ab.srm_traffic_probe.contracts import ArmTrafficSample
from cowork_meet_ab.srm_traffic_probe.service import SrmTrafficProbeService
from cowork_meet_ab.wal_vault import WalVault


class RoomRoutingOrchestrator:
    """Top-level coordinator composing all eight independent meeting room A/B subsystems."""

    def __init__(
        self,
        db_path: str | Path,
        policy: dict[str, Any] | None = None,
        layers: list[dict[str, Any]] | None = None,
    ) -> None:
        self.vault = WalVault(db_path)
        self.router = RoomReqRouterService()
        self.matrix = SpaceMutexMatrixService()
        self.srm_probe = SrmTrafficProbeService()
        self.breaker = NoshowBreakerGateService()
        self.uplift = RoomUpliftEvalService()
        self.ledger = CoworkAbLedgerService()
        self.registry = MeetExpRegistryService(
            vault=self.vault,
            matrix_service=self.matrix,
            breaker_service=self.breaker,
            ledger_service=self.ledger,
        )
        self.guard = RoomGuardEvalService()
        self.recovery = RecoveryRampGateService(
            breaker_state_provider=lambda experiment_id: self.breaker.get_snapshot(experiment_id).state.value
        )

        stored_rows = self.vault.load_ledger_rows()
        if stored_rows:
            self.ledger.load_entries([LedgerEntry.from_dict(r) for r in stored_rows])

        active = self.registry.get_active_revision()
        if active is None and policy is not None and layers is not None:
            rev, _ = self.registry.publish_revision(
                RevisionPublishRequest(
                    expected_version=0,
                    policy=policy,
                    layers=layers,
                    actor="bootstrap",
                    reason="initial_policy_seed",
                    status="ACTIVE",
                )
            )
            self._sync_policy_settings(rev.policy)
        elif active is not None:
            self._sync_policy_settings(active.policy)
        elif policy is not None:
            self._sync_policy_settings(policy)

        # Restore tripped breaker and half-open ramp progress after restart so
        # a reboot never silently returns recovered traffic to a held experiment.
        self._restore_durable_guard_state()

    @classmethod
    def from_config_files(
        cls,
        db_path: str | Path,
        policy_path: str | Path,
        layers_path: str | Path,
    ) -> RoomRoutingOrchestrator:
        policy = json.loads(Path(policy_path).read_text(encoding="utf-8"))
        layers_doc = json.loads(Path(layers_path).read_text(encoding="utf-8"))
        layers = list(layers_doc.get("layers", []))
        return cls(db_path=db_path, policy=policy, layers=layers)

    def _restore_durable_guard_state(self) -> None:
        """Rehydrate breaker snapshots and recovery ramp rows from SQLite."""
        for row in self.vault.list_breaker_states():
            self.breaker.restore_persisted_state(row)
        for row in self.vault.list_recovery_runtime_rows():
            self.recovery.load_row(row)

    def persist_recovery_state(self, experiment_id: str) -> None:
        row = self.recovery.snapshot_row(experiment_id)
        if row is not None:
            self.vault.save_recovery_runtime(row)

    def _sync_policy_settings(self, policy: dict[str, Any]) -> None:
        srm_cfg = policy.get("srm") or {}
        guard_cfg = policy.get("guardrails") or {}
        ood_cfg = policy.get("ood_guard") or {}
        uplift_cfg = policy.get("uplift") or {}
        ramp_cfg = policy.get("recovery_ramp") or {}

        self.srm_probe = SrmTrafficProbeService(
            default_alpha=float(srm_cfg.get("alpha", 0.001)),
            min_total_samples=int(srm_cfg.get("min_total_samples", 50)),
            variance_eps=float(guard_cfg.get("variance_eps", 1e-12)),
        )
        # Update thresholds in place: replacing the gate would discard OPEN /
        # HALF_OPEN snapshots when an unrelated layer publish bumps config_hash.
        guard_thresholds = GuardrailThresholds.from_dict(guard_cfg)
        self.breaker.update_default_thresholds(guard_thresholds)
        self.registry.breaker_service = self.breaker
        self.recovery.update_config(RecoveryRampConfig.from_dict(ramp_cfg))
        self.guard = RoomGuardEvalService(
            policy=GuardPolicyConfig.from_dict(
                ood_cfg,
                allowed_campuses=policy.get("allowed_campuses"),
            )
        )
        self.uplift = RoomUpliftEvalService(
            confidence_z=float(uplift_cfg.get("confidence_z", 1.959963984540054)),
            min_control_rate=float(uplift_cfg.get("min_control_rate_for_relative", 1e-12)),
        )

    def _active_revision_or_raise(self):
        active = self.registry.get_active_revision()
        if active is None:
            raise RuntimeError("no active experiment revision initialized in WalVault")
        return active

    def _append_and_persist_ledger(
        self,
        event_kind: LedgerEventKind,
        request_id: str,
        experiment_id: str,
        bucket_id: int,
        decision: str,
        config_hash: str,
        payload: dict[str, Any],
    ) -> LedgerEntry:
        entry = self.ledger.append_record(
            event_kind=event_kind,
            request_id=request_id,
            experiment_id=experiment_id,
            bucket_id=bucket_id,
            decision=decision,
            config_hash=config_hash,
            payload=payload,
        )
        self.vault.append_ledger_row(entry.to_dict())
        return entry

    def route_meeting_request(
        self,
        raw_payload: dict[str, Any],
        query_time_utc: str | None = None,
        now_epoch: float | None = None,
    ) -> dict[str, Any]:
        active = self._active_revision_or_raise()
        raw_req = RawRoomRequest.from_dict(raw_payload)
        cleaned = self.router.clean_request(raw_req)

        guard_input = GuardEvalInput(
            request_id=cleaned.request_id,
            campus_id=cleaned.campus_id,
            requester_tier=cleaned.requester_tier,
            attendee_count=cleaned.attendee_count,
            duration_minutes=cleaned.duration_minutes,
            lead_time_hours=cleaned.lead_time_hours,
            requester_noshow_rate=cleaned.requester_noshow_rate,
            candidate_logits=tuple(float(v) for v in raw_payload.get("candidate_logits", (5.8, 1.4, -0.3, -1.0))),
        )
        guard_result = self.guard.evaluate_request(guard_input)

        total_buckets = int(active.policy.get("total_buckets", 1000))
        rules = [ExperimentLayerRule.from_dict(r) for r in active.layers]
        layer_specs_map: dict[str, LayerHashSpec] = {}
        for rule in rules:
            if rule.layer_id not in layer_specs_map:
                layer_specs_map[rule.layer_id] = LayerHashSpec(
                    layer_id=rule.layer_id,
                    salt=rule.salt,
                    total_buckets=total_buckets,
                    hash_unit="requester_id",
                )

        _, allocations = self.router.assign_layers(cleaned, list(layer_specs_map.values()))
        buckets_by_layer = {lid: alloc.bucket for lid, alloc in allocations.items()}

        if not cleaned.valid or not guard_result.accepted_for_experiment:
            isolated_entry = self._append_and_persist_ledger(
                event_kind=LedgerEventKind.OOD_ISOLATION,
                request_id=cleaned.request_id,
                experiment_id="exp_baseline_v1",
                bucket_id=-1,
                decision="ISOLATE_TO_BASELINE",
                config_hash=active.config_hash,
                payload={
                    "cleaned_valid": cleaned.valid,
                    "request_diagnostics": list(cleaned.diagnostic_codes),
                    "guard_reasons": list(guard_result.reason_codes),
                    "free_energy": guard_result.free_energy,
                },
            )
            return {
                "request_id": cleaned.request_id,
                "version_id": active.version_id,
                "config_hash": active.config_hash,
                "cleaned_request": cleaned.to_dict(),
                "guard_eval": guard_result.to_dict(),
                "isolated_to_baseline": True,
                "effective_strategy": "baseline_safe_fallback",
                "arbitration": None,
                "allocations": {k: v.to_dict() for k, v in allocations.items()},
                "ledger_entry": isolated_entry.to_dict(),
            }

        eff_time = query_time_utc or cleaned.slot_start_utc or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        arbitration = self.matrix.arbitrate(
            rules=rules,
            buckets_by_layer=buckets_by_layer,
            query_time_utc=eff_time,
            config_hash=active.config_hash,
        )
        primary = arbitration.primary_rule
        exp_id = primary.experiment_id if primary else "exp_baseline_v1"
        primary_bucket = buckets_by_layer.get(primary.layer_id, 0) if primary else 0

        # Recovery adjudication drives traffic split: OPEN holds everything on
        # baseline; HALF_OPEN admits only the system-allocated probe quota and
        # sends concurrent overflow to baseline; FULL restores experiment flow.
        recovery_decision = self.recovery.decide_request(
            exp_id,
            layer_id=primary.layer_id if primary else "layer_baseline",
            request_id=cleaned.request_id,
            now=now_epoch,
        )
        self.persist_recovery_state(exp_id)

        if not recovery_decision.allowed_to_experiment:
            gate_entry = self._append_and_persist_ledger(
                event_kind=LedgerEventKind.RECOVERY_TRAFFIC_GATE,
                request_id=cleaned.request_id,
                experiment_id=exp_id,
                bucket_id=primary_bucket,
                decision=recovery_decision.reason_codes[0] if recovery_decision.reason_codes else "RECOVERY_BASELINE_HOLD",
                config_hash=active.config_hash,
                payload={
                    "recovery_decision": recovery_decision.to_dict(),
                    "primary_rule_id": primary.rule_id if primary else None,
                    "arbitration_strategy": arbitration.effective_strategy,
                    "override_strategy": "baseline_safe_fallback",
                },
            )
            return {
                "request_id": cleaned.request_id,
                "version_id": active.version_id,
                "config_hash": active.config_hash,
                "cleaned_request": cleaned.to_dict(),
                "guard_eval": guard_result.to_dict(),
                "isolated_to_baseline": True,
                "isolation_reason": "recovery_gate",
                "recovery_gated_to_baseline": True,
                "recovery_decision": recovery_decision.to_dict(),
                "effective_strategy": "baseline_safe_fallback",
                "arbitration": arbitration.to_dict(),
                "allocations": {k: v.to_dict() for k, v in allocations.items()},
                "ledger_entry": gate_entry.to_dict(),
            }

        # A breaker rollback publishes an EMERGENCY_FREEZE rule that force-binds
        # the tripped experiment to baseline. Once the recovery decision admits
        # probe/full traffic, the decision (not the stale freeze layer) controls
        # the split: re-arbitrate without that experiment's freeze rule so probe
        # requests actually reach the recovering recommendation strategy.
        recovery_bypass_freeze = False
        if (
            primary is not None
            and primary.tier == PriorityTier.EMERGENCY_FREEZE
            and recovery_decision.mode in (RecoveryMode.HALF_OPEN_PROBE, RecoveryMode.FULL_EXPERIMENT)
        ):
            filtered_rules = [
                rule
                for rule in rules
                if not (rule.tier == PriorityTier.EMERGENCY_FREEZE and rule.experiment_id == exp_id)
            ]
            if len(filtered_rules) != len(rules):
                arbitration = self.matrix.arbitrate(
                    rules=filtered_rules,
                    buckets_by_layer=buckets_by_layer,
                    query_time_utc=eff_time,
                    config_hash=active.config_hash,
                    use_cache=False,
                )
                primary = arbitration.primary_rule
                exp_id = primary.experiment_id if primary else exp_id
                primary_bucket = buckets_by_layer.get(primary.layer_id, primary_bucket) if primary else primary_bucket
                recovery_bypass_freeze = True

        ledger_entry = self._append_and_persist_ledger(
            event_kind=LedgerEventKind.ROUTE_ASSIGNMENT,
            request_id=cleaned.request_id,
            experiment_id=exp_id,
            bucket_id=primary_bucket,
            decision=arbitration.effective_strategy,
            config_hash=active.config_hash,
            payload={
                "primary_rule_id": primary.rule_id if primary else None,
                "orthogonal_rule_ids": [r.rule_id for r in arbitration.active_orthogonal_rules],
                "suppressed_rule_ids": [r.rule_id for r in arbitration.suppressed_rules],
                "diagnostics": list(arbitration.diagnostic_codes),
                "recovery_mode": recovery_decision.mode.value,
                "recovery_reason_codes": list(recovery_decision.reason_codes),
                "recovery_bypass_freeze": recovery_bypass_freeze,
                "probe_quota": recovery_decision.probe_quota,
                "remaining_probe_quota": recovery_decision.remaining_quota,
            },
        )
        return {
            "request_id": cleaned.request_id,
            "version_id": active.version_id,
            "config_hash": active.config_hash,
            "cleaned_request": cleaned.to_dict(),
            "guard_eval": guard_result.to_dict(),
            "isolated_to_baseline": False,
            "recovery_gated_to_baseline": False,
            "recovery_bypass_freeze": recovery_bypass_freeze,
            "recovery_decision": recovery_decision.to_dict(),
            "effective_strategy": arbitration.effective_strategy,
            "arbitration": arbitration.to_dict(),
            "allocations": {k: v.to_dict() for k, v in allocations.items()},
            "ledger_entry": ledger_entry.to_dict(),
        }

    def evaluate_guardrails_and_uplift(
        self,
        telemetry_payload: dict[str, Any],
        target_rollback_version: int = 1,
        now_epoch: float | None = None,
    ) -> dict[str, Any]:
        active = self._active_revision_or_raise()
        exp_id = str(telemetry_payload["experiment_id"])
        layer_id = str(telemetry_payload.get("layer_id", "layer_room_rank"))

        arms = [ArmTrafficSample.from_dict(a) for a in telemetry_payload.get("arms", [])]
        srm_result = self.srm_probe.check_srm(experiment_id=exp_id, arms=arms)

        ctrl_noshow = [float(v) for v in telemetry_payload.get("control_noshow_series", [])]
        trt_noshow = [float(v) for v in telemetry_payload.get("treatment_noshow_series", [])]
        welford_noshow = self.srm_probe.compare_rates_welford(ctrl_noshow, trt_noshow, metric_name="noshow_rate")

        cohort_raw = telemetry_payload.get("cohort")
        uplift_result = None
        if cohort_raw:
            uplift_result = self.uplift.evaluate_cohort(CohortConversionInput.from_dict(cohort_raw))

        trt_rate = welford_noshow.treatment_stats.mean if welford_noshow.treatment_stats.sample_count > 0 else float(
            telemetry_payload.get("treatment_noshow_rate", 0.0)
        )
        ctrl_rate = welford_noshow.control_stats.mean if welford_noshow.control_stats.sample_count > 0 else float(
            telemetry_payload.get("control_noshow_rate", 0.0)
        )
        sample_count = int(
            telemetry_payload.get("sample_count")
            or (srm_result.total_observed if srm_result.total_observed > 0 else welford_noshow.treatment_stats.sample_count)
        )
        signal = GuardrailSignal(
            experiment_id=exp_id,
            layer_id=layer_id,
            sample_count=sample_count,
            treatment_noshow_rate=trt_rate,
            control_noshow_rate=ctrl_rate,
            cancel_rate=float(telemetry_payload.get("cancel_rate", 0.0)),
            overtime_occupancy_rate=float(telemetry_payload.get("overtime_occupancy_rate", 0.0)),
            srm_triggered=srm_result.srm_detected,
            z_score=welford_noshow.z_score,
        )

        verdict = self.breaker.evaluate(signal, config_hash=active.config_hash)

        # Recovery adjudication on top of the existing guardrail check interface:
        # phase-scoped consecutive healthy probe batches, stale-sample exclusion
        # and system ramp state. The outcome is authoritative for traffic split.
        probe_batch = ProbeBatch.from_telemetry(telemetry_payload, sample_count=sample_count)
        recovery_outcome = self.recovery.adjudicate(
            exp_id,
            verdict=verdict,
            batch=probe_batch,
            now=now_epoch,
            layer_id=layer_id,
        )

        authoritative_state = recovery_outcome.authoritative_breaker_state
        if authoritative_state is not None and authoritative_state != verdict.next_state.value:
            self.breaker.force_state(
                exp_id,
                BreakerState(authoritative_state),
                active.config_hash,
                reason=",".join(recovery_outcome.reason_codes) or "RECOVERY_RAMP_RECONCILE",
            )
        final_breaker_state = authoritative_state or verdict.next_state.value

        self.vault.save_breaker_state(
            experiment_id=exp_id,
            layer_id=layer_id,
            state=final_breaker_state,
            trip_reason=",".join(verdict.reason_codes),
            noshow_rate=trt_rate,
            overtime_rate=signal.overtime_occupancy_rate,
            config_hash=active.config_hash,
        )
        self.persist_recovery_state(exp_id)

        recovery_audit_codes = set(recovery_outcome.reason_codes)
        recovery_transitioned = recovery_outcome.mode_before != recovery_outcome.mode_after
        recovery_notable = recovery_outcome.counted or recovery_transitioned or any(
            code in recovery_audit_codes
            for code in (
                "RECOVERY_STALE_PHASE_BATCH_IGNORED",
                "RECOVERY_LATE_OLD_SAMPLE_IGNORED",
                "RECOVERY_DUPLICATE_BATCH_IGNORED",
                "RECOVERY_INSUFFICIENT_PROBE_BATCH_SAMPLES",
                "RECOVERY_UNHEALTHY_PROBE_BATCH_RESET",
                "RECOVERY_CONSECUTIVE_HEALTHY_BATCHES_FULL",
            )
        )
        recovery_voucher = None
        if recovery_notable:
            recovery_voucher = self._append_and_persist_ledger(
                event_kind=LedgerEventKind.RECOVERY_BATCH_CHECK,
                request_id=f"recovery-batch-{exp_id}-{recovery_outcome.batch_sequence}",
                experiment_id=exp_id,
                bucket_id=0,
                decision=recovery_outcome.reason_codes[-1] if recovery_outcome.reason_codes else "RECOVERY_BATCH_CHECK",
                config_hash=active.config_hash,
                payload={
                    "recovery_adjudication": recovery_outcome.to_dict(),
                    "breaker_verdict_state": verdict.next_state.value,
                    "breaker_verdict_action": verdict.action.value,
                },
            )

        rollback_revision = None
        invalidation_broadcast = None
        rollback_voucher = None
        if verdict.should_rollback:
            safe_target = min(target_rollback_version, active.version_id)
            rollback_revision, invalidation_broadcast = self.registry.rollback_to_version(
                expected_version=active.version_id,
                target_version=safe_target,
                actor="noshow_breaker_gate",
                reason=",".join(verdict.reason_codes),
                freeze_experiment_id=exp_id,
            )
            rollback_voucher = self._append_and_persist_ledger(
                event_kind=LedgerEventKind.BREAKER_ROLLBACK,
                request_id=f"breaker-{exp_id}-v{rollback_revision.version_id}",
                experiment_id=exp_id,
                bucket_id=0,
                decision=f"ROLLBACK_TO_V{safe_target}",
                config_hash=rollback_revision.config_hash,
                payload={
                    "reason_codes": list(verdict.reason_codes),
                    "previous_version": active.version_id,
                    "new_version": rollback_revision.version_id,
                    "invalidated_subsystems": list(invalidation_broadcast.invalidated_subsystems),
                },
            )

        return {
            "experiment_id": exp_id,
            "srm_check": srm_result.to_dict(),
            "welford_noshow": welford_noshow.to_dict(),
            "uplift_eval": uplift_result.to_dict() if uplift_result else None,
            "breaker_verdict": verdict.to_dict(),
            "recovery_adjudication": recovery_outcome.to_dict(),
            "recovery_decision": recovery_outcome.to_dict(),
            "recovery_voucher": recovery_voucher.to_dict() if recovery_voucher else None,
            "rollback_revision": rollback_revision.to_dict() if rollback_revision else None,
            "invalidation_broadcast": invalidation_broadcast.to_dict() if invalidation_broadcast else None,
            "rollback_voucher": rollback_voucher.to_dict() if rollback_voucher else None,
        }

    def publish_policy(
        self,
        expected_version: int,
        policy: dict[str, Any],
        layers: list[dict[str, Any]],
        actor: str = "admin_scheduler",
        reason: str = "policy_update",
    ) -> dict[str, Any]:
        revision, broadcast = self.registry.publish_revision(
            RevisionPublishRequest(
                expected_version=expected_version,
                policy=policy,
                layers=layers,
                actor=actor,
                reason=reason,
                status="ACTIVE",
            )
        )
        self._sync_policy_settings(revision.policy)
        entry = self._append_and_persist_ledger(
            event_kind=LedgerEventKind.POLICY_PUBLISH,
            request_id=f"publish-v{revision.version_id}",
            experiment_id="registry",
            bucket_id=0,
            decision=f"PUBLISHED_V{revision.version_id}",
            config_hash=revision.config_hash,
            payload={
                "actor": actor,
                "reason": reason,
                "invalidated_subsystems": list(broadcast.invalidated_subsystems),
            },
        )
        return {
            "revision": revision.to_dict(),
            "invalidation_broadcast": broadcast.to_dict(),
            "ledger_entry": entry.to_dict(),
        }

    def export_ledger_snapshot(self, target_path: str | Path) -> dict[str, Any]:
        active = self.registry.get_active_revision()
        cfg_hash = active.config_hash if active else self.ledger.active_config_hash
        receipt = self.ledger.export_snapshot_atomic(target_path, config_hash=cfg_hash)
        return receipt.to_dict()

    def run_sample_batch(self, sample_dir: str | Path) -> dict[str, Any]:
        base = Path(sample_dir)
        req_doc = json.loads((base / "meeting_requests_mixed.json").read_text(encoding="utf-8"))
        srm_doc = json.loads((base / "srm_noshow_dirty.json").read_text(encoding="utf-8"))
        uplift_doc = json.loads((base / "uplift_overlap_dirty.json").read_text(encoding="utf-8"))

        routed = [self.route_meeting_request(item) for item in req_doc.get("requests", [])]
        guardrail_reports = [self.evaluate_guardrails_and_uplift(item) for item in srm_doc.get("telemetry_batches", [])]
        uplift_reports = [
            self.uplift.evaluate_cohort(CohortConversionInput.from_dict(item)).to_dict()
            for item in uplift_doc.get("cohorts", [])
        ]
        overlap_rules = [ExperimentLayerRule.from_dict(r) for r in uplift_doc.get("candidate_layers", [])]
        overlap_issues = [issue.to_dict() for issue in self.matrix.detect_window_overlaps(overlap_rules)]
        chain_verify = self.ledger.verify_chain().to_dict()

        return {
            "active_revision": self._active_revision_or_raise().to_dict(),
            "routed_count": len(routed),
            "isolated_count": sum(1 for r in routed if r["isolated_to_baseline"]),
            "routed_requests": routed,
            "guardrail_reports": guardrail_reports,
            "uplift_reports": uplift_reports,
            "overlap_issues": overlap_issues,
            "ledger_verification": chain_verify,
            "cache_epochs": self.vault.list_cache_epochs(),
        }
