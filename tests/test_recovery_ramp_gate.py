from __future__ import annotations

import threading
import unittest

from cowork_meet_ab.noshow_breaker_gate.contracts import (
    BreakerAction,
    BreakerState,
    BreakerVerdict,
)
from cowork_meet_ab.recovery_ramp_gate.contracts import (
    RECOVERY_FULL_RECOVERY,
    RECOVERY_PROBE_ADMITTED,
    RECOVERY_PROBE_QUOTA_EXHAUSTED,
    RECOVERY_STALE_PHASE_BATCH_IGNORED,
    ProbeBatch,
    RecoveryMode,
    RecoveryRampConfig,
    RampStage,
)
from cowork_meet_ab.recovery_ramp_gate.service import RecoveryRampGateService


T0 = 1_800_000_000.0


def make_verdict(
    next_state: BreakerState,
    reason_codes: tuple[str, ...] = ("GUARDRAILS_HEALTHY",),
    action: BreakerAction = BreakerAction.KEEP_RUNNING,
    previous: BreakerState = BreakerState.CLOSED,
    experiment_id: str = "exp_rec",
) -> BreakerVerdict:
    return BreakerVerdict(
        experiment_id=experiment_id,
        layer_id="layer_room_rank",
        previous_state=previous,
        next_state=next_state,
        action=action,
        should_rollback=next_state == BreakerState.OPEN_ROLLED_BACK,
        reason_codes=reason_codes,
        breach_margins={},
        config_hash="cfg-test",
    )


def small_config(**overrides) -> RecoveryRampConfig:
    raw = {
        "required_healthy_batches": 2,
        "window_seconds": 60,
        "min_batch_samples": 80,
        "max_batch_lateness_seconds": 3600,
        "stages": [
            {"stage_index": 0, "probe_quota": 3, "probe_ratio": 0.1, "window_seconds": 60},
            {"stage_index": 1, "probe_quota": 8, "probe_ratio": 0.3, "window_seconds": 60},
        ],
    }
    raw.update(overrides)
    return RecoveryRampConfig.from_dict(raw)


class TestRecoveryRampGateUnit(unittest.TestCase):
    def setUp(self) -> None:
        self.clock_value = T0
        self.service = RecoveryRampGateService(
            config=small_config(),
            clock=lambda: self.clock_value,
        )

    def test_unknown_experiment_defaults_to_full_traffic(self) -> None:
        decision = self.service.decide_request("exp_never_tripped", now=T0)
        self.assertTrue(decision.allowed_to_experiment)
        self.assertEqual(decision.mode, RecoveryMode.FULL_EXPERIMENT)
        self.assertEqual(decision.reason_codes[0], "RECOVERY_FULL_TRAFFIC")
        self.assertEqual(decision.probe_quota, -1)

    def test_open_breaker_holds_all_traffic_on_baseline(self) -> None:
        outcome = self.service.adjudicate(
            "exp_rec",
            verdict=make_verdict(
                BreakerState.OPEN_ROLLED_BACK,
                ("CANCEL_RATE_EXCEEDED",),
                BreakerAction.TRIP_ROLLBACK,
                previous=BreakerState.CLOSED,
            ),
            now=T0,
        )
        self.assertEqual(outcome.mode_after, RecoveryMode.BASELINE_HOLD)
        self.assertFalse(outcome.counted)

        for idx in range(10):
            decision = self.service.decide_request("exp_rec", request_id=f"r{idx}", now=T0 + 1)
            self.assertFalse(decision.allowed_to_experiment)
            self.assertEqual(decision.mode, RecoveryMode.BASELINE_HOLD)
            self.assertIn("RECOVERY_BREAKER_OPEN_HOLD_BASELINE", decision.reason_codes)

        status = self.service.get_runtime("exp_rec")
        self.assertEqual(status["total_hold_baseline"], 10)

    def test_half_open_quota_admits_only_quota_and_overflow_goes_baseline(self) -> None:
        self.service.adjudicate(
            "exp_rec",
            verdict=make_verdict(
                BreakerState.OPEN_ROLLED_BACK,
                ("OVERTIME_OCCUPANCY_EXCEEDED",),
                BreakerAction.TRIP_ROLLBACK,
            ),
            now=T0,
        )
        entry = self.service.adjudicate(
            "exp_rec",
            verdict=make_verdict(
                BreakerState.HALF_OPEN_PROBE,
                ("GUARDRAILS_HEALTHY", "ELIGIBLE_FOR_HALF_OPEN_PROBE"),
                previous=BreakerState.OPEN_ROLLED_BACK,
            ),
            batch=ProbeBatch(batch_id="batch-entry", sequence=1, observed_at_epoch=T0, sample_count=120),
            now=T0,
        )
        self.assertEqual(entry.mode_after, RecoveryMode.HALF_OPEN_PROBE)
        self.assertEqual(entry.phase_epoch, 1)
        self.assertEqual(entry.consecutive_healthy_batches, 1)
        self.assertTrue(entry.counted)

        admitted: list[str] = []
        denied: list[str] = []
        for idx in range(7):
            decision = self.service.decide_request("exp_rec", request_id=f"req-{idx}", now=T0 + 2)
            if decision.allowed_to_experiment:
                admitted.append(decision.reason_codes[0])
            else:
                denied.append(decision.reason_codes[0])

        self.assertEqual(len(admitted), 3)
        self.assertTrue(all(code == RECOVERY_PROBE_ADMITTED for code in admitted))
        self.assertEqual(len(denied), 4)
        self.assertTrue(all(code == RECOVERY_PROBE_QUOTA_EXHAUSTED for code in denied))

        status = self.service.get_runtime("exp_rec")
        self.assertEqual(status["window_admitted"], 3)
        self.assertEqual(status["total_quota_overflow"], 4)
        self.assertEqual(status["remaining_in_window"], 0)

    def test_concurrent_requests_never_exceed_probe_quota(self) -> None:
        service = RecoveryRampGateService(
            config=small_config(stages=[{"stage_index": 0, "probe_quota": 10, "window_seconds": 60}]),
            clock=lambda: T0,
        )
        service.adjudicate(
            "exp_conc",
            verdict=make_verdict(BreakerState.OPEN_ROLLED_BACK, ("CANCEL_RATE_EXCEEDED",)),
            now=T0,
        )
        service.adjudicate(
            "exp_conc",
            verdict=make_verdict(
                BreakerState.HALF_OPEN_PROBE,
                ("GUARDRAILS_HEALTHY", "ELIGIBLE_FOR_HALF_OPEN_PROBE"),
                previous=BreakerState.OPEN_ROLLED_BACK,
            ),
            batch=ProbeBatch(batch_id="b1", sequence=1, sample_count=120),
            now=T0,
        )

        quota = 10
        results: list[bool] = []
        lock = threading.Lock()

        def worker(idx: int) -> None:
            decision = service.decide_request("exp_conc", request_id=f"c-{idx}", now=T0 + 5)
            with lock:
                results.append(decision.allowed_to_experiment)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(64)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        self.assertEqual(sum(results), quota)
        self.assertEqual(len(results) - quota, 54)

    def test_full_recovery_requires_two_consecutive_healthy_batches(self) -> None:
        self.service.adjudicate(
            "exp_seq",
            verdict=make_verdict(BreakerState.OPEN_ROLLED_BACK, ("NOSHOW_RATE_EXCEEDED",)),
            now=T0,
        )
        first = self.service.adjudicate(
            "exp_seq",
            verdict=make_verdict(
                BreakerState.HALF_OPEN_PROBE,
                ("GUARDRAILS_HEALTHY", "ELIGIBLE_FOR_HALF_OPEN_PROBE"),
                previous=BreakerState.OPEN_ROLLED_BACK,
            ),
            batch=ProbeBatch(batch_id="pb-1", sequence=1, observed_at_epoch=T0, sample_count=120),
            now=T0,
        )
        self.assertEqual(first.mode_after, RecoveryMode.HALF_OPEN_PROBE)

        # A healthy CLOSED verdict whose streak is still short stays half-open
        # and asks the orchestrator to reconcile the breaker back to HALF_OPEN.
        second = self.service.adjudicate(
            "exp_seq",
            verdict=make_verdict(BreakerState.CLOSED),
            batch=ProbeBatch(batch_id="pb-2", sequence=2, observed_at_epoch=T0 + 10, sample_count=120),
            now=T0 + 10,
        )
        self.assertEqual(second.mode_after, RecoveryMode.FULL_EXPERIMENT)
        self.assertEqual(second.consecutive_healthy_batches, 2)
        self.assertEqual(second.authoritative_breaker_state, BreakerState.CLOSED.value)
        self.assertIn(RECOVERY_FULL_RECOVERY, second.reason_codes)

        decision = self.service.decide_request("exp_seq", now=T0 + 20)
        self.assertTrue(decision.allowed_to_experiment)
        self.assertEqual(decision.mode, RecoveryMode.FULL_EXPERIMENT)

    def test_three_batch_requirement_holds_half_open_until_streak_complete(self) -> None:
        service = RecoveryRampGateService(config=small_config(required_healthy_batches=3), clock=lambda: T0)
        service.adjudicate("exp3", verdict=make_verdict(BreakerState.OPEN_ROLLED_BACK, ("CANCEL_RATE_EXCEEDED",)), now=T0)
        service.adjudicate(
            "exp3",
            verdict=make_verdict(BreakerState.HALF_OPEN_PROBE, ("GUARDRAILS_HEALTHY",), previous=BreakerState.OPEN_ROLLED_BACK),
            batch=ProbeBatch(batch_id="a", sequence=1, sample_count=120),
            now=T0,
        )
        mid = service.adjudicate(
            "exp3",
            verdict=make_verdict(BreakerState.CLOSED),
            batch=ProbeBatch(batch_id="b", sequence=2, sample_count=120),
            now=T0 + 1,
        )
        self.assertEqual(mid.mode_after, RecoveryMode.HALF_OPEN_PROBE)
        self.assertEqual(mid.authoritative_breaker_state, BreakerState.HALF_OPEN_PROBE.value)
        final = service.adjudicate(
            "exp3",
            verdict=make_verdict(BreakerState.CLOSED),
            batch=ProbeBatch(batch_id="c", sequence=3, sample_count=120),
            now=T0 + 2,
        )
        self.assertEqual(final.mode_after, RecoveryMode.FULL_EXPERIMENT)

    def test_stale_phase_batch_and_late_old_sample_do_not_count(self) -> None:
        self.service.adjudicate(
            "exp_stale",
            verdict=make_verdict(BreakerState.OPEN_ROLLED_BACK, ("CANCEL_RATE_EXCEEDED",)),
            now=T0,
        )
        entry = self.service.adjudicate(
            "exp_stale",
            verdict=make_verdict(BreakerState.HALF_OPEN_PROBE, ("GUARDRAILS_HEALTHY",), previous=BreakerState.OPEN_ROLLED_BACK),
            batch=ProbeBatch(batch_id="phase1", sequence=1, phase_epoch=1, observed_at_epoch=T0, sample_count=120),
            now=T0,
        )
        self.assertEqual(entry.phase_epoch, 1)

        # Late batch carrying the previous (pre-restart / pre-retrip) phase epoch.
        old_phase = self.service.adjudicate(
            "exp_stale",
            verdict=make_verdict(BreakerState.CLOSED),
            batch=ProbeBatch(batch_id="late-phase", sequence=99, phase_epoch=0, observed_at_epoch=T0 - 7200, sample_count=120),
            now=T0 + 100,
        )
        self.assertFalse(old_phase.counted)
        self.assertIn(RECOVERY_STALE_PHASE_BATCH_IGNORED, old_phase.reason_codes)
        self.assertEqual(old_phase.consecutive_healthy_batches, 1)
        self.assertEqual(old_phase.mode_after, RecoveryMode.HALF_OPEN_PROBE)

        # Old sample timestamp predating the current phase start.
        old_time = self.service.adjudicate(
            "exp_stale",
            verdict=make_verdict(BreakerState.CLOSED),
            batch=ProbeBatch(batch_id="late-time", sequence=2, phase_epoch=1, observed_at_epoch=T0 - 3600, sample_count=120),
            now=T0 + 100,
        )
        self.assertFalse(old_time.counted)
        self.assertIn("RECOVERY_LATE_OLD_SAMPLE_IGNORED", old_time.reason_codes)
        self.assertEqual(old_time.consecutive_healthy_batches, 1)

        # A re-trip aborts the phase; the next entry gets epoch 2 and an
        # old-epoch batch arriving afterwards is rejected.
        retrip = self.service.adjudicate(
            "exp_stale",
            verdict=make_verdict(BreakerState.OPEN_ROLLED_BACK, ("CANCEL_RATE_EXCEEDED",), BreakerAction.TRIP_ROLLBACK),
            batch=ProbeBatch(batch_id="bad-probe", sequence=2, sample_count=120, healthy_override=False),
            now=T0 + 200,
        )
        self.assertEqual(retrip.mode_after, RecoveryMode.BASELINE_HOLD)
        reentry = self.service.adjudicate(
            "exp_stale",
            verdict=make_verdict(BreakerState.HALF_OPEN_PROBE, ("GUARDRAILS_HEALTHY",), previous=BreakerState.OPEN_ROLLED_BACK),
            batch=ProbeBatch(batch_id="phase2-entry", sequence=1, phase_epoch=2, observed_at_epoch=T0 + 300, sample_count=120),
            now=T0 + 300,
        )
        self.assertEqual(reentry.phase_epoch, 2)
        ghost = self.service.adjudicate(
            "exp_stale",
            verdict=make_verdict(BreakerState.CLOSED),
            batch=ProbeBatch(batch_id="ghost", sequence=5, phase_epoch=1, observed_at_epoch=T0 + 10, sample_count=120),
            now=T0 + 400,
        )
        self.assertFalse(ghost.counted)
        self.assertIn(RECOVERY_STALE_PHASE_BATCH_IGNORED, ghost.reason_codes)
        self.assertEqual(ghost.consecutive_healthy_batches, 1)

    def test_unhealthy_probe_batch_resets_streak_and_reopens(self) -> None:
        self.service.adjudicate(
            "exp_bad",
            verdict=make_verdict(BreakerState.OPEN_ROLLED_BACK, ("CANCEL_RATE_EXCEEDED",)),
            now=T0,
        )
        self.service.adjudicate(
            "exp_bad",
            verdict=make_verdict(BreakerState.HALF_OPEN_PROBE, ("GUARDRAILS_HEALTHY",), previous=BreakerState.OPEN_ROLLED_BACK),
            batch=ProbeBatch(batch_id="b1", sequence=1, sample_count=120),
            now=T0,
        )
        bad = self.service.adjudicate(
            "exp_bad",
            verdict=make_verdict(
                BreakerState.OPEN_ROLLED_BACK,
                ("CANCEL_RATE_EXCEEDED", "OVERTIME_OCCUPANCY_EXCEEDED"),
                BreakerAction.TRIP_ROLLBACK,
                previous=BreakerState.HALF_OPEN_PROBE,
            ),
            batch=ProbeBatch(batch_id="b2", sequence=2, sample_count=120),
            now=T0 + 50,
        )
        self.assertEqual(bad.mode_after, RecoveryMode.BASELINE_HOLD)
        self.assertEqual(bad.consecutive_healthy_batches, 0)
        self.assertFalse(bad.counted)
        decision = self.service.decide_request("exp_bad", now=T0 + 60)
        self.assertFalse(decision.allowed_to_experiment)

    def test_batch_idempotent_replay_does_not_double_count(self) -> None:
        self.service.adjudicate(
            "exp_idem",
            verdict=make_verdict(BreakerState.OPEN_ROLLED_BACK, ("CANCEL_RATE_EXCEEDED",)),
            now=T0,
        )
        payload = dict(
            verdict=make_verdict(BreakerState.HALF_OPEN_PROBE, ("GUARDRAILS_HEALTHY",), previous=BreakerState.OPEN_ROLLED_BACK),
            batch=ProbeBatch(batch_id="same-batch", sequence=1, sample_count=120),
            now=T0,
        )
        first = self.service.adjudicate("exp_idem", **payload)
        second = self.service.adjudicate("exp_idem", **payload)
        self.assertEqual(first.consecutive_healthy_batches, 1)
        self.assertEqual(second.consecutive_healthy_batches, 1)
        self.assertIn("RECOVERY_BATCH_IDEMPOTENT_REPLAY", second.reason_codes)

    def test_window_roll_resets_quota(self) -> None:
        service = RecoveryRampGateService(config=small_config(window_seconds=60), clock=lambda: T0)
        service.adjudicate(
            "exp_win",
            verdict=make_verdict(BreakerState.OPEN_ROLLED_BACK, ("CANCEL_RATE_EXCEEDED",)),
            now=T0,
        )
        service.adjudicate(
            "exp_win",
            verdict=make_verdict(BreakerState.HALF_OPEN_PROBE, ("GUARDRAILS_HEALTHY",), previous=BreakerState.OPEN_ROLLED_BACK),
            batch=ProbeBatch(batch_id="b1", sequence=1, sample_count=120),
            now=T0,
        )
        for _ in range(3):
            self.assertTrue(service.decide_request("exp_win", now=T0 + 10).allowed_to_experiment)
        overflow = service.decide_request("exp_win", now=T0 + 10)
        self.assertFalse(overflow.allowed_to_experiment)
        # Next tumbling window restores the quota.
        fresh = service.decide_request("exp_win", now=T0 + 61)
        self.assertTrue(fresh.allowed_to_experiment)
        self.assertEqual(fresh.remaining_quota, 2)

    def test_stage_ladder_advances_with_healthy_batches(self) -> None:
        config = RecoveryRampConfig.from_dict(
            {
                "required_healthy_batches": 4,
                "window_seconds": 60,
                "stages": [
                    {"probe_quota": 10},
                    {"probe_quota": 20},
                    {"probe_quota": 40},
                    {"probe_quota": 80},
                ],
            }
        )
        service = RecoveryRampGateService(config=config, clock=lambda: T0)
        service.adjudicate("exp_ladder", verdict=make_verdict(BreakerState.OPEN_ROLLED_BACK, ("X",)), now=T0)
        service.adjudicate(
            "exp_ladder",
            verdict=make_verdict(BreakerState.HALF_OPEN_PROBE, ("GUARDRAILS_HEALTHY",), previous=BreakerState.OPEN_ROLLED_BACK),
            batch=ProbeBatch(batch_id="1", sequence=1, sample_count=120),
            now=T0,
        )
        d0 = service.decide_request("exp_ladder", now=T0 + 1)
        self.assertEqual(d0.probe_quota, 10)
        service.adjudicate(
            "exp_ladder",
            verdict=make_verdict(BreakerState.CLOSED),
            batch=ProbeBatch(batch_id="2", sequence=2, sample_count=120),
            now=T0 + 2,
        )
        d1 = service.decide_request("exp_ladder", now=T0 + 3)
        self.assertEqual(d1.probe_quota, 20)

    def test_runtime_row_round_trip_preserves_phase_progress(self) -> None:
        self.service.adjudicate(
            "exp_persist",
            verdict=make_verdict(BreakerState.OPEN_ROLLED_BACK, ("CANCEL_RATE_EXCEEDED",)),
            now=T0,
        )
        self.service.adjudicate(
            "exp_persist",
            verdict=make_verdict(BreakerState.HALF_OPEN_PROBE, ("GUARDRAILS_HEALTHY",), previous=BreakerState.OPEN_ROLLED_BACK),
            batch=ProbeBatch(batch_id="pb", sequence=1, phase_epoch=1, observed_at_epoch=T0, sample_count=120),
            now=T0,
        )
        self.service.decide_request("exp_persist", now=T0 + 1)
        row = self.service.snapshot_row("exp_persist")
        self.assertIsNotNone(row)

        restored = RecoveryRampGateService(config=small_config(), clock=lambda: T0 + 999)
        restored.load_row(row)
        status = restored.get_runtime("exp_persist")
        self.assertEqual(status["mode"], RecoveryMode.HALF_OPEN_PROBE.value)
        self.assertEqual(status["phase_epoch"], 1)
        self.assertEqual(status["healthy_batches"], 1)
        self.assertEqual(status["window_admitted"], 1)
        decision = restored.decide_request("exp_persist", now=T0 + 2)
        self.assertTrue(decision.allowed_to_experiment)
        self.assertEqual(decision.remaining_quota, 1)


class TestRecoveryRampConfig(unittest.TestCase):
    def test_default_ladder_is_conservative_and_complete(self) -> None:
        config = RecoveryRampConfig()
        self.assertEqual(config.required_healthy_batches, 2)
        self.assertGreaterEqual(len(config.stages), 2)
        quotas = [stage.probe_quota for stage in config.stages]
        self.assertEqual(quotas, sorted(quotas))
        self.assertTrue(all(q > 0 for q in quotas))

    def test_from_dict_ignores_empty_stages_and_clamps_required(self) -> None:
        config = RecoveryRampConfig.from_dict({"required_healthy_batches": 0, "stages": []})
        self.assertEqual(config.required_healthy_batches, 1)
        self.assertEqual(len(config.stages), 4)

    def test_ramp_stage_to_dict(self) -> None:
        stage = RampStage(stage_index=0, probe_quota=5, probe_ratio=0.1)
        self.assertEqual(stage.to_dict()["probe_quota"], 5)


if __name__ == "__main__":
    unittest.main()
