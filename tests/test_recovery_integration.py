from __future__ import annotations

import json
import tempfile
import threading
import unittest
import urllib.request
from pathlib import Path

from cowork_meet_ab.http_server import create_server
from cowork_meet_ab.noshow_breaker_gate.contracts import BreakerState
from cowork_meet_ab.recovery_ramp_gate.contracts import RecoveryRampConfig
from cowork_meet_ab.router_app import RoomRoutingOrchestrator

PROJECT_ROOT = Path(__file__).resolve().parent.parent
POLICY_PATH = PROJECT_ROOT / "configs" / "cowork_ab_policy.json"
LAYERS_PATH = PROJECT_ROOT / "configs" / "meeting_layers.json"
SAMPLE_DIR = PROJECT_ROOT / "sample_data"

EXP = "exp_neural_proximity_v2"
LAYER = "layer_room_rank"
T0 = 1_800_000_000.0  # aligned to a 60s tumbling window


def ramp_config(quota: int = 3, required: int = 2, window: int = 60) -> RecoveryRampConfig:
    return RecoveryRampConfig.from_dict(
        {
            "required_healthy_batches": required,
            "window_seconds": window,
            "min_batch_samples": 80,
            "max_batch_lateness_seconds": 10_000_000,
            "stages": [
                {"stage_index": 0, "probe_quota": quota, "probe_ratio": 0.1, "window_seconds": window},
                {"stage_index": 1, "probe_quota": quota * 3, "probe_ratio": 0.3, "window_seconds": window},
            ],
        }
    )


def room_request(requester_id: str = "emp_2", request_id: str = "req-rec", slot: str = "2026-12-06T03:00:00Z") -> dict:
    return {
        "request_id": request_id,
        "requester_id": requester_id,
        "campus_id": "BJ-HQ",
        "attendee_count": 6,
        "duration_minutes": 30,
        "projection_mode": "wireless_cast",
        "slot_start_utc": slot,
    }


def healthy_telemetry(batch_id: str, seq: int, *, observed_epoch: float | None = None) -> dict:
    batch = {
        "experiment_id": EXP,
        "layer_id": LAYER,
        "sample_count": 120,
        "treatment_noshow_rate": 0.06,
        "control_noshow_rate": 0.06,
        "cancel_rate": 0.10,
        "overtime_occupancy_rate": 0.05,
        "batch_id": batch_id,
        "batch_seq": seq,
        "arms": [
            {"arm_id": "control", "observed_count": 60, "expected_ratio": 0.5},
            {"arm_id": "treatment", "observed_count": 60, "expected_ratio": 0.5},
        ],
    }
    if observed_epoch is not None:
        batch["observed_at_epoch"] = observed_epoch
    return batch


def degraded_telemetry() -> dict:
    doc = json.loads((SAMPLE_DIR / "srm_noshow_dirty.json").read_text(encoding="utf-8"))
    return doc["telemetry_batches"][1]


class TestRecoveryIntegration(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "recovery.sqlite3"
        self.orch = RoomRoutingOrchestrator.from_config_files(self.db_path, POLICY_PATH, LAYERS_PATH)
        self.orch.recovery.update_config(ramp_config())

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _trip_experiment(self) -> dict:
        report = self.orch.evaluate_guardrails_and_uplift(degraded_telemetry(), now_epoch=T0)
        self.assertTrue(report["breaker_verdict"]["should_rollback"])
        self.assertEqual(
            report["recovery_adjudication"]["mode_after"],
            "BASELINE_HOLD",
        )
        return report

    def test_trip_makes_routing_follow_recovery_decision_to_baseline(self) -> None:
        self._trip_experiment()

        result = self.orch.route_meeting_request(room_request(request_id="req-after-trip"), now_epoch=T0 + 1)
        self.assertTrue(result["recovery_gated_to_baseline"])
        self.assertTrue(result["isolated_to_baseline"])
        self.assertEqual(result["effective_strategy"], "baseline_safe_fallback")
        decision = result["recovery_decision"]
        self.assertEqual(decision["mode"], "BASELINE_HOLD")
        self.assertFalse(decision["allowed_to_experiment"])
        self.assertIn("RECOVERY_BREAKER_OPEN_HOLD_BASELINE", decision["reason_codes"])

        # The tripped state was persisted for restart recovery.
        rows = self.orch.vault.list_recovery_runtime_rows()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["phase"], "BASELINE_HOLD")
        breaker_rows = {r["experiment_id"]: r for r in self.orch.vault.list_breaker_states()}
        self.assertEqual(breaker_rows[EXP]["state"], "OPEN_ROLLED_BACK")

    def test_direct_breaker_open_state_also_forces_baseline_routing(self) -> None:
        # Even when the existing breaker gate is driven directly (without the
        # orchestrator guard pipeline), the data plane must follow the OPEN state.
        self.orch.breaker.force_state(EXP, BreakerState.OPEN_ROLLED_BACK, "h-direct", reason="manual_trip")
        result = self.orch.route_meeting_request(room_request(request_id="req-direct-open"), now_epoch=T0)
        self.assertTrue(result["recovery_gated_to_baseline"])
        self.assertEqual(result["recovery_decision"]["mode"], "BASELINE_HOLD")
        self.assertFalse(result["recovery_decision"]["allowed_to_experiment"])
        self.assertEqual(result["effective_strategy"], "baseline_safe_fallback")

    def test_restart_keeps_breaker_open_and_traffic_on_baseline(self) -> None:
        self._trip_experiment()
        self.orch.route_meeting_request(room_request(request_id="req-before-restart"), now_epoch=T0)

        # Simulate process restart: fresh orchestrator over the same SQLite vault.
        restarted = RoomRoutingOrchestrator.from_config_files(self.db_path, POLICY_PATH, LAYERS_PATH)

        snapshot = restarted.breaker.get_snapshot(EXP)
        self.assertEqual(snapshot.state, BreakerState.OPEN_ROLLED_BACK)
        self.assertEqual(restarted.recovery.get_runtime(EXP)["mode"], "BASELINE_HOLD")

        result = restarted.route_meeting_request(room_request(request_id="req-after-restart"), now_epoch=T0 + 10)
        self.assertTrue(result["recovery_gated_to_baseline"])
        self.assertEqual(result["effective_strategy"], "baseline_safe_fallback")
        self.assertEqual(result["recovery_decision"]["mode"], "BASELINE_HOLD")

    def test_publishing_unrelated_layer_keeps_breaker_tripped(self) -> None:
        self._trip_experiment()
        restarted = RoomRoutingOrchestrator.from_config_files(self.db_path, POLICY_PATH, LAYERS_PATH)
        active = restarted.registry.get_active_revision()
        assert active is not None
        self.assertEqual(active.version_id, 2)

        # Publish a change to an unrelated orthogonal layer using the pristine
        # layer file (which does not contain the rollback freeze rule).
        policy = json.loads(POLICY_PATH.read_text(encoding="utf-8"))
        layers = json.loads(LAYERS_PATH.read_text(encoding="utf-8"))["layers"]
        for rule in layers:
            if rule["rule_id"] == "rule_checkin_nudge_ortho":
                rule["strategy"] = "im_checkin_release_10min_unrelated_r2"
                rule["priority_weight"] = 51

        publish = restarted.publish_policy(
            expected_version=2,
            policy=policy,
            layers=layers,
            actor="ops_layer_release",
            reason="publish_unrelated_checkin_layer",
        )
        self.assertEqual(publish["revision"]["version_id"], 3)

        # The same breaker/recovery runtime survives the policy sync and hash bump.
        self.assertEqual(restarted.breaker.get_snapshot(EXP).state, BreakerState.OPEN_ROLLED_BACK)
        self.assertEqual(restarted.recovery.get_runtime(EXP)["mode"], "BASELINE_HOLD")
        self.assertNotEqual(restarted.breaker.active_config_hash, active.config_hash)

        result = restarted.route_meeting_request(room_request(request_id="req-after-unrelated-publish"), now_epoch=T0 + 20)
        self.assertTrue(result["recovery_gated_to_baseline"])
        self.assertEqual(result["effective_strategy"], "baseline_safe_fallback")
        self.assertEqual(result["recovery_decision"]["reason_codes"][0], "RECOVERY_BREAKER_OPEN_HOLD_BASELINE")

    def test_half_open_system_ramp_quota_then_consecutive_batches_full_recovery(self) -> None:
        self._trip_experiment()

        # First healthy guard check moves OPEN -> HALF_OPEN and counts batch #1.
        first = self.orch.evaluate_guardrails_and_uplift(
            healthy_telemetry("probe-batch--1", 1, observed_epoch=T0),
            now_epoch=T0,
        )
        adj1 = first["recovery_adjudication"]
        self.assertEqual(adj1["mode_after"], "HALF_OPEN_PROBE")
        self.assertEqual(adj1["phase_epoch"], 1)
        self.assertEqual(adj1["consecutive_healthy_batches"], 1)
        self.assertTrue(adj1["counted"])

        # The system grants a quota of 3 probe admissions per window; the rest
        # of the concurrent-ish burst is routed to baseline.
        outcomes = []
        for idx in range(5):
            res = self.orch.route_meeting_request(
                room_request(requester_id="emp_2", request_id=f"probe-burst-{idx}"),
                now_epoch=T0 + 1,
            )
            outcomes.append(res)

        admitted = [r for r in outcomes if not r["recovery_gated_to_baseline"]]
        denied = [r for r in outcomes if r["recovery_gated_to_baseline"]]
        self.assertEqual(len(admitted), 3)
        self.assertEqual(len(denied), 2)
        self.assertTrue(all(r["recovery_decision"]["mode"] == "HALF_OPEN_PROBE" for r in admitted))
        self.assertTrue(all(r["recovery_bypass_freeze"] for r in admitted))
        # emp_2 hashes to bucket 0 of salt_rank_core_v2 -> the recovering rank experiment.
        self.assertEqual(admitted[0]["arbitration"]["primary_rule"]["strategy"], "walk_distance_av_affinity_v2")
        self.assertTrue(admitted[0]["effective_strategy"].startswith("walk_distance_av_affinity_v2"))
        self.assertEqual(denied[0]["recovery_decision"]["reason_codes"][0], "RECOVERY_PROBE_QUOTA_EXHAUSTED_BASELINE")
        self.assertEqual(denied[0]["effective_strategy"], "baseline_safe_fallback")

        # A late old sample from before the current phase must not increment streak.
        late = self.orch.evaluate_guardrails_and_uplift(
            healthy_telemetry("probe-late-old", 2, observed_epoch=T0 - 3600),
            now_epoch=T0 + 2,
        )
        late_adj = late["recovery_adjudication"]
        self.assertFalse(late_adj["counted"])
        self.assertIn("RECOVERY_LATE_OLD_SAMPLE_IGNORED", late_adj["reason_codes"])
        self.assertEqual(late_adj["consecutive_healthy_batches"], 1)
        # The orchestrator reconciled the gate back to HALF_OPEN for the pending streak.
        self.assertEqual(self.orch.breaker.get_snapshot(EXP).state, BreakerState.HALF_OPEN_PROBE)

        # Second consecutive fresh healthy batch earns full recovery.
        second = self.orch.evaluate_guardrails_and_uplift(
            healthy_telemetry("probe-batch-2", 2, observed_epoch=T0 + 3),
            now_epoch=T0 + 3,
        )
        adj2 = second["recovery_adjudication"]
        self.assertEqual(adj2["mode_after"], "FULL_EXPERIMENT")
        self.assertEqual(adj2["consecutive_healthy_batches"], 2)
        self.assertIn("RECOVERY_CONSECUTIVE_HEALTHY_BATCHES_FULL", adj2["reason_codes"])
        self.assertEqual(self.orch.breaker.get_snapshot(EXP).state, BreakerState.CLOSED)

        recovered = self.orch.route_meeting_request(
            room_request(request_id="req-full-recovered"),
            now_epoch=T0 + 4,
        )
        self.assertFalse(recovered["recovery_gated_to_baseline"])
        self.assertEqual(recovered["recovery_decision"]["mode"], "FULL_EXPERIMENT")
        self.assertTrue(recovered["recovery_bypass_freeze"])
        self.assertEqual(recovered["arbitration"]["primary_rule"]["strategy"], "walk_distance_av_affinity_v2")
        self.assertTrue(recovered["effective_strategy"].startswith("walk_distance_av_affinity_v2"))

        # The hash chain remains intact with recovery vouchers appended.
        self.assertTrue(self.orch.ledger.verify_chain().valid)

        # Restart after full recovery restores the FULL mode.
        restarted = RoomRoutingOrchestrator.from_config_files(self.db_path, POLICY_PATH, LAYERS_PATH)
        self.assertEqual(restarted.recovery.get_runtime(EXP)["mode"], "FULL_EXPERIMENT")
        post_restart = restarted.route_meeting_request(room_request(request_id="req-full-restart"), now_epoch=T0 + 100)
        self.assertFalse(post_restart["recovery_gated_to_baseline"])

    def test_recovery_http_endpoints_expose_status_and_decision(self) -> None:
        self._trip_experiment()
        server = create_server("127.0.0.1", 0, self.orch)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/api/recovery/status", timeout=3) as resp:
                status = json.loads(resp.read().decode("utf-8"))
            self.assertEqual(resp.status, 200)
            self.assertIn("runtimes", status["recovery"])
            self.assertEqual(status["recovery"]["runtimes"][0]["experiment_id"], EXP)
            self.assertEqual(status["recovery"]["runtimes"][0]["mode"], "BASELINE_HOLD")

            decision_body = json.dumps({"experiment_id": EXP, "request_id": "http-dec-1", "now_epoch": T0 + 5}).encode("utf-8")
            req = urllib.request.Request(
                f"http://127.0.0.1:{port}/api/recovery/decision",
                data=decision_body,
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=3) as resp:
                decision = json.loads(resp.read().decode("utf-8"))["decision"]
            self.assertEqual(decision["mode"], "BASELINE_HOLD")
            self.assertFalse(decision["allowed_to_experiment"])

            route_body = json.dumps({"request": room_request(request_id="http-gated-route"), "now_epoch": T0 + 6}).encode("utf-8")
            route_req = urllib.request.Request(
                f"http://127.0.0.1:{port}/api/pipeline/route",
                data=route_body,
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(route_req, timeout=3) as resp:
                routed = json.loads(resp.read().decode("utf-8"))
            self.assertTrue(routed["recovery_gated_to_baseline"])
            self.assertEqual(routed["effective_strategy"], "baseline_safe_fallback")
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)


if __name__ == "__main__":
    unittest.main()
