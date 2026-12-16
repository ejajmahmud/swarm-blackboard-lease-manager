"""Unit tests for swarm_blackboard_lease_manager."""
import io
import json
import unittest
from contextlib import redirect_stdout

from swarm_blackboard_lease_manager import (
    BlackboardError,
    BlackboardLeaseManager,
    StaleFencingTokenError,
    TaskStatus,
)
from swarm_blackboard_lease_manager.cli import main as cli_main


class TestSwarmBlackboardLeaseManager(unittest.TestCase):
    def test_dag_dependency_ordering_and_completion(self) -> None:
        now = [100.0]
        mgr = BlackboardLeaseManager(default_ttl_sec=15.0, clock=lambda: now[0])
        mgr.add_task("step_a")
        mgr.add_task("step_b", depends_on=["step_a"])

        lease_a = mgr.claim_next("agent-1")
        self.assertIsNotNone(lease_a)
        assert lease_a is not None
        self.assertEqual(lease_a.task_id, "step_a")
        # step_b cannot be claimed while step_a is still LEASED
        self.assertIsNone(mgr.claim_next("agent-2"))

        mgr.complete_task("step_a", "agent-1", lease_a.fencing_token, result="done")
        lease_b = mgr.claim_next("agent-2")
        self.assertIsNotNone(lease_b)
        assert lease_b is not None
        self.assertEqual(lease_b.task_id, "step_b")
        self.assertGreater(lease_b.fencing_token, lease_a.fencing_token)

    def test_ttl_expiration_and_stale_fencing_rejection(self) -> None:
        now = [0.0]
        mgr = BlackboardLeaseManager(default_ttl_sec=5.0, clock=lambda: now[0])
        mgr.add_task("job", max_attempts=2)

        g1 = mgr.claim_next("slow-worker")
        assert g1 is not None
        now[0] = 3.0
        mgr.renew_lease("job", "slow-worker", g1.fencing_token, ttl_sec=5.0)
        # Still alive at t=7.0, expired at t=8.5
        now[0] = 8.5
        g2 = mgr.claim_next("fast-worker")
        assert g2 is not None
        self.assertEqual(g2.fencing_token, 2)

        with self.assertRaises(StaleFencingTokenError):
            mgr.complete_task("job", "slow-worker", g1.fencing_token, result="stale")

        mgr.complete_task("job", "fast-worker", g2.fencing_token, result="fresh")
        self.assertEqual(mgr.snapshot()["tasks"]["job"]["status"], TaskStatus.COMPLETED)

    def test_cycle_detection_and_cas_conflicts(self) -> None:
        mgr = BlackboardLeaseManager()
        mgr.add_task("t1")
        with self.assertRaises(BlackboardError):
            mgr.add_task("t1")
        with self.assertRaises(BlackboardError):
            mgr.add_task("t2", depends_on=["t2"])
        entry = mgr.cas_put("shared/k", {"v": 1}, agent_id="a1", expected_version=0)
        self.assertEqual(entry.version, 1)
        with self.assertRaises(BlackboardError):
            mgr.cas_put("shared/k", {"v": 2}, agent_id="a2", expected_version=0)

    def test_cli_demo_returns_zero(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = cli_main(["--demo", "--ttl", "5"])
        self.assertEqual(code, 0)
        data = json.loads(buf.getvalue())
        self.assertTrue(data["stale_fencing_rejected"])
        self.assertEqual(data["counts"]["COMPLETED"], 2)
