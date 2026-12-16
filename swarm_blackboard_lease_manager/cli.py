"""CLI entrypoint for Swarm Blackboard Lease Manager."""
import argparse
import json
import sys
from typing import Any, Dict, List, Optional

from .core import BlackboardError, BlackboardLeaseManager, StaleFencingTokenError


def _run_demo(ttl: float) -> Dict[str, Any]:
    now = [0.0]
    mgr = BlackboardLeaseManager(default_ttl_sec=ttl, clock=lambda: now[0])
    mgr.add_task("fetch_logs", priority=10)
    mgr.add_task("root_cause", depends_on=["fetch_logs"], priority=5)

    # Worker 1 claims fetch_logs and hangs past TTL
    g1 = mgr.claim_next("worker-1")
    assert g1 is not None
    now[0] += ttl + 1.0  # lease expires
    g2 = mgr.claim_next("worker-2")
    assert g2 is not None

    stale_rejected = False
    try:
        mgr.complete_task(g1.task_id, "worker-1", g1.fencing_token, result={"stale": True})
    except StaleFencingTokenError:
        stale_rejected = True

    mgr.complete_task(g2.task_id, "worker-2", g2.fencing_token, result={"lines": 420})
    mgr.cas_put("incident/summary", {"status": "parsed"}, agent_id="worker-2", expected_version=0)

    g3 = mgr.claim_next("worker-3")
    assert g3 is not None
    mgr.complete_task(g3.task_id, "worker-3", g3.fencing_token, result={"rca": "timeout"})
    snap = mgr.snapshot()
    snap["stale_fencing_rejected"] = stale_rejected
    return snap


def main(argv: Optional[List[str]] = None) -> int:
    """Run swarm blackboard coordinator demo or inspect task JSON spec."""
    parser = argparse.ArgumentParser(description="Swarm blackboard lease manager with fencing tokens")
    parser.add_argument("--demo", action="store_true", help="Run built-in TTL expiration and fencing demo")
    parser.add_argument("--ttl", type=float, default=10.0, help="Default lease TTL in seconds")
    args = parser.parse_args(argv)

    try:
        if not args.demo:
            parser.error("Provide --demo")
            return 1
        result = _run_demo(args.ttl)
        print(json.dumps(result, indent=2, sort_keys=True))
        return 0
    except BlackboardError as exc:
        print(json.dumps({"error": str(exc)}), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
