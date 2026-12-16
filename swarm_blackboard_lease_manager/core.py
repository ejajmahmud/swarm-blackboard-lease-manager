"""Core thread-safe swarm blackboard with fencing tokens, TTL leases, and DAG dependency locks."""
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Sequence, Set, Tuple


class BlackboardError(ValueError):
    """Raised on invalid DAG topology, unknown tasks, or CAS mismatches."""


class StaleFencingTokenError(BlackboardError):
    """Raised when a worker attempts to renew or commit with an expired or superseded token."""


class TaskStatus:
    """Lifecycle states for blackboard tasks."""

    PENDING = "PENDING"
    LEASED = "LEASED"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"


@dataclass
class TaskRecord:
    """Task metadata and active lease tracking state."""

    task_id: str
    payload: Dict[str, Any] = field(default_factory=dict)
    depends_on: Tuple[str, ...] = ()
    priority: int = 0
    max_attempts: int = 3
    attempts: int = 0
    status: str = TaskStatus.PENDING
    owner_agent: Optional[str] = None
    fencing_token: int = 0
    lease_expires_at: float = 0.0
    result: Any = None
    error: Optional[str] = None


@dataclass(frozen=True)
class LeaseGrant:
    """Lease token granted to a worker agent."""

    task_id: str
    agent_id: str
    fencing_token: int
    expires_at: float
    attempt: int
    payload: Dict[str, Any]


@dataclass(frozen=True)
class BlackboardEntry:
    """Versioned shared-memory artifact entry."""

    key: str
    value: Any
    version: int
    updated_by: str
    updated_at: float


class BlackboardLeaseManager:
    """Coordinates concurrent multi-agent swarms with optimistic fencing and TTL leases."""

    def __init__(
        self,
        default_ttl_sec: float = 30.0,
        clock: Optional[Callable[[], float]] = None,
    ) -> None:
        if default_ttl_sec <= 0:
            raise BlackboardError("default_ttl_sec must be > 0")
        self.default_ttl_sec = default_ttl_sec
        self._clock = clock or time.monotonic
        self._lock = threading.RLock()
        self._tasks: Dict[str, TaskRecord] = {}
        self._board: Dict[str, BlackboardEntry] = {}
        self._next_token = 0

    def _detect_cycle(self, new_id: str, deps: Sequence[str]) -> bool:
        visited: Set[str] = set()
        stack = list(deps)
        while stack:
            cur = stack.pop()
            if cur == new_id:
                return True
            if cur in visited or cur not in self._tasks:
                continue
            visited.add(cur)
            stack.extend(self._tasks[cur].depends_on)
        return False

    def add_task(
        self,
        task_id: str,
        payload: Optional[Dict[str, Any]] = None,
        depends_on: Sequence[str] = (),
        priority: int = 0,
        max_attempts: int = 3,
    ) -> TaskRecord:
        """Register a task and validate acyclic dependencies."""
        if not task_id.strip():
            raise BlackboardError("task_id must be non-empty")
        if max_attempts <= 0:
            raise BlackboardError("max_attempts must be > 0")
        with self._lock:
            if task_id in self._tasks:
                raise BlackboardError(f"Duplicate task_id: {task_id}")
            if task_id in depends_on or self._detect_cycle(task_id, depends_on):
                raise BlackboardError(f"Cycle detected involving {task_id}")
            rec = TaskRecord(
                task_id=task_id,
                payload=dict(payload or {}),
                depends_on=tuple(depends_on),
                priority=priority,
                max_attempts=max_attempts,
            )
            self._tasks[task_id] = rec
            return rec

    def reap_expired_leases(self) -> List[str]:
        """Requeue or fail any LEASED tasks whose TTL has elapsed."""
        now = self._clock()
        reaped: List[str] = []
        with self._lock:
            for rec in self._tasks.values():
                if rec.status == TaskStatus.LEASED and now >= rec.lease_expires_at:
                    reaped.append(rec.task_id)
                    rec.owner_agent = None
                    if rec.attempts >= rec.max_attempts:
                        rec.status = TaskStatus.FAILED
                        rec.error = "lease_exhausted"
                    else:
                        rec.status = TaskStatus.PENDING
            return sorted(reaped)

    def _dependencies_met(self, rec: TaskRecord) -> bool:
        for dep_id in rec.depends_on:
            dep = self._tasks.get(dep_id)
            if dep is None or dep.status != TaskStatus.COMPLETED:
                return False
        return True

    def claim_next(self, agent_id: str, ttl_sec: Optional[float] = None) -> Optional[LeaseGrant]:
        """Claim the highest-priority ready task and issue a fresh monotonic fencing token."""
        if not agent_id.strip():
            raise BlackboardError("agent_id must be non-empty")
        lease_ttl = self.default_ttl_sec if ttl_sec is None else ttl_sec
        if lease_ttl <= 0:
            raise BlackboardError("ttl_sec must be > 0")

        with self._lock:
            self.reap_expired_leases()
            ready = [
                rec
                for rec in self._tasks.values()
                if rec.status == TaskStatus.PENDING and self._dependencies_met(rec)
            ]
            if not ready:
                return None
            ready.sort(key=lambda r: (-r.priority, r.task_id))
            chosen = ready[0]
            self._next_token += 1
            now = self._clock()
            chosen.status = TaskStatus.LEASED
            chosen.owner_agent = agent_id
            chosen.fencing_token = self._next_token
            chosen.attempts += 1
            chosen.lease_expires_at = now + lease_ttl
            return LeaseGrant(
                task_id=chosen.task_id,
                agent_id=agent_id,
                fencing_token=chosen.fencing_token,
                expires_at=chosen.lease_expires_at,
                attempt=chosen.attempts,
                payload=dict(chosen.payload),
            )

    def _verify_active_lease(self, task_id: str, agent_id: str, fencing_token: int) -> TaskRecord:
        self.reap_expired_leases()
        rec = self._tasks.get(task_id)
        if rec is None:
            raise BlackboardError(f"Unknown task_id: {task_id}")
        if rec.status != TaskStatus.LEASED:
            raise StaleFencingTokenError(f"Task {task_id} is {rec.status}, not LEASED")
        if rec.owner_agent != agent_id or rec.fencing_token != fencing_token:
            raise StaleFencingTokenError(
                f"Stale lease for {task_id}: expected ({rec.owner_agent}, {rec.fencing_token}), "
                f"got ({agent_id}, {fencing_token})"
            )
        return rec

    def renew_lease(
        self,
        task_id: str,
        agent_id: str,
        fencing_token: int,
        ttl_sec: Optional[float] = None,
    ) -> float:
        """Extend an active lease via heartbeat if fencing token and owner still match."""
        lease_ttl = self.default_ttl_sec if ttl_sec is None else ttl_sec
        if lease_ttl <= 0:
            raise BlackboardError("ttl_sec must be > 0")
        with self._lock:
            rec = self._verify_active_lease(task_id, agent_id, fencing_token)
            rec.lease_expires_at = self._clock() + lease_ttl
            return rec.lease_expires_at

    def complete_task(
        self,
        task_id: str,
        agent_id: str,
        fencing_token: int,
        result: Any = None,
    ) -> TaskRecord:
        """Mark a leased task COMPLETED if fencing token is valid."""
        with self._lock:
            rec = self._verify_active_lease(task_id, agent_id, fencing_token)
            rec.status = TaskStatus.COMPLETED
            rec.result = result
            return rec

    def fail_task(
        self,
        task_id: str,
        agent_id: str,
        fencing_token: int,
        error: str,
        requeue: bool = True,
    ) -> TaskRecord:
        """Record a task failure, optionally returning to PENDING if attempts remain."""
        with self._lock:
            rec = self._verify_active_lease(task_id, agent_id, fencing_token)
            rec.error = error
            rec.owner_agent = None
            if requeue and rec.attempts < rec.max_attempts:
                rec.status = TaskStatus.PENDING
            else:
                rec.status = TaskStatus.FAILED
            return rec

    def cas_put(
        self,
        key: str,
        value: Any,
        agent_id: str,
        expected_version: int = 0,
    ) -> BlackboardEntry:
        """Compare-and-swap write to shared blackboard memory."""
        if not key.strip():
            raise BlackboardError("Blackboard key must be non-empty")
        with self._lock:
            cur = self._board.get(key)
            cur_ver = cur.version if cur else 0
            if cur_ver != expected_version:
                raise BlackboardError(
                    f"CAS conflict on {key!r}: expected version {expected_version}, actual {cur_ver}"
                )
            entry = BlackboardEntry(
                key=key,
                value=value,
                version=cur_ver + 1,
                updated_by=agent_id,
                updated_at=self._clock(),
            )
            self._board[key] = entry
            return entry

    def snapshot(self) -> Dict[str, Any]:
        """Return deterministic status summary of all tasks and blackboard entries."""
        with self._lock:
            self.reap_expired_leases()
            counts = {TaskStatus.PENDING: 0, TaskStatus.LEASED: 0, TaskStatus.COMPLETED: 0, TaskStatus.FAILED: 0}
            for rec in self._tasks.values():
                counts[rec.status] = counts.get(rec.status, 0) + 1
            return {
                "counts": counts,
                "next_fencing_token": self._next_token,
                "tasks": {
                    tid: {
                        "status": r.status,
                        "attempts": r.attempts,
                        "owner": r.owner_agent,
                        "fencing_token": r.fencing_token,
                        "depends_on": list(r.depends_on),
                    }
                    for tid, r in sorted(self._tasks.items())
                },
                "board_keys": sorted(self._board.keys()),
            }
