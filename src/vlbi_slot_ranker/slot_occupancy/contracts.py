"""Data contracts for station-window occupancy, baseline pairing, and withdrawal adjudication.

The occupancy layer is the scheduling-policy seam above ``window_rank``: it turns ranked
candidate demands into a conflict-free issued schedule where every station-window is owned
by at most one proposal and every issued ``(proposal, window)`` group closes a VLBI
baseline with at least ``min_baseline_stations`` distinct stations.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any, Sequence

DEFAULT_MIN_BASELINE_STATIONS = 2
DEFAULT_SCORE_TIE_PRECISION = 12
# Production budget inherited from array_bench StreamingBenchReport (32 MiB tracemalloc cap).
OCCUPANCY_MEMORY_BUDGET_KIB = 32768.0
# Generous wall-clock budget for a 600-slot large-offset replay on the reference host.
OCCUPANCY_ELAPSED_BUDGET_MS = 5000.0

# Stable adjudication reason codes (part of the audit protocol).
REASON_STATION_WINDOW_OCCUPIED = "station_window_occupied"
REASON_BASELINE_INSUFFICIENT = "baseline_stations_insufficient"
REASON_GROUP_CONTESTED = "baseline_group_contested"
REASON_STOWED_OR_INVALID = "stowed_or_invalid_slot"
REASON_RFI_QUARANTINED = "rfi_quarantined"
REASON_WITHDRAWN_STATION = "station_withdrawn"
REASON_ORPHAN_YIELDED = "orphan_baseline_yielded"
REASON_PAIR_CAPABLE_REALLOCATION = "reallocated_to_pair_capable_proposal"
REASON_REPAIRED_BASELINE = "baseline_repaired_with_alternate_station"


class OccupancyConflictError(RuntimeError):
    """Raised when a scheduling operation would double-occupy a station observation window."""

    def __init__(
        self,
        station_code: str,
        window_ts: int,
        *,
        existing_proposal: str | None = None,
        incoming_proposal: str | None = None,
        message: str | None = None,
    ) -> None:
        self.station_code = str(station_code).upper()
        self.window_ts = int(window_ts)
        self.existing_proposal = existing_proposal
        self.incoming_proposal = incoming_proposal
        if message is None:
            message = (
                f"Concurrent occupancy conflict on {self.station_code}@{self.window_ts}: "
                f"already owned by '{existing_proposal}'"
                + (f", incoming proposal '{incoming_proposal}'" if incoming_proposal else "")
                + "."
            )
        super().__init__(message)


# Additional conflict-exception naming aliases.
BookingConflictError = OccupancyConflictError
SlotConflictError = OccupancyConflictError
StationWindowConflictError = OccupancyConflictError
DoubleBookingConflictError = OccupancyConflictError


@dataclass(frozen=True)
class OccupancyPolicy:
    """Policy knobs for deterministic occupancy planning and withdrawal adjudication."""

    min_baseline_stations: int = DEFAULT_MIN_BASELINE_STATIONS
    score_tie_precision: int = DEFAULT_SCORE_TIE_PRECISION
    require_baseline: bool = True
    preserve_existing: bool = True
    # "ranker" reuses the version-pinned shift-invariant ranker score; "merit" uses
    # science_merit_score directly (handy for transparent scenario construction).
    priority_mode: str = "ranker"
    memory_limit_kib: float = OCCUPANCY_MEMORY_BUDGET_KIB
    elapsed_budget_ms: float = OCCUPANCY_ELAPSED_BUDGET_MS

    def __post_init__(self) -> None:
        if self.min_baseline_stations < 1:
            raise ValueError("min_baseline_stations must be at least 1.")
        if self.score_tie_precision < 0:
            raise ValueError("score_tie_precision must be non-negative.")
        if self.priority_mode not in ("ranker", "merit"):
            raise ValueError("priority_mode must be 'ranker' or 'merit'.")

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, payload: dict[str, Any] | None) -> OccupancyPolicy:
        if not payload:
            return cls()
        known = {f for f in cls.__dataclass_fields__}  # type: ignore[attr-defined]
        return cls(**{k: v for k, v in payload.items() if k in known})


@dataclass(frozen=True)
class DemandAtom:
    """One scored station-window demand from a proposal (deduplicated on the occupancy key)."""

    proposal_id: str
    station_code: str
    window_ts: int
    priority_score: float
    science_merit_score: float = 0.0
    incumbent: bool = False
    source: str = "window_submission"

    @property
    def occupancy_key(self) -> tuple[str, int]:
        return (self.station_code.upper(), int(self.window_ts))

    @property
    def group_key(self) -> tuple[str, int]:
        return (self.proposal_id, int(self.window_ts))

    def canonical_tuple(self) -> tuple[str, str, int]:
        return (self.proposal_id, self.station_code.upper(), int(self.window_ts))

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class OccupancyBooking:
    """An issued occupancy assignment: one proposal owns one station at one window."""

    proposal_id: str
    station_code: str
    window_ts: int
    priority_score: float
    science_merit_score: float = 0.0
    batch_id: str = ""
    version_id: str = ""
    source: str = "window_submission"
    status: str = "BOOKED"
    created_ts: int = 0

    @property
    def booking_id(self) -> str:
        return f"OB-{self.proposal_id}-{self.station_code.upper()}-{int(self.window_ts)}"

    @property
    def occupancy_key(self) -> tuple[str, int]:
        return (self.station_code.upper(), int(self.window_ts))

    @property
    def group_key(self) -> tuple[str, int]:
        return (self.proposal_id, int(self.window_ts))

    def sort_key(self, precision: int = DEFAULT_SCORE_TIE_PRECISION) -> tuple[float, str, str, int]:
        return (-round(float(self.priority_score), precision), self.proposal_id,
                self.station_code.upper(), int(self.window_ts))

    def canonical_sort_key(self) -> tuple[int, str, str, str]:
        """Storage/audit ordering: window, station, proposal."""
        return (int(self.window_ts), self.station_code.upper(), self.proposal_id, self.booking_id)

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["station_code"] = self.station_code.upper()
        data["booking_id"] = self.booking_id
        return data

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> OccupancyBooking:
        return cls(
            proposal_id=str(payload["proposal_id"]),
            station_code=str(payload["station_code"]).upper(),
            window_ts=int(payload["window_ts"]),
            priority_score=float(payload.get("priority_score", 0.0)),
            science_merit_score=float(payload.get("science_merit_score", 0.0)),
            batch_id=str(payload.get("batch_id", "")),
            version_id=str(payload.get("version_id", "")),
            source=str(payload.get("source", "window_submission")),
            status=str(payload.get("status", "BOOKED")),
            created_ts=int(payload.get("created_ts", 0)),
        )


@dataclass(frozen=True)
class RejectedDemand:
    """A candidate demand that could not be issued in the conflict-free plan."""

    proposal_id: str
    station_code: str
    window_ts: int
    reason: str
    owner_proposal_id: str | None = None
    priority_score: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class BaselineGroup:
    """A proposal-window closure of distinct stations that forms (or fails) a baseline."""

    proposal_id: str
    window_ts: int
    station_codes: tuple[str, ...]
    booking_keys: tuple[tuple[str, int], ...]
    priority_score: float
    meets_baseline: bool
    min_stations: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "proposal_id": self.proposal_id,
            "window_ts": int(self.window_ts),
            "station_codes": list(self.station_codes),
            "booking_keys": [[s, int(w)] for s, w in self.booking_keys],
            "priority_score": float(self.priority_score),
            "meets_baseline": bool(self.meets_baseline),
            "min_stations": int(self.min_stations),
        }


@dataclass(frozen=True)
class OccupancyPlan:
    """Deterministic conflict-free occupancy plan for one submission/adjudication."""

    batch_id: str
    submission_mode: str
    version_id: str
    bookings: tuple[OccupancyBooking, ...]
    groups: tuple[BaselineGroup, ...]
    rejected: tuple[RejectedDemand, ...]
    demand_count: int
    occupancy_digest: str
    policy: OccupancyPolicy = field(default_factory=OccupancyPolicy)

    @property
    def booking_map(self) -> dict[tuple[str, int], OccupancyBooking]:
        return {b.occupancy_key: b for b in self.bookings}

    @property
    def unique_station_windows(self) -> int:
        return len({b.occupancy_key for b in self.bookings})

    def booking_keys(self) -> tuple[tuple[str, int], ...]:
        return tuple(sorted((b.station_code.upper(), int(b.window_ts)) for b in self.bookings))

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "submission_mode": self.submission_mode,
            "version_id": self.version_id,
            "demand_count": int(self.demand_count),
            "booking_count": len(self.bookings),
            "unique_station_windows": self.unique_station_windows,
            "baseline_group_count": sum(1 for g in self.groups if g.meets_baseline),
            "occupancy_digest": self.occupancy_digest,
            "policy": self.policy.to_dict(),
            "bookings": [b.to_dict() for b in self.bookings],
            "groups": [g.to_dict() for g in self.groups],
            "rejected": [r.to_dict() for r in self.rejected],
        }

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> OccupancyPlan:
        return cls(
            batch_id=str(payload["batch_id"]),
            submission_mode=str(payload.get("submission_mode", "whole_window")),
            version_id=str(payload.get("version_id", "")),
            bookings=tuple(OccupancyBooking.from_dict(b) for b in payload.get("bookings", [])),
            groups=tuple(
                BaselineGroup(
                    proposal_id=str(g["proposal_id"]), window_ts=int(g["window_ts"]),
                    station_codes=tuple(str(s) for s in g.get("station_codes", [])),
                    booking_keys=tuple((str(k[0]).upper(), int(k[1])) for k in g.get("booking_keys", [])),
                    priority_score=float(g.get("priority_score", 0.0)),
                    meets_baseline=bool(g.get("meets_baseline", True)),
                    min_stations=int(g.get("min_stations", 2)),
                )
                for g in payload.get("groups", [])
            ),
            rejected=tuple(
                RejectedDemand(
                    proposal_id=str(r["proposal_id"]), station_code=str(r["station_code"]).upper(),
                    window_ts=int(r["window_ts"]), reason=str(r["reason"]),
                    owner_proposal_id=r.get("owner_proposal_id"),
                    priority_score=float(r.get("priority_score", 0.0)),
                )
                for r in payload.get("rejected", [])
            ),
            demand_count=int(payload.get("demand_count", 0)),
            occupancy_digest=str(payload.get("occupancy_digest", "")),
            policy=OccupancyPolicy.from_dict(payload.get("policy")),
        )


@dataclass(frozen=True)
class BookingChange:
    """One adjudicated change (or preservation) between two occupancy versions."""

    kind: str
    station_code: str
    window_ts: int
    proposal_id: str | None
    previous_proposal_id: str | None = None
    reason: str = ""

    def key(self) -> tuple[str, int]:
        return (self.station_code.upper(), int(self.window_ts))

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class WithdrawalImpactReport:
    """System-adjudicated impact scope of a station withdrawal and reallocation."""

    withdrawal_batch_id: str
    station_code: str
    window_ts: int | None
    reason: str
    base_version: str
    result_version: str
    adjudicated_ts: int
    changes: tuple[BookingChange, ...]
    preserved_keys: tuple[tuple[str, int], ...]
    revoked_keys: tuple[tuple[str, int], ...]
    released_orphan_keys: tuple[tuple[str, int], ...]
    reallocated_keys: tuple[tuple[str, int, str, str], ...]
    new_booking_keys: tuple[tuple[str, int], ...]
    affected_group_keys: tuple[tuple[str, int], ...]
    orphan_group_count_before: int
    orphan_group_count_after: int
    baseline_group_count_before: int
    baseline_group_count_after: int
    preserved_booking_count: int
    affected_booking_count: int
    retention_rate: float
    occupancy_digest: str
    reconcile_digest: str

    @property
    def impact_scope(self) -> tuple[tuple[str, int], ...]:
        """Canonical adjudicated blast-radius ``(proposal_id, window_ts)`` groups."""
        return self.affected_group_keys

    def to_dict(self) -> dict[str, Any]:
        return {
            "withdrawal_batch_id": self.withdrawal_batch_id,
            "station_code": self.station_code.upper(),
            "window_ts": self.window_ts,
            "reason": self.reason,
            "base_version": self.base_version,
            "result_version": self.result_version,
            "adjudicated_ts": int(self.adjudicated_ts),
            "changes": [c.to_dict() for c in self.changes],
            "preserved_keys": [[s, w] for s, w in self.preserved_keys],
            "revoked_keys": [[s, w] for s, w in self.revoked_keys],
            "released_orphan_keys": [[s, w] for s, w in self.released_orphan_keys],
            "reallocated_keys": [[s, w, old, new] for s, w, old, new in self.reallocated_keys],
            "new_booking_keys": [[s, w] for s, w in self.new_booking_keys],
            "affected_group_keys": [[p, w] for p, w in self.affected_group_keys],
            "orphan_group_count_before": self.orphan_group_count_before,
            "orphan_group_count_after": self.orphan_group_count_after,
            "baseline_group_count_before": self.baseline_group_count_before,
            "baseline_group_count_after": self.baseline_group_count_after,
            "preserved_booking_count": self.preserved_booking_count,
            "affected_booking_count": self.affected_booking_count,
            "retention_rate": round(float(self.retention_rate), 12),
            "occupancy_digest": self.occupancy_digest,
            "reconcile_digest": self.reconcile_digest,
            "impact_scope": [
                {"proposal_id": p, "window_ts": w} for p, w in self.affected_group_keys
            ],
        }

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> WithdrawalImpactReport:
        return cls(
            withdrawal_batch_id=str(payload["withdrawal_batch_id"]),
            station_code=str(payload["station_code"]).upper(),
            window_ts=payload.get("window_ts"),
            reason=str(payload.get("reason", "")),
            base_version=str(payload.get("base_version", "")),
            result_version=str(payload.get("result_version", "")),
            adjudicated_ts=int(payload.get("adjudicated_ts", 0)),
            changes=tuple(BookingChange(**c) for c in payload.get("changes", [])),
            preserved_keys=tuple((str(k[0]).upper(), int(k[1])) for k in payload.get("preserved_keys", [])),
            revoked_keys=tuple((str(k[0]).upper(), int(k[1])) for k in payload.get("revoked_keys", [])),
            released_orphan_keys=tuple((str(k[0]).upper(), int(k[1])) for k in payload.get("released_orphan_keys", [])),
            reallocated_keys=tuple((str(k[0]).upper(), int(k[1]), str(k[2]), str(k[3]))
                                   for k in payload.get("reallocated_keys", [])),
            new_booking_keys=tuple((str(k[0]).upper(), int(k[1])) for k in payload.get("new_booking_keys", [])),
            affected_group_keys=tuple((str(k[0]), int(k[1])) for k in payload.get("affected_group_keys", [])),
            orphan_group_count_before=int(payload.get("orphan_group_count_before", 0)),
            orphan_group_count_after=int(payload.get("orphan_group_count_after", 0)),
            baseline_group_count_before=int(payload.get("baseline_group_count_before", 0)),
            baseline_group_count_after=int(payload.get("baseline_group_count_after", 0)),
            preserved_booking_count=int(payload.get("preserved_booking_count", 0)),
            affected_booking_count=int(payload.get("affected_booking_count", 0)),
            retention_rate=float(payload.get("retention_rate", 0.0)),
            occupancy_digest=str(payload.get("occupancy_digest", "")),
            reconcile_digest=str(payload.get("reconcile_digest", "")),
        )


@dataclass(frozen=True)
class OccupancyReconciliationReport:
    """Cross-check of active version, persisted occupancy, snapshot digest, and commit record."""

    version_id: str
    booking_count: int
    unique_station_windows: int
    duplicate_keys: tuple[tuple[str, int, int], ...]
    baseline_group_count: int
    incomplete_groups: tuple[tuple[str, int, int], ...]
    orphan_booking_keys: tuple[tuple[str, int], ...]
    snapshot_digest_hex: str
    recomputed_digest_hex: str
    digest_matches_snapshot: bool
    commit_batch_id: str | None
    commit_status: str | None
    aligned: bool
    digest: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "version_id": self.version_id,
            "booking_count": self.booking_count,
            "unique_station_windows": self.unique_station_windows,
            "duplicate_keys": [[s, w, n] for s, w, n in self.duplicate_keys],
            "baseline_group_count": self.baseline_group_count,
            "incomplete_groups": [[p, w, n] for p, w, n in self.incomplete_groups],
            "orphan_booking_keys": [[s, w] for s, w in self.orphan_booking_keys],
            "snapshot_digest_hex": self.snapshot_digest_hex,
            "recomputed_digest_hex": self.recomputed_digest_hex,
            "digest_matches_snapshot": self.digest_matches_snapshot,
            "commit_batch_id": self.commit_batch_id,
            "commit_status": self.commit_status,
            "aligned": bool(self.aligned),
            "digest": self.digest,
        }


@dataclass(frozen=True)
class OccupancySubmissionResult:
    """Outcome of a whole-window or station-sharded occupancy submission."""

    batch_id: str
    submission_mode: str
    plan: OccupancyPlan
    commit_receipt: Any = None
    demand_count: int = 0
    idempotent_replay: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "submission_mode": self.submission_mode,
            "demand_count": self.demand_count,
            "idempotent_replay": bool(self.idempotent_replay),
            "plan": self.plan.to_dict(),
            "commit": self.commit_receipt.to_dict() if self.commit_receipt is not None else None,
        }


@dataclass(frozen=True)
class WithdrawalResult:
    """Outcome of a station withdrawal adjudication and its versioned commit."""

    report: WithdrawalImpactReport
    plan: OccupancyPlan
    commit_receipt: Any = None
    audit: OccupancyReconciliationReport | None = None
    idempotent_replay: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "idempotent_replay": bool(self.idempotent_replay),
            "impact": self.report.to_dict(),
            "plan": self.plan.to_dict(),
            "commit": self.commit_receipt.to_dict() if self.commit_receipt is not None else None,
            "reconciliation": self.audit.to_dict() if self.audit is not None else None,
        }


@dataclass(frozen=True)
class OccupancyRollbackResult:
    """Rollback receipt plus the post-restore occupancy reconciliation bundle."""

    rollback_receipt: Any
    audit: OccupancyReconciliationReport
    corresponding_commit_batch_id: str | None
    aligned: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "rollback": self.rollback_receipt.to_dict(),
            "reconciliation": self.audit.to_dict(),
            "corresponding_commit_batch_id": self.corresponding_commit_batch_id,
            "aligned": bool(self.aligned),
        }


@dataclass(frozen=True)
class OccupancyBudgetReport:
    """Time and tracemalloc peak-memory budget report for large-offset occupancy replay."""

    total_items: int
    elapsed_ms: float
    peak_memory_kib: float
    current_memory_kib: float
    whole_window_bookings: int
    station_sharded_bookings: int
    parity_ok: bool
    withdrawal_reallocated: int
    elapsed_budget_ms: float
    memory_limit_kib: float
    within_time_budget: bool
    within_memory_budget: bool
    within_budget: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "total_items": int(self.total_items),
            "elapsed_ms": round(float(self.elapsed_ms), 3),
            "peak_memory_kib": round(float(self.peak_memory_kib), 2),
            "current_memory_kib": round(float(self.current_memory_kib), 2),
            "whole_window_bookings": int(self.whole_window_bookings),
            "station_sharded_bookings": int(self.station_sharded_bookings),
            "parity_ok": bool(self.parity_ok),
            "withdrawal_reallocated": int(self.withdrawal_reallocated),
            "elapsed_budget_ms": float(self.elapsed_budget_ms),
            "memory_limit_kib": float(self.memory_limit_kib),
            "within_time_budget": bool(self.within_time_budget),
            "within_memory_budget": bool(self.within_memory_budget),
            "within_budget": bool(self.within_budget),
        }


# Record / exception aliases used by alternate reference naming.
SlotOccupancy = OccupancyBooking
StationWindowOccupancy = OccupancyBooking
OccupancyRecord = OccupancyBooking
BookingRecord = OccupancyBooking
SlotBooking = OccupancyBooking
OccupancyAllocation = OccupancyBooking
SlotOccupancyAllocation = OccupancyBooking
OccupancyAllocationPlan = OccupancyPlan
SlotOccupancyPlan = OccupancyPlan
BookingPlan = OccupancyPlan
OccupancySchedule = OccupancyPlan
DoubleBookingError = OccupancyConflictError
OccupancyConflict = OccupancyConflictError
SlotDoubleBookedError = OccupancyConflictError
WithdrawalReport = WithdrawalImpactReport
WithdrawalImpact = WithdrawalImpactReport
WithdrawalAdjudication = WithdrawalImpactReport
ImpactAdjudication = WithdrawalImpactReport
OccupancyAuditReport = OccupancyReconciliationReport
OccupancyReport = OccupancyReconciliationReport
BookingPolicy = OccupancyPolicy
BaselinePairPolicy = OccupancyPolicy
