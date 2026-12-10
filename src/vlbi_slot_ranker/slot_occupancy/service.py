"""Deterministic station-window occupancy scheduling, baseline pairing, and withdrawal adjudication.

Execution paths
---------------
* :meth:`SlotOccupancyService.submit_window` plans the complete candidate window in one shot
  (``whole_window``).
* :meth:`SlotOccupancyService.submit_station_shards` feeds the same canonical demand set
  split by station (``station_sharded``); both paths call the identical pure planner, so the
  issued booking set and occupancy digest are bit-for-bit identical.
* :meth:`SlotOccupancyService.withdraw_station` loads the versioned ledger, scopes the
  adjudication to the blast radius, locks healthy arrangements, releases baseline-incomplete
  orphan station-times, and re-runs the planner over pair-capable demands while preserving
  every unaffected booking.
* :meth:`SlotOccupancyService.rollback_to_version` restores the vault snapshot (weights +
  RFI quarantine + occupancy) and returns a three-way reconciliation bundle.

Concurrency is guaranteed by the vault's process-wide reentrant lock, ``BEGIN IMMEDIATE``
transactions, and the ``UNIQUE(station_code, window_ts)`` index on ``station_occupancy``.
"""

from __future__ import annotations

import hashlib
import json
import math
import time
import tracemalloc
from collections import defaultdict
from dataclasses import replace
from fractions import Fraction
from typing import Any, Mapping, Sequence

from vlbi_slot_ranker.baseline_norm.service import BaselineNormalizer
from vlbi_slot_ranker.dish_ingest.contracts import AntennaSlotCandidate, IngestPolicy
from vlbi_slot_ranker.dish_ingest.service import DishIngestPipeline
from vlbi_slot_ranker.obs_vault.contracts import (
    OccupancyEntry,
    OccupancyTableConflictError,
    RollbackReceipt,
)
from vlbi_slot_ranker.obs_vault.service import ObsVaultStore, compute_state_digest
from vlbi_slot_ranker.rfi_gate.contracts import RfiGatePolicy
from vlbi_slot_ranker.rfi_gate.service import RfiGateArbiter
from vlbi_slot_ranker.slot_occupancy.contracts import (
    DEFAULT_SCORE_TIE_PRECISION,
    OCCUPANCY_ELAPSED_BUDGET_MS,
    OCCUPANCY_MEMORY_BUDGET_KIB,
    BookingChange,
    BaselineGroup,
    DemandAtom,
    OccupancyBooking,
    OccupancyBudgetReport,
    OccupancyConflictError,
    OccupancyPlan,
    OccupancyPolicy,
    OccupancyReconciliationReport,
    OccupancyRollbackResult,
    OccupancySubmissionResult,
    RejectedDemand,
    WithdrawalImpactReport,
    WithdrawalResult,
    REASON_BASELINE_INSUFFICIENT,
    REASON_GROUP_CONTESTED,
    REASON_STATION_WINDOW_OCCUPIED,
    REASON_WITHDRAWN_STATION,
    REASON_ORPHAN_YIELDED,
    REASON_PAIR_CAPABLE_REALLOCATION,
)
from vlbi_slot_ranker.window_rank.contracts import RankingUpdateConfig
from vlbi_slot_ranker.window_rank.service import WindowRankEngine


def compute_occupancy_digest(
    bookings: Sequence[OccupancyBooking], policy: OccupancyPolicy, *, mode: str = ""
) -> str:
    """Deterministic SHA-256 over the canonical booking set and policy.

    The execution mode and batch id are intentionally excluded so whole-window and
    station-sharded submissions of the same demand set produce the same digest.
    """
    canonical_bookings = sorted(
        (
            b.proposal_id,
            b.station_code.upper(),
            int(b.window_ts),
            round(float(b.priority_score), policy.score_tie_precision),
            b.source,
        )
        for b in bookings
    )
    payload = {
        "min_baseline_stations": int(policy.min_baseline_stations),
        "score_tie_precision": int(policy.score_tie_precision),
        "require_baseline": bool(policy.require_baseline),
        "bookings": canonical_bookings,
    }
    return hashlib.sha256(
        json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


def _round_priority(value: float, precision: int) -> float:
    return round(float(value), precision)


def plan_occupancy(
    demands: Sequence[DemandAtom],
    policy: OccupancyPolicy | None = None,
    *,
    batch_id: str = "",
    submission_mode: str = "whole_window",
    version_id: str = "",
    locked: Sequence[OccupancyBooking] = (),
) -> OccupancyPlan:
    """Pure, order-independent baseline-pairing planner.

    Group-first atomic greedy: each ``(proposal, window)`` closure is claimed as a unit
    only when every requested station-window is free or already owned by the same proposal
    and the closure contains at least ``min_baseline_stations`` distinct stations. Groups
    are ordered by deterministic rounded group priority and the canonical tie key, so any
    arrival order or station sharding yields the identical plan.
    """
    pol = policy or OccupancyPolicy()
    precision = pol.score_tie_precision

    # Deduplicate identical (proposal, station, window) demands, keeping the best
    # deterministic representative (higher rounded priority, then canonical identity).
    sorted_demands = sorted(
        demands,
        key=lambda d: (
            -_round_priority(d.priority_score, precision),
            d.proposal_id,
            d.station_code.upper(),
            int(d.window_ts),
        ),
    )
    best_demand: dict[tuple[str, str, int], DemandAtom] = {}
    for demand in sorted_demands:
        best_demand.setdefault(demand.canonical_tuple(), demand)

    # Build proposal-window station closures.
    groups_map: dict[tuple[str, int], dict[str, DemandAtom]] = defaultdict(dict)
    for demand in best_demand.values():
        groups_map[demand.group_key][demand.station_code.upper()] = demand

    locked_bookings = tuple(locked)
    assigned: dict[tuple[str, int], OccupancyBooking] = {
        b.occupancy_key: b for b in locked_bookings
    }

    group_entries: list[tuple[tuple[float, str, int, tuple[str, ...]], tuple[str, int], dict[str, DemandAtom]]] = []
    for group_key, stations in groups_map.items():
        priority_sum = math.fsum(d.priority_score for d in stations.values())
        station_codes = tuple(sorted(stations))
        order_key = (
            -_round_priority(priority_sum, precision),
            group_key[0],
            int(group_key[1]),
            station_codes,
        )
        group_entries.append((order_key, group_key, stations))
    group_entries.sort(key=lambda item: item[0])

    new_bookings: list[OccupancyBooking] = []
    rejected: list[RejectedDemand] = []

    for _order, group_key, stations in group_entries:
        proposal_id, window_ts = group_key
        member_keys = [(code, int(window_ts)) for code in sorted(stations)]

        conflict_owner: str | None = None
        for key in member_keys:
            owner = assigned.get(key)
            if owner is not None and owner.proposal_id != proposal_id:
                conflict_owner = owner.proposal_id
                break

        locked_stations = {
            b.station_code.upper()
            for b in locked_bookings
            if b.group_key == group_key
        }
        effective_station_count = len(set(stations.keys()) | locked_stations)
        baseline_ok = (not pol.require_baseline) or effective_station_count >= pol.min_baseline_stations

        if conflict_owner is not None:
            for code in sorted(stations):
                key = (code, int(window_ts))
                owner = assigned.get(key)
                rejected.append(
                    RejectedDemand(
                        proposal_id=proposal_id, station_code=code, window_ts=window_ts,
                        reason=REASON_STATION_WINDOW_OCCUPIED
                        if (owner is not None and owner.proposal_id != proposal_id)
                        else REASON_GROUP_CONTESTED,
                        owner_proposal_id=owner.proposal_id if owner is not None else conflict_owner,
                        priority_score=stations[code].priority_score,
                    )
                )
            continue

        if not baseline_ok:
            for code in sorted(stations):
                rejected.append(
                    RejectedDemand(
                        proposal_id=proposal_id, station_code=code, window_ts=window_ts,
                        reason=REASON_BASELINE_INSUFFICIENT,
                        owner_proposal_id=None, priority_score=stations[code].priority_score,
                    )
                )
            continue

        for code in sorted(stations):
            key = (code, int(window_ts))
            if key in assigned:
                # Locked booking for the same proposal/window: retain the issued record.
                continue
            demand = stations[code]
            booking = OccupancyBooking(
                proposal_id=proposal_id,
                station_code=code,
                window_ts=window_ts,
                priority_score=float(demand.priority_score),
                science_merit_score=float(demand.science_merit_score),
                batch_id=batch_id,
                version_id=version_id,
                source=demand.source or "window_submission",
            )
            assigned[key] = booking
            new_bookings.append(booking)

    all_bookings = tuple(sorted(locked_bookings + tuple(new_bookings), key=lambda b: b.canonical_sort_key()))

    # Reconstruct baseline group summaries from the final issued booking set.
    final_groups: dict[tuple[str, int], list[OccupancyBooking]] = defaultdict(list)
    for booking in all_bookings:
        final_groups[booking.group_key].append(booking)
    groups: list[BaselineGroup] = []
    for group_key in sorted(final_groups):
        members = sorted(final_groups[group_key], key=lambda b: b.station_code.upper())
        station_codes = tuple(b.station_code.upper() for b in members)
        priority_sum = math.fsum(b.priority_score for b in members)
        groups.append(
            BaselineGroup(
                proposal_id=group_key[0], window_ts=int(group_key[1]), station_codes=station_codes,
                booking_keys=tuple(b.occupancy_key for b in members),
                priority_score=float(priority_sum),
                meets_baseline=len(station_codes) >= pol.min_baseline_stations,
                min_stations=pol.min_baseline_stations,
            )
        )

    digest = compute_occupancy_digest(all_bookings, pol, mode=submission_mode)
    return OccupancyPlan(
        batch_id=batch_id, submission_mode=submission_mode, version_id=version_id,
        bookings=all_bookings, groups=tuple(groups), rejected=tuple(rejected),
        demand_count=len(demands), occupancy_digest=digest, policy=pol,
    )


def coerce_candidate(item: AntennaSlotCandidate | Mapping[str, Any]) -> AntennaSlotCandidate:
    """Normalize a candidate object or JSON-like mapping into an ``AntennaSlotCandidate``."""
    if isinstance(item, AntennaSlotCandidate):
        return item
    return AntennaSlotCandidate.from_dict(dict(item))


class SlotOccupancyService:
    """Version-pinned station-window occupancy scheduler with withdrawal adjudication."""

    def __init__(
        self,
        vault: ObsVaultStore | None = None,
        *,
        policy: OccupancyPolicy | None = None,
        rank_config: RankingUpdateConfig | None = None,
        rfi_policy: RfiGatePolicy | None = None,
    ) -> None:
        self._owns_vault = vault is None
        self._vault = vault if vault is not None else ObsVaultStore(":memory:")
        self._policy = policy or OccupancyPolicy()
        self._rank_engine = WindowRankEngine(rank_config)
        self._rfi_arbiter = RfiGateArbiter(rfi_policy)
        # In-process demand cache complements the SQLite demand pool for same-instance flows.
        self._demand_cache: dict[tuple[str, str, int], AntennaSlotCandidate] = {}

    def close(self) -> None:
        if self._owns_vault:
            self._vault.close()

    @property
    def vault(self) -> ObsVaultStore:
        return self._vault

    @property
    def policy(self) -> OccupancyPolicy:
        return self._policy

    # ------------------------------------------------------------------ scoring
    def score_candidates(
        self, candidates: Sequence[AntennaSlotCandidate], *, cutoff_ts: int | None = None,
        policy: OccupancyPolicy | None = None,
    ) -> tuple[dict[tuple[str, str, int], float], dict[tuple[str, str, int], float]]:
        """Score candidates with the version-pinned shift-invariant ranker + RFI attenuation.

        Returns ``(priority_by_triple, merit_by_triple)``. Quarantined slots are omitted
        from the priority map. The large-offset normalization path is reused unchanged.
        """
        pol = policy or self._policy
        candidates = tuple(candidates)
        priority: dict[tuple[str, str, int], float] = {}
        merit: dict[tuple[str, str, int], float] = {}
        if not candidates:
            return priority, merit

        active_version = self._vault.get_active_version()
        pipeline = DishIngestPipeline(
            IngestPolicy(cutoff_ts=cutoff_ts, micro_batch_size=max(1, len(candidates)), pad_to_fixed_width=False)
        )
        frames, _report = pipeline.slice_micro_batches(
            candidates, micro_batch_size=max(1, len(candidates)), cutoff_ts=cutoff_ts,
            pad_to_fixed_width=False, canonical_sort=True,
        )
        normalized_frames, _stats = BaselineNormalizer(pinned_version=active_version).normalize_frames(frames)
        rfi_report = self._rfi_arbiter.evaluate_window(normalized_frames)

        for frame in normalized_frames:
            for item in frame:
                slot = item.record.slot
                triple = (slot.proposal_id, slot.station_code.upper(), int(slot.window_ts))
                merit[triple] = float(slot.science_merit_score)
                if not item.is_active:
                    continue
                verdict = rfi_report.verdicts_by_key.get(item.record.canonical_key)
                if verdict is not None and (verdict.is_quarantined or verdict.attenuation <= 0.0):
                    priority.pop(triple, None)
                    continue
                attenuation = verdict.attenuation if verdict is not None else 1.0
                if pol.priority_mode == "merit":
                    score = float(slot.science_merit_score)
                else:
                    raw_score = self._rank_engine.score_slot(item, active_version.weights, active_version.bias)
                    score = float(
                        Fraction.from_float(raw_score) * Fraction.from_float(attenuation)
                    )
                previous = priority.get(triple)
                if previous is None or score > previous:
                    priority[triple] = score
        return priority, merit

    def _build_demands(
        self, candidates: Sequence[AntennaSlotCandidate], cutoff_ts: int | None,
        *, extra_incumbents: Sequence[OccupancyBooking] = (),
        policy: OccupancyPolicy | None = None,
    ) -> tuple[tuple[DemandAtom, ...], dict[tuple[str, str, int], float]]:
        priority, merit = self.score_candidates(candidates, cutoff_ts=cutoff_ts, policy=policy)
        demands: list[DemandAtom] = []
        for candidate in candidates:
            triple = (candidate.proposal_id, candidate.station_code.upper(), int(candidate.window_ts))
            if triple not in priority:
                continue  # truncated future / stowed / quarantined
            demands.append(
                DemandAtom(
                    proposal_id=candidate.proposal_id, station_code=candidate.station_code.upper(),
                    window_ts=int(candidate.window_ts), priority_score=priority[triple],
                    science_merit_score=merit.get(triple, float(candidate.science_merit_score)),
                )
            )
        for booking in extra_incumbents:
            triple = booking.group_key  # (proposal, window)
            demands.append(
                DemandAtom(
                    proposal_id=booking.proposal_id, station_code=booking.station_code.upper(),
                    window_ts=int(booking.window_ts), priority_score=float(booking.priority_score),
                    science_merit_score=float(booking.science_merit_score), incumbent=True,
                    source=booking.source or "incumbent",
                )
            )
        return tuple(demands), priority

    def _remember_candidates(
        self, batch_id: str, candidates: Sequence[AntennaSlotCandidate],
        priority: Mapping[tuple[str, str, int], float] | None = None,
    ) -> None:
        rows: list[dict[str, Any]] = []
        for candidate in candidates:
            triple = (candidate.proposal_id, candidate.station_code.upper(), int(candidate.window_ts))
            self._demand_cache[triple] = candidate
            rows.append(
                {
                    "demand_key": f"{triple[0]}|{triple[1]}|{triple[2]}",
                    "proposal_id": triple[0], "station_code": triple[1], "window_ts": triple[2],
                    "priority_score": float((priority or {}).get(triple, 0.0)),
                    "payload": candidate.to_dict(),
                }
            )
        if rows:
            self._vault.upsert_demand_pool(rows, batch_id=batch_id)

    def _load_pool_candidates(self) -> list[AntennaSlotCandidate]:
        candidates: list[AntennaSlotCandidate] = []
        seen: set[tuple[str, str, int]] = set()
        for payload in self._vault.list_demand_pool():
            try:
                candidate = AntennaSlotCandidate.from_dict(payload)
            except (KeyError, TypeError, ValueError):
                continue
            triple = (candidate.proposal_id, candidate.station_code.upper(), int(candidate.window_ts))
            if triple in seen:
                continue
            seen.add(triple)
            candidates.append(candidate)
        for triple, candidate in sorted(self._demand_cache.items()):
            if triple not in seen:
                candidates.append(candidate)
        return candidates

    # ------------------------------------------------------------- submissions
    def submit_window(
        self,
        *,
        batch_id: str,
        candidates: Sequence[AntennaSlotCandidate | Mapping[str, Any]],
        cutoff_ts: int | None = None,
        submission_mode: str = "whole_window",
        expected_version: str | None = None,
        commit: bool = True,
        policy: OccupancyPolicy | None = None,
        remember_demands: bool = True,
    ) -> OccupancySubmissionResult:
        """Plan and (optionally) version-commit a complete multi-station observation window."""
        pol = policy or self._policy
        if not batch_id or not str(batch_id).strip():
            raise ValueError("batch_id is required for occupancy submission.")
        raw_candidates = [coerce_candidate(c) for c in candidates]
        demands, priority = self._build_demands(raw_candidates, cutoff_ts, policy=pol)
        plan = plan_occupancy(
            demands, pol, batch_id=batch_id, submission_mode=submission_mode,
            version_id=self._vault.get_active_version().version_id,
        )
        if remember_demands:
            self._remember_candidates(batch_id, raw_candidates, priority)

        summary = {"kind": "occupancy_window", "plan": plan.to_dict(), "submission_mode": submission_mode}
        receipt = None
        replay = False
        if commit:
            receipt, replay, plan = self._commit_plan(
                batch_id=batch_id, plan=plan, expected_version=expected_version, summary=summary,
                slot_count=len(raw_candidates),
            )
        return OccupancySubmissionResult(
            batch_id=batch_id, submission_mode=submission_mode, plan=plan,
            commit_receipt=receipt, demand_count=len(raw_candidates), idempotent_replay=replay,
        )

    def submit_station_shards(
        self,
        *,
        batch_id: str,
        shards: Mapping[str, Sequence[AntennaSlotCandidate | Mapping[str, Any]]]
        | Sequence[tuple[str, Sequence[AntennaSlotCandidate | Mapping[str, Any]]]],
        cutoff_ts: int | None = None,
        expected_version: str | None = None,
        commit: bool = True,
        policy: OccupancyPolicy | None = None,
    ) -> OccupancySubmissionResult:
        """Submit per-station shards; the union is planned through the identical canonical planner."""
        if isinstance(shards, Mapping):
            items = list(shards.items())
        else:
            items = list(shards)
        flattened: list[AntennaSlotCandidate] = []
        for station_code, group in sorted(items, key=lambda kv: str(kv[0]).upper()):
            shard_station = str(station_code).strip().upper()
            for item in group:
                candidate = coerce_candidate(item)
                # The shard key is authoritative for the station partition.
                if shard_station and candidate.station_code.upper() != shard_station:
                    candidate = replace(candidate, station_code=shard_station)
                flattened.append(candidate)
        return self.submit_window(
            batch_id=batch_id, candidates=flattened, cutoff_ts=cutoff_ts,
            submission_mode="station_sharded", expected_version=expected_version,
            commit=commit, policy=policy,
        )

    # Aliases matching the task vocabulary and common reference naming.
    submit = submit_window
    schedule_window = submit_window
    plan_window = submit_window
    schedule = submit_window
    allocate = submit_window
    submit_schedule = submit_window
    process_window = submit_window
    submit_by_station = submit_station_shards
    submit_station_batch = submit_station_shards
    submit_shards = submit_station_shards
    station_sharded_submit = submit_station_shards

    def _commit_plan(
        self, *, batch_id: str, plan: OccupancyPlan, expected_version: str | None,
        summary: dict[str, Any], slot_count: int,
    ) -> tuple[Any, bool, OccupancyPlan]:
        active = self._vault.get_active_version()
        expected = active.version_id if expected_version is None else expected_version
        entries = [
            OccupancyEntry(
                version_id="", batch_id=batch_id, proposal_id=b.proposal_id,
                station_code=b.station_code, window_ts=b.window_ts,
                priority_score=b.priority_score, science_merit_score=b.science_merit_score,
                source=b.source, booking=b.to_dict(), recorded_ts=0,
            )
            for b in plan.bookings
        ]
        receipt = self._vault.commit_schedule_update(
            batch_id=batch_id, expected_version=expected,
            new_weights=active.weights, new_bias=active.bias, calibration=active.calibration,
            new_quarantine=(), slot_count=int(slot_count), valid_count=len(plan.bookings),
            stowed_count=0, reconcile_summary=summary,
            note=f"occupancy {plan.submission_mode} batch {batch_id}", occupancy_entries=entries,
        )
        if receipt.idempotent_replay:
            stored_plan = OccupancyPlan.from_dict(receipt.reconcile_summary.get("plan", {}))
            return receipt, True, replace(stored_plan, version_id=receipt.result_version)
        return receipt, False, replace(plan, version_id=receipt.result_version)

    # ------------------------------------------------------- concurrency primitive
    def book(
        self,
        *,
        proposal_id: str,
        station_code: str,
        window_ts: int,
        priority_score: float = 0.0,
        science_merit_score: float = 0.0,
        batch_id: str = "direct-book",
        source: str = "direct_book",
        version_id: str | None = None,
    ) -> OccupancyBooking:
        """Atomically reserve one station-window; raise :class:`OccupancyConflictError` on double booking."""
        active = self._vault.get_active_version()
        booking = OccupancyBooking(
            proposal_id=str(proposal_id), station_code=str(station_code).upper(),
            window_ts=int(window_ts), priority_score=float(priority_score),
            science_merit_score=float(science_merit_score), batch_id=batch_id,
            version_id=version_id or active.version_id, source=source,
        )
        entry = OccupancyEntry(
            version_id=booking.version_id, batch_id=batch_id, proposal_id=booking.proposal_id,
            station_code=booking.station_code, window_ts=booking.window_ts,
            priority_score=booking.priority_score, science_merit_score=booking.science_merit_score,
            source=source, booking=booking.to_dict(),
        )
        try:
            self._vault.reserve_occupancy(entry)
        except OccupancyTableConflictError as exc:
            raise OccupancyConflictError(
                exc.station_code, exc.window_ts,
                existing_proposal=exc.existing_proposal, incoming_proposal=booking.proposal_id,
            ) from exc
        return booking

    reserve = book
    reserve_station_window = book
    book_station_window = book

    def book_many(
        self, bookings: Sequence[Mapping[str, Any]], *, batch_id: str = "direct-book-many",
    ) -> tuple[tuple[OccupancyBooking, ...], tuple[OccupancyConflictError, ...]]:
        """Reserve many station-windows sequentially; return successes and structured conflicts."""
        succeeded: list[OccupancyBooking] = []
        conflicts: list[OccupancyConflictError] = []
        for raw in bookings:
            try:
                succeeded.append(self.book(
                    proposal_id=str(raw["proposal_id"]), station_code=str(raw["station_code"]),
                    window_ts=int(raw["window_ts"]), priority_score=float(raw.get("priority_score", 0.0)),
                    science_merit_score=float(raw.get("science_merit_score", 0.0)),
                    batch_id=str(raw.get("batch_id", batch_id)),
                    source=str(raw.get("source", "direct_book")),
                ))
            except OccupancyConflictError as exc:
                conflicts.append(exc)
        return tuple(succeeded), tuple(conflicts)

    # ------------------------------------------------------------- withdrawal
    def withdraw_station(
        self,
        station_code: str,
        *,
        window_ts: int | None = None,
        reason: str = "station_withdrawn",
        batch_id: str | None = None,
        candidates: Sequence[AntennaSlotCandidate | Mapping[str, Any]] = (),
        cutoff_ts: int | None = None,
        expected_version: str | None = None,
        commit: bool = True,
        policy: OccupancyPolicy | None = None,
    ) -> WithdrawalResult:
        """Adjudicate a station withdrawal, yield unpaired station-time, and commit the new schedule."""
        pol = policy or self._policy
        station = str(station_code).strip().upper()
        if not station:
            raise ValueError("station_code is required for withdrawal.")
        now_ts = int(time.time())
        active = self._vault.get_active_version()
        withdrawal_batch = batch_id or (
            f"withdraw-{station}-{window_ts if window_ts is not None else 'ALL'}-{active.version_id}"
        )

        current_entries = self._vault.list_occupancy()
        current = tuple(
            OccupancyBooking(
                proposal_id=e.proposal_id, station_code=e.station_code, window_ts=e.window_ts,
                priority_score=e.priority_score, science_merit_score=e.science_merit_score,
                batch_id=e.batch_id, version_id=e.version_id, source=e.source, created_ts=e.recorded_ts,
            )
            for e in current_entries
        )

        extra_candidates = [coerce_candidate(c) for c in candidates]
        if extra_candidates:
            _demands, priority = self._build_demands(extra_candidates, cutoff_ts, policy=pol)
            self._remember_candidates(withdrawal_batch, extra_candidates, priority)
        pool_candidates = self._load_pool_candidates()
        universe_candidates = pool_candidates + extra_candidates

        report_provisional, new_bookings, plan = self._adjudicate(
            current=current, station=station, window_ts=window_ts, reason=reason,
            candidates=universe_candidates, cutoff_ts=cutoff_ts, policy=pol,
            batch_id=withdrawal_batch, base_version=active.version_id, now_ts=now_ts,
        )

        summary = {
            "kind": "occupancy_withdrawal",
            "impact": report_provisional.to_dict(),
            "plan": plan.to_dict(),
            "withdrawal_batch_id": withdrawal_batch,
        }
        receipt = None
        replay = False
        final_report = report_provisional
        final_plan = plan
        audit: OccupancyReconciliationReport | None = None

        if commit:
            entries = [
                OccupancyEntry(
                    version_id="", batch_id=withdrawal_batch, proposal_id=b.proposal_id,
                    station_code=b.station_code, window_ts=b.window_ts,
                    priority_score=b.priority_score, science_merit_score=b.science_merit_score,
                    source=b.source, booking=b.to_dict(),
                )
                for b in new_bookings
            ]
            receipt = self._vault.commit_schedule_update(
                batch_id=withdrawal_batch, expected_version=expected_version or active.version_id,
                new_weights=active.weights, new_bias=active.bias, calibration=active.calibration,
                new_quarantine=(), slot_count=len(current), valid_count=len(new_bookings),
                stowed_count=0, reconcile_summary=summary,
                note=f"station withdrawal {station} adjudication {withdrawal_batch}",
                occupancy_entries=entries, commit_ts=now_ts,
            )
            if receipt.idempotent_replay:
                replay = True
                stored = receipt.reconcile_summary
                final_plan = OccupancyPlan.from_dict(stored.get("plan", {}))
                final_report = WithdrawalImpactReport.from_dict(stored.get("impact", {}))
                final_report = replace(final_report, result_version=receipt.result_version)
            else:
                final_plan = replace(plan, version_id=receipt.result_version)
                final_report = replace(report_provisional, result_version=receipt.result_version)
            audit = self.reconcile_occupancy(receipt.result_version)
        else:
            final_report = replace(report_provisional, result_version="")

        return WithdrawalResult(
            report=final_report, plan=final_plan, commit_receipt=receipt,
            audit=audit, idempotent_replay=replay,
        )

    station_withdraw = withdraw_station
    withdraw = withdraw_station
    handle_station_withdrawal = withdraw_station
    adjudicate_withdrawal = withdraw_station
    withdraw_station_window = withdraw_station

    def _adjudicate(
        self,
        *,
        current: Sequence[OccupancyBooking],
        station: str,
        window_ts: int | None,
        reason: str,
        candidates: Sequence[AntennaSlotCandidate],
        cutoff_ts: int | None,
        policy: OccupancyPolicy,
        batch_id: str,
        base_version: str,
        now_ts: int,
    ) -> tuple[WithdrawalImpactReport, tuple[OccupancyBooking, ...], OccupancyPlan]:
        """Pure withdrawal adjudication: scope, lock healthy core, yield orphans, re-pair."""
        pol = policy
        current_list = tuple(current)
        current_map = {b.occupancy_key: b for b in current_list}

        withdrawn_keys = tuple(
            sorted(
                (b.occupancy_key for b in current_list
                 if b.station_code.upper() == station
                 and (window_ts is None or int(b.window_ts) == int(window_ts))),
                key=lambda k: (k[1], k[0]),
            )
        )
        withdrawn_set = set(withdrawn_keys)

        # Partition surviving bookings into orphan groups (baseline no longer closes)
        # and the locked healthy core.
        survivors_by_group: dict[tuple[str, int], list[OccupancyBooking]] = defaultdict(list)
        for b in current_list:
            if b.occupancy_key not in withdrawn_set:
                survivors_by_group[b.group_key].append(b)

        orphan_group_keys: set[tuple[str, int]] = set()
        orphan_survivor_keys: set[tuple[str, int]] = set()
        locked: list[OccupancyBooking] = []
        for group_key, members in survivors_by_group.items():
            if len({b.station_code.upper() for b in members}) >= pol.min_baseline_stations:
                # Still closes a baseline after the exit: the issued arrangement is locked.
                locked.extend(members)
            else:
                orphan_group_keys.add(group_key)
                orphan_survivor_keys.update(b.occupancy_key for b in members)

        # Count complete groups in the pre-withdrawal state (including groups containing X).
        all_groups_before: dict[tuple[str, int], list[OccupancyBooking]] = defaultdict(list)
        for b in current_list:
            all_groups_before[b.group_key].append(b)
        baseline_group_count_before = sum(
            1 for members in all_groups_before.values()
            if len({b.station_code.upper() for b in members}) >= pol.min_baseline_stations
        )

        # Expand the re-plan scope to every demand group contesting a yielded orphan key,
        # so pair-capable proposals can claim the released station-time.
        demands, _priority = self._build_demands(candidates, cutoff_ts, policy=policy)
        demands_by_group: dict[tuple[str, int], list[DemandAtom]] = defaultdict(list)
        for demand in demands:
            demands_by_group[demand.group_key].append(demand)

        replan_group_keys = set(orphan_group_keys)
        for group_key, group_demands in demands_by_group.items():
            if any(d.occupancy_key in orphan_survivor_keys for d in group_demands):
                replan_group_keys.add(group_key)

        replan_demands: list[DemandAtom] = []
        for group_key in sorted(replan_group_keys):
            for demand in demands_by_group.get(group_key, []):
                # The withdrawn station itself is unavailable after exit.
                if demand.station_code.upper() == station and (
                    window_ts is None or int(demand.window_ts) == int(window_ts)
                ):
                    continue
                replan_demands.append(demand)
        # Incumbent orphan bookings keep their issued priority in the re-pair auction.
        for key in sorted(orphan_survivor_keys):
            old = current_map.get(key)
            if old is not None:
                replan_demands.append(
                    DemandAtom(
                        proposal_id=old.proposal_id, station_code=old.station_code,
                        window_ts=old.window_ts, priority_score=float(old.priority_score),
                        science_merit_score=float(old.science_merit_score), incumbent=True,
                        source="orphan_incumbent",
                    )
                )

        plan = plan_occupancy(
            replan_demands, pol, batch_id=batch_id,
            submission_mode="withdrawal_reallocation", version_id=base_version, locked=tuple(locked),
        )
        new_bookings = plan.bookings
        new_map = {b.occupancy_key: b for b in new_bookings}

        changes: list[BookingChange] = []
        preserved_keys: list[tuple[str, int]] = []
        revoked_keys: list[tuple[str, int]] = []
        reallocated_keys: list[tuple[str, int, str, str]] = []
        new_keys: list[tuple[str, int]] = []

        for key in sorted(current_map, key=lambda k: (k[1], k[0])):
            old = current_map[key]
            if key in withdrawn_set:
                revoked_keys.append(key)
                changes.append(BookingChange(
                    kind="REVOKED_WITHDRAWN", station_code=key[0], window_ts=key[1],
                    proposal_id=old.proposal_id, previous_proposal_id=old.proposal_id,
                    reason=REASON_WITHDRAWN_STATION,
                ))
                continue
            new_booking = new_map.get(key)
            if new_booking is None:
                changes.append(BookingChange(
                    kind="RELEASED_ORPHAN", station_code=key[0], window_ts=key[1],
                    proposal_id=None, previous_proposal_id=old.proposal_id,
                    reason=REASON_ORPHAN_YIELDED,
                ))
            elif new_booking.proposal_id == old.proposal_id:
                preserved_keys.append(key)
                changes.append(BookingChange(
                    kind="PRESERVED", station_code=key[0], window_ts=key[1],
                    proposal_id=old.proposal_id, previous_proposal_id=old.proposal_id,
                    reason="issued_arrangement_retained",
                ))
            else:
                reallocated_keys.append((key[0], key[1], old.proposal_id, new_booking.proposal_id))
                changes.append(BookingChange(
                    kind="REALLOCATED", station_code=key[0], window_ts=key[1],
                    proposal_id=new_booking.proposal_id, previous_proposal_id=old.proposal_id,
                    reason=REASON_PAIR_CAPABLE_REALLOCATION,
                ))

        for key in sorted(new_map, key=lambda k: (k[1], k[0])):
            if key not in current_map:
                new_keys.append(key)
                changes.append(BookingChange(
                    kind="NEW", station_code=key[0], window_ts=key[1],
                    proposal_id=new_map[key].proposal_id, previous_proposal_id=None,
                    reason="pair_baseline_closed_after_withdrawal",
                ))

        changes.sort(key=lambda c: (c.window_ts, c.station_code.upper(), c.kind, c.proposal_id or ""))
        preserved_keys = tuple(sorted(preserved_keys, key=lambda k: (k[1], k[0])))
        revoked_keys_t = tuple(sorted(revoked_keys, key=lambda k: (k[1], k[0])))
        orphan_keys_t = tuple(sorted(orphan_survivor_keys, key=lambda k: (k[1], k[0])))
        reallocated_t = tuple(sorted(reallocated_keys, key=lambda k: (k[1], k[0], k[2], k[3])))
        new_keys_t = tuple(sorted(new_keys, key=lambda k: (k[1], k[0])))
        affected_groups = tuple(sorted(replan_group_keys, key=lambda g: (g[1], g[0])))

        final_groups: dict[tuple[str, int], int] = defaultdict(int)
        for b in new_bookings:
            final_groups[b.group_key] += 1
        baseline_group_count_after = sum(
            1 for count in final_groups.values() if count >= pol.min_baseline_stations
        )
        orphan_group_count_after = sum(
            1 for count in final_groups.values() if 0 < count < pol.min_baseline_stations
        )
        retention = (len(preserved_keys) / len(current_list)) if current_list else 1.0

        audit_payload = {
            "station": station, "window_ts": window_ts, "reason": reason,
            "base_version": base_version, "withdrawn_keys": [list(k) for k in withdrawn_keys],
            "changes": [c.to_dict() for c in changes],
            "new_digest": plan.occupancy_digest,
        }
        reconcile_digest = hashlib.sha256(
            json.dumps(audit_payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()

        report = WithdrawalImpactReport(
            withdrawal_batch_id=batch_id, station_code=station, window_ts=window_ts,
            reason=reason, base_version=base_version, result_version="", adjudicated_ts=now_ts,
            changes=tuple(changes), preserved_keys=preserved_keys, revoked_keys=revoked_keys_t,
            released_orphan_keys=orphan_keys_t, reallocated_keys=reallocated_t,
            new_booking_keys=new_keys_t, affected_group_keys=affected_groups,
            orphan_group_count_before=len(orphan_group_keys),
            orphan_group_count_after=orphan_group_count_after,
            baseline_group_count_before=baseline_group_count_before,
            baseline_group_count_after=baseline_group_count_after,
            preserved_booking_count=len(preserved_keys),
            affected_booking_count=len(current_list) - len(preserved_keys),
            retention_rate=retention, occupancy_digest=plan.occupancy_digest,
            reconcile_digest=reconcile_digest,
        )
        return report, tuple(new_bookings), plan

    # ------------------------------------------------------------- reconciliation
    def reconcile_occupancy(self, version_id: str | None = None) -> OccupancyReconciliationReport:
        """Verify current occupancy against the active (or named) version snapshot and commit log."""
        active = self._vault.get_active_version()
        target = version_id or active.version_id
        if target != active.version_id:
            # Audit the snapshot state of a named version without changing the active pointer.
            snap = self._vault.get_snapshot(target)
            entries = list(snap.occupancy_entries)
            weights, bias, calibration = snap.weights, snap.bias, snap.calibration
            quarantine = snap.quarantine_entries
            snapshot_digest = snap.digest_hex
            commit_rec = self._vault.get_commit_for_result_version(target)
        else:
            snap = self._vault.get_snapshot(active.version_id)
            entries = self._vault.list_occupancy()
            weights, bias, calibration = active.weights, active.bias, active.calibration
            quarantine = self._vault.list_active_quarantine()
            snapshot_digest = snap.digest_hex
            commit_rec = self._vault.get_commit_for_result_version(active.version_id)

        key_counts: dict[tuple[str, int], int] = defaultdict(int)
        group_stations: dict[tuple[str, int], set[str]] = defaultdict(set)
        for entry in entries:
            key_counts[entry.occupancy_key] += 1
            group_stations[entry.baseline_group_key].add(entry.station_code.upper())

        duplicate_keys = tuple(
            (station, window, count)
            for (station, window), count in sorted(key_counts.items(), key=lambda kv: (kv[0][1], kv[0][0]))
            if count > 1
        )
        incomplete_groups = tuple(
            (proposal, window, len(stations))
            for (proposal, window), stations in sorted(group_stations.items(), key=lambda g: (g[0][1], g[0][0]))
            if len(stations) < self._policy.min_baseline_stations
        )
        orphan_keys = tuple(
            sorted(
                {
                    (e.station_code.upper(), int(e.window_ts))
                    for e in entries
                    if e.baseline_group_key in {g[:2] for g in incomplete_groups}
                },
                key=lambda k: (k[1], k[0]),
            )
        )
        recomputed = compute_state_digest(weights, bias, calibration, quarantine, entries)
        digest_matches = recomputed == snapshot_digest
        aligned = digest_matches and not duplicate_keys
        audit_digest = hashlib.sha256(
            json.dumps(
                {
                    "version_id": target, "booking_count": len(entries),
                    "duplicate_keys": list(duplicate_keys), "incomplete_groups": list(incomplete_groups),
                    "digest_matches": digest_matches, "commit_batch": commit_rec.batch_id if commit_rec else None,
                },
                sort_keys=True, separators=(",", ":"),
            ).encode("utf-8")
        ).hexdigest()
        return OccupancyReconciliationReport(
            version_id=target, booking_count=len(entries),
            unique_station_windows=len(key_counts), duplicate_keys=duplicate_keys,
            baseline_group_count=sum(1 for stations in group_stations.values()
                                    if len(stations) >= self._policy.min_baseline_stations),
            incomplete_groups=incomplete_groups, orphan_booking_keys=orphan_keys,
            snapshot_digest_hex=snapshot_digest, recomputed_digest_hex=recomputed,
            digest_matches_snapshot=digest_matches,
            commit_batch_id=commit_rec.batch_id if commit_rec is not None else None,
            commit_status=commit_rec.status if commit_rec is not None else None,
            aligned=bool(aligned), digest=audit_digest,
        )

    def list_bookings(
        self, *, station_code: str | None = None, proposal_id: str | None = None,
        window_ts: int | None = None,
    ) -> tuple[OccupancyBooking, ...]:
        return tuple(
            OccupancyBooking(
                proposal_id=e.proposal_id, station_code=e.station_code, window_ts=e.window_ts,
                priority_score=e.priority_score, science_merit_score=e.science_merit_score,
                batch_id=e.batch_id, version_id=e.version_id, source=e.source, created_ts=e.recorded_ts,
            )
            for e in self._vault.list_occupancy(
                station_code=station_code, proposal_id=proposal_id, window_ts=window_ts
            )
        )

    def rollback_to_version(self, target_version: str) -> OccupancyRollbackResult:
        """Roll back weights/quarantine/occupancy atomically and verify three-way alignment."""
        receipt: RollbackReceipt = self._vault.rollback_to_version(target_version)
        audit = self.reconcile_occupancy(receipt.restored_version)
        commit_rec = self._vault.get_commit_for_result_version(receipt.restored_version)
        return OccupancyRollbackResult(
            rollback_receipt=receipt, audit=audit,
            corresponding_commit_batch_id=commit_rec.batch_id if commit_rec is not None else None,
            aligned=bool(audit.aligned),
        )


# ---------------------------------------------------------------------------
# Deterministic narrative scenario used by CLI replay and the task's acceptance walkthrough.
# ---------------------------------------------------------------------------

def narrative_slot(
    proposal_id: str, station_code: str, window_ts: int, *, merit: float = 0.82,
    rfi_pct: float = 6.0,
) -> AntennaSlotCandidate:
    """Benign, telemetry-constant slot so adjudication is driven by pairing constraints."""
    return AntennaSlotCandidate(
        proposal_id=proposal_id, station_code=station_code, elevation_deg=55.0,
        uv_coverage_idx=0.80, pwv_mm=2.0, system_temp_k=135.0, slew_seconds=40.0,
        rfi_occupancy_pct=rfi_pct, science_merit_score=merit, station_weight=1.0,
        is_stowed_slot=False, window_ts=window_ts,
    )


def build_narrative_scenario(window_ts: int = 1760001800, other_window_ts: int = 1760003600) -> list[AntennaSlotCandidate]:
    """Construct the double-booking / orphan / re-pair / preservation story.

    P1 owns the ALMA+IRAM baseline at W; P2 demands the contested ALMA window paired with
    JCMT. P3 (NOEMA+LMT at W) and P4 (SPT+APEX at W2) are healthy arrangements that must
    survive the IRAM withdrawal unchanged.
    """
    p1, p2, p3, p4 = "VLBI-26B-101", "VLBI-26B-102", "VLBI-26B-103", "VLBI-26B-104"
    return [
        narrative_slot(p1, "ALMA", window_ts),
        narrative_slot(p1, "IRAM", window_ts),
        narrative_slot(p2, "ALMA", window_ts, merit=0.91),
        narrative_slot(p2, "JCMT", window_ts, merit=0.90),
        narrative_slot(p3, "NOEMA", window_ts, merit=0.74),
        narrative_slot(p3, "LMT", window_ts, merit=0.73),
        narrative_slot(p4, "SPT", other_window_ts, merit=0.88),
        narrative_slot(p4, "APEX", other_window_ts, merit=0.87),
    ]


def run_occupancy_narrative_replay() -> dict[str, Any]:
    """Execute the full task narrative and return a machine-checkable replay dictionary."""
    scenario = build_narrative_scenario()
    vault = ObsVaultStore(":memory:")
    service = SlotOccupancyService(vault)
    checks: dict[str, bool] = {}
    details: dict[str, Any] = {}
    try:
        whole = service.submit_window(
            batch_id="narrative-submit-whole", candidates=scenario,
            cutoff_ts=1760003600, submission_mode="whole_window",
        )
        keys_whole = whole.plan.booking_keys()
        details["whole_bookings"] = [b.to_dict() for b in whole.plan.bookings]
        details["whole_digest"] = whole.plan.occupancy_digest
        # The contested ALMA@W key must have exactly one owner (P1 by canonical tie).
        alma_w = [b for b in whole.plan.bookings if b.station_code == "ALMA" and b.window_ts == 1760001800]
        checks["unique_station_window_after_submit"] = len(alma_w) == 1 and alma_w[0].proposal_id == "VLBI-26B-101"
        checks["all_issued_groups_have_baseline"] = all(g.meets_baseline for g in whole.plan.groups)
        checks["p2_contested_group_rejected"] = any(
            r.proposal_id == "VLBI-26B-102" and r.reason == REASON_STATION_WINDOW_OCCUPIED
            for r in whole.plan.rejected
        )
        v1 = whole.commit_receipt.result_version if whole.commit_receipt else "v0001"

        # Station-sharded submission on an independent vault must match exactly.
        shards: dict[str, list[AntennaSlotCandidate]] = defaultdict(list)
        for slot in scenario:
            shards[slot.station_code].append(slot)
        shard_vault = ObsVaultStore(":memory:")
        shard_service = SlotOccupancyService(shard_vault)
        try:
            sharded = shard_service.submit_station_shards(
                batch_id="narrative-submit-shards", shards=dict(shards), cutoff_ts=1760003600,
            )
            keys_shard = sharded.plan.booking_keys()
            identity_whole = sorted(
                (b.proposal_id, b.station_code.upper(), int(b.window_ts),
                 round(b.priority_score, 12), b.source)
                for b in whole.plan.bookings
            )
            identity_shard = sorted(
                (b.proposal_id, b.station_code.upper(), int(b.window_ts),
                 round(b.priority_score, 12), b.source)
                for b in sharded.plan.bookings
            )
            rejected_whole = sorted((r.proposal_id, r.station_code.upper(), int(r.window_ts), r.reason,
                                     r.owner_proposal_id) for r in whole.plan.rejected)
            rejected_shard = sorted((r.proposal_id, r.station_code.upper(), int(r.window_ts), r.reason,
                                     r.owner_proposal_id) for r in sharded.plan.rejected)
            checks["station_sharded_matches_whole"] = (
                sharded.plan.occupancy_digest == whole.plan.occupancy_digest
                and keys_shard == keys_whole
                and identity_shard == identity_whole
                and rejected_shard == rejected_whole
            )
        finally:
            shard_service.close()
            shard_vault.close()

        # Concurrent reservations of the same station-window on an isolated ledger:
        # exactly one wins; all others receive an occupancy conflict.
        import threading
        conc_vault = ObsVaultStore(":memory:")
        conc_service = SlotOccupancyService(conc_vault)
        outcomes: list[str] = []
        errors: list[OccupancyConflictError] = []
        barrier = threading.Barrier(8)

        def worker(idx: int) -> None:
            barrier.wait()
            try:
                conc_service.book(
                    proposal_id=f"VLBI-CONC-{idx % 3:03d}", station_code="JCMT",
                    window_ts=1760009999, batch_id=f"conc-book-{idx}",
                )
                outcomes.append("ok")
            except OccupancyConflictError as exc:
                errors.append(exc)
                outcomes.append("conflict")

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        conc_rows = conc_service.list_bookings(station_code="JCMT", window_ts=1760009999)
        checks["concurrent_double_booking_prevented"] = (
            outcomes.count("ok") == 1 and len(errors) == 7 and len(conc_rows) == 1
        )
        conc_service.close()
        conc_vault.close()

        # Withdraw IRAM (P1's paired station) at W: ALMA orphan must yield to P2 pair.
        withdrawal = service.withdraw_station(
            "IRAM", window_ts=1760001800, reason="station_maintenance_withdrawal",
            batch_id="narrative-withdraw-iram", candidates=scenario, cutoff_ts=1760003600,
        )
        report = withdrawal.report
        details["withdrawal"] = report.to_dict()
        realloc = {(s, w): (old, new) for s, w, old, new in report.reallocated_keys}
        checks["orphan_alma_reallocated_to_pair_capable_p2"] = (
            ("ALMA", 1760001800) in realloc
            and realloc[("ALMA", 1760001800)] == ("VLBI-26B-101", "VLBI-26B-102")
        )
        preserved = set(report.preserved_keys)
        checks["healthy_arrangements_preserved"] = {
            ("NOEMA", 1760001800), ("LMT", 1760001800),
            ("SPT", 1760003600), ("APEX", 1760003600),
        }.issubset(preserved)
        checks["withdrawn_station_revoked"] = ("IRAM", 1760001800) in set(report.revoked_keys)
        checks["impact_scope_adjudicated"] = any(
            p == "VLBI-26B-102" and w == 1760001800 for p, w in report.affected_group_keys
        )
        checks["post_withdrawal_no_incomplete_groups"] = (
            withdrawal.audit is not None and not withdrawal.audit.incomplete_groups and withdrawal.audit.aligned
        )
        v2 = withdrawal.commit_receipt.result_version if withdrawal.commit_receipt else "v0002"

        # Rollback to the pre-withdrawal version: schedule + occupancy + reconcile align.
        rollback = service.rollback_to_version(v1)
        details["rollback"] = rollback.to_dict()
        restored_bookings = service.list_bookings()
        restored_keys = {b.occupancy_key for b in restored_bookings}
        # Rollback restores the v1 snapshot occupancy: the original six narrative bookings.
        # (The direct concurrency reservation at JCMT@9999 was superseded by the withdrawal
        #  version's full-state replacement and is not part of the v1 snapshot.)
        checks["rollback_restores_occupancy"] = restored_keys == set(keys_whole)
        checks["rollback_three_way_aligned"] = rollback.aligned and rollback.audit.digest_matches_snapshot
        checks["rollback_reconcile_batch_corresponds"] = (
            rollback.corresponding_commit_batch_id == "narrative-submit-whole"
        )
        active_after_rb = vault.get_active_version().version_id
        checks["rollback_active_version_restored"] = active_after_rb == v1

        # Idempotent withdrawal replay must not mutate state twice.
        replay_withdrawal = service.withdraw_station(
            "IRAM", window_ts=1760001800, batch_id="narrative-withdraw-iram",
            candidates=scenario, cutoff_ts=1760003600,
        )
        checks["withdrawal_idempotent_replay"] = replay_withdrawal.idempotent_replay
    finally:
        service.close()
        vault.close()

    passed = all(checks.values())
    return {"passed": passed, "checks": checks, "details": details}


def run_occupancy_budget_bench(
    *, total_items: int = 600, seed: int = 202611, cutoff_ts: int = 1760003600,
    tsys_offset: float = 1e8, slew_offset: float = 1e7,
    policy: OccupancyPolicy | None = None,
) -> OccupancyBudgetReport:
    """Large-offset occupancy parity + adjudication bench with tracemalloc peak budget."""
    # Imported lazily: array_bench sits one layer below the occupancy bench helper.
    from vlbi_slot_ranker.array_bench.service import generate_vlbi_schedule_window

    pol = policy or OccupancyPolicy()
    candidates = generate_vlbi_schedule_window(
        count=total_items, seed=seed, cutoff_ts=cutoff_ts,
        tsys_offset=tsys_offset, slew_offset=slew_offset,
        include_stowed=True, include_future=True, include_rfi_burst=True, include_sentinels=True,
    )

    was_tracing = tracemalloc.is_tracing()
    if not was_tracing:
        tracemalloc.start()
    else:
        tracemalloc.reset_peak()
    start = time.perf_counter()

    vault = ObsVaultStore(":memory:")
    service = SlotOccupancyService(vault, policy=pol)
    shard_vault = ObsVaultStore(":memory:")
    shard_service = SlotOccupancyService(shard_vault, policy=pol)
    reallocated = 0
    parity_ok = False
    whole_count = shard_count = 0
    try:
        whole = service.submit_window(
            batch_id=f"occ-bench-whole-{total_items}", candidates=candidates,
            cutoff_ts=cutoff_ts, submission_mode="whole_window",
        )
        whole_count = len(whole.plan.bookings)

        shards: dict[str, list[AntennaSlotCandidate]] = defaultdict(list)
        for slot in candidates:
            shards[slot.station_code].append(slot)
        sharded = shard_service.submit_station_shards(
            batch_id=f"occ-bench-shard-{total_items}", shards=dict(shards), cutoff_ts=cutoff_ts,
        )
        shard_count = len(sharded.plan.bookings)
        parity_ok = (
            whole.plan.occupancy_digest == sharded.plan.occupancy_digest
            and whole.plan.booking_keys() == sharded.plan.booking_keys()
        )

        # Exercise one withdrawal adjudication over a station present in the plan.
        if whole.plan.bookings:
            target = whole.plan.bookings[0]
            groups = defaultdict(list)
            for b in whole.plan.bookings:
                groups[b.group_key].append(b)
            multi = next((members for members in groups.values() if len(members) >= 2), None)
            if multi is not None:
                victim = sorted(multi, key=lambda b: b.station_code)[0]
                withdrawal = service.withdraw_station(
                    victim.station_code, window_ts=victim.window_ts,
                    batch_id=f"occ-bench-withdraw-{total_items}", candidates=candidates,
                    cutoff_ts=cutoff_ts,
                )
                reallocated = len(withdrawal.report.reallocated_keys)

        # Large-offset narrative walkthrough on an isolated ledger: the exact
        # double-booking/withdrawal/re-pair story with 1e8 Tsys and 1e7 slew biases must
        # keep the same deterministic outcome and stay inside the inherited budgets.
        from dataclasses import replace as _replace
        narrative = build_narrative_scenario()
        narrative_large = [
            _replace(slot, system_temp_k=1e8 + float(slot.system_temp_k),
                    slew_seconds=1e7 + float(slot.slew_seconds))
            for slot in narrative
        ]
        narr_vault = ObsVaultStore(":memory:")
        narr_service = SlotOccupancyService(narr_vault, policy=pol)
        try:
            large_submit = narr_service.submit_window(
                batch_id=f"occ-bench-large-offset-narrative-{total_items}",
                candidates=narrative_large, cutoff_ts=1760003600,
                submission_mode="whole_window",
            )
            large_withdrawal = narr_service.withdraw_station(
                "IRAM", window_ts=1760001800,
                batch_id=f"occ-bench-large-offset-withdraw-{total_items}",
                candidates=narrative_large, cutoff_ts=1760003600,
            )
            large_reallocated = len(large_withdrawal.report.reallocated_keys)

            large_shards: dict[str, list[AntennaSlotCandidate]] = defaultdict(list)
            for slot in narrative_large:
                large_shards[slot.station_code].append(slot)
            large_sharded = narr_service.submit_station_shards(
                batch_id=f"occ-bench-large-offset-shards-{total_items}",
                shards=dict(large_shards), cutoff_ts=1760003600, commit=False,
            )
            large_parity = (
                large_sharded.plan.occupancy_digest == large_submit.plan.occupancy_digest
                and large_sharded.plan.booking_keys() == large_submit.plan.booking_keys()
            )
        finally:
            narr_service.close()
            narr_vault.close()

        reallocated = max(reallocated, large_reallocated)
        parity_ok = parity_ok and large_reallocated == 1 and large_parity
    finally:
        elapsed_sec = max(time.perf_counter() - start, 1e-9)
        current_bytes, peak_bytes = tracemalloc.get_traced_memory()
        service.close()
        shard_service.close()
        vault.close()
        shard_vault.close()
        if not was_tracing:
            tracemalloc.stop()

    elapsed_ms = elapsed_sec * 1000.0
    peak_kib = peak_bytes / 1024.0
    current_kib = current_bytes / 1024.0
    within_time = elapsed_ms <= pol.elapsed_budget_ms
    within_memory = peak_kib <= pol.memory_limit_kib
    return OccupancyBudgetReport(
        total_items=total_items, elapsed_ms=elapsed_ms, peak_memory_kib=peak_kib,
        current_memory_kib=current_kib, whole_window_bookings=whole_count,
        station_sharded_bookings=shard_count, parity_ok=parity_ok,
        withdrawal_reallocated=reallocated, elapsed_budget_ms=pol.elapsed_budget_ms,
        memory_limit_kib=pol.memory_limit_kib, within_time_budget=within_time,
        within_memory_budget=within_memory, within_budget=within_time and within_memory and parity_ok,
    )


# Common reference-implementation aliases.
OccupancyService = SlotOccupancyService
OccupancyScheduler = SlotOccupancyService
StationOccupancyScheduler = SlotOccupancyService
OccupancyArbiter = SlotOccupancyService
OccupancyAdjudicator = SlotOccupancyService
SlotOccupancyArbiter = SlotOccupancyService
SlotOccupancyCoordinator = SlotOccupancyService
OccupancyCoordinator = SlotOccupancyService
OccupancyLedger = SlotOccupancyService
BookingScheduler = SlotOccupancyService
StationWindowScheduler = SlotOccupancyService


class OccupancyPlanner:
    """Thin namespace wrapper around the pure canonical :func:`plan_occupancy`."""

    @staticmethod
    def plan(
        demands: Sequence[DemandAtom],
        policy: OccupancyPolicy | None = None,
        **kwargs: Any,
    ) -> OccupancyPlan:
        return plan_occupancy(demands, policy, **kwargs)

    @staticmethod
    def __call__(
        demands: Sequence[DemandAtom], policy: OccupancyPolicy | None = None, **kwargs: Any,
    ) -> OccupancyPlan:
        return plan_occupancy(demands, policy, **kwargs)


plan_window_occupancy = plan_occupancy
allocate_occupancy = plan_occupancy
plan_baseline_pairs = plan_occupancy
adjudicate_occupancy = SlotOccupancyService.withdraw_station
