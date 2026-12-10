"""Tests for station-window occupancy uniqueness, withdrawal adjudication, rollback consistency,
whole-window vs station-sharded parity, and large-offset time/memory budgets.

These tests encode the acceptance narrative:
* the same station observation window can never be issued to two proposals concurrently;
* after a paired station withdraws, baseline-incomplete station-time is yielded to
  pair-capable proposals while healthy issued arrangements are preserved;
* rollback restores schedule (occupancy), occupancy rows, and the corresponding reconcile
  record as one version-aligned bundle;
* per-station and whole-window submission produce identical plans/digests;
* large-offset samples stay inside the inherited production time/memory budgets.
"""

from __future__ import annotations

import json
import tempfile
import threading
import unittest
from collections import defaultdict
from pathlib import Path

from vlbi_slot_ranker import (
    OccupancyConflictError as TopLevelOccupancyConflictError,
    SlotOccupancyService as TopLevelSlotOccupancyService,
    run_occupancy_budget_bench,
    run_occupancy_narrative_replay,
)
from vlbi_slot_ranker.array_bench import generate_vlbi_schedule_window
from vlbi_slot_ranker.dish_ingest import AntennaSlotCandidate
from vlbi_slot_ranker.http_api import VlbiApiApplication
from vlbi_slot_ranker.obs_vault import OccupancyEntry, ObsVaultStore
from vlbi_slot_ranker.slot_occupancy import (
    OccupancyConflictError,
    OccupancyPlan,
    OccupancyPolicy,
    SlotOccupancyService,
    build_narrative_scenario,
    plan_occupancy,
)
from vlbi_slot_ranker.slot_occupancy.contracts import DemandAtom
from vlbi_slot_ranker.slot_occupancy.service import (
    run_occupancy_budget_bench as bench_direct,
)
from vlbi_slot_ranker.slot_reconcile import SlotReconcileCoordinator

W = 1760001800
W2 = 1760003600
CUTOFF = 1760003600


def slot(proposal: str, station: str, ts: int = W, *, merit: float = 0.8, rfi: float = 5.0,
         tsys: float = 135.0, slew: float = 40.0, elev: float = 55.0, uv: float = 0.8,
         pwv: float = 2.0) -> AntennaSlotCandidate:
    return AntennaSlotCandidate(
        proposal_id=proposal, station_code=station, elevation_deg=elev, uv_coverage_idx=uv,
        pwv_mm=pwv, system_temp_k=tsys, slew_seconds=slew, rfi_occupancy_pct=rfi,
        science_merit_score=merit, station_weight=1.0, is_stowed_slot=False, window_ts=ts,
    )


def narrative() -> list[AntennaSlotCandidate]:
    return build_narrative_scenario(window_ts=W, other_window_ts=W2)


class TestPureOccupancyPlanner(unittest.TestCase):
    def test_contested_station_window_has_single_owner_and_every_group_closes_baseline(self) -> None:
        # Constant telemetry -> identical ranker priorities; the canonical tie-break
        # (proposal_id) deterministically awards the contested ALMA window to P1. The key
        # invariant under test is uniqueness of the station-window owner and baseline closure.
        candidates = [
            slot("P1", "ALMA"), slot("P1", "IRAM"),
            slot("P2", "ALMA"), slot("P2", "JCMT"),
            slot("P3", "NOEMA"), slot("P3", "LMT"),
        ]
        service = SlotOccupancyService(ObsVaultStore(":memory:"))
        try:
            result = service.submit_window(batch_id="pure-1", candidates=candidates, commit=False)
        finally:
            service.close()
        plan = result.plan
        owners: dict[tuple[str, int], str] = {}
        for booking in plan.bookings:
            key = booking.occupancy_key
            self.assertNotIn(key, owners, f"duplicate occupancy {key}")
            owners[key] = booking.proposal_id
        self.assertEqual(owners[("ALMA", W)], "P1")
        self.assertTrue(all(g.meets_baseline for g in plan.groups))
        self.assertEqual(plan.unique_station_windows, len(plan.bookings))
        self.assertEqual(len([b for b in plan.bookings if b.station_code == "ALMA"]), 1)

    def test_canonical_tie_break_is_deterministic_and_order_invariant(self) -> None:
        candidates = [
            slot("P1", "ALMA"), slot("P1", "IRAM"),
            slot("P2", "ALMA"), slot("P2", "JCMT"),
            slot("P3", "NOEMA"), slot("P3", "LMT"),
        ]
        demands_a = SlotOccupancyService(ObsVaultStore(":memory:"))._build_demands(candidates, None)[0]
        shuffled = list(reversed(candidates))
        demands_b = SlotOccupancyService(ObsVaultStore(":memory:"))._build_demands(shuffled, None)[0]
        plan_a = plan_occupancy(demands_a, OccupancyPolicy(), batch_id="a")
        plan_b = plan_occupancy(list(reversed(demands_b)), OccupancyPolicy(), batch_id="b")
        self.assertEqual(plan_a.occupancy_digest, plan_b.occupancy_digest)
        self.assertEqual(plan_a.booking_keys(), plan_b.booking_keys())
        # Constant telemetry => all priorities tie => canonical proposal order wins ALMA for P1.
        alma = [b for b in plan_a.bookings if b.station_code == "ALMA" and b.window_ts == W]
        self.assertEqual(len(alma), 1)
        self.assertEqual(alma[0].proposal_id, "P1")

    def test_groups_without_enough_stations_are_rejected_not_booked_as_orphans(self) -> None:
        demands = [
            DemandAtom("LONELY", "ALMA", W, 0.9, 0.9),
            DemandAtom("PAIR", "IRAM", W, 0.8, 0.8),
        ]
        plan = plan_occupancy(demands, OccupancyPolicy(min_baseline_stations=2))
        self.assertEqual(plan.bookings, ())
        reasons = {(r.proposal_id, r.reason) for r in plan.rejected}
        self.assertIn(("LONELY", "baseline_stations_insufficient"), reasons)
        self.assertIn(("PAIR", "baseline_stations_insufficient"), reasons)

    def test_min_baseline_of_three_requires_three_distinct_stations(self) -> None:
        demands = [
            DemandAtom("TRIPLE", "ALMA", W, 1.0), DemandAtom("TRIPLE", "IRAM", W, 1.0),
            DemandAtom("TRIPLE", "JCMT", W, 1.0),
            DemandAtom("PAIR", "NOEMA", W, 1.0), DemandAtom("PAIR", "LMT", W, 1.0),
        ]
        plan = plan_occupancy(demands, OccupancyPolicy(min_baseline_stations=3))
        owners = {(b.proposal_id, b.station_code) for b in plan.bookings}
        self.assertIn(("TRIPLE", "ALMA"), owners)
        self.assertNotIn("PAIR", {p for p, _ in owners})

    def test_large_offset_telemetry_does_not_change_pairing_decision(self) -> None:
        base = narrative()
        large = [
            AntennaSlotCandidate(
                c.proposal_id, c.station_code, c.elevation_deg, c.uv_coverage_idx, c.pwv_mm,
                1e8 + c.system_temp_k, 1e7 + c.slew_seconds, c.rfi_occupancy_pct,
                c.science_merit_score, c.station_weight, c.is_stowed_slot, c.window_ts,
            )
            for c in base
        ]
        vault_a = ObsVaultStore(":memory:")
        vault_b = ObsVaultStore(":memory:")
        try:
            svc_a = SlotOccupancyService(vault_a)
            svc_b = SlotOccupancyService(vault_b)
            pa = svc_a.submit_window(batch_id="off0", candidates=base, cutoff_ts=CUTOFF, commit=False).plan
            pb = svc_b.submit_window(batch_id="off1", candidates=large, cutoff_ts=CUTOFF, commit=False).plan
            self.assertEqual(pa.occupancy_digest, pb.occupancy_digest)
            self.assertEqual(pa.booking_keys(), pb.booking_keys())
        finally:
            vault_a.close()
            vault_b.close()


class TestWholeVsStationShardedParity(unittest.TestCase):
    def test_station_shards_match_whole_window_exactly(self) -> None:
        candidates = generate_vlbi_schedule_window(
            count=96, seed=777, cutoff_ts=CUTOFF, tsys_offset=1e8, slew_offset=1e7,
        )
        vault_w = ObsVaultStore(":memory:")
        vault_s = ObsVaultStore(":memory:")
        try:
            whole = SlotOccupancyService(vault_w).submit_window(
                batch_id="parity-whole", candidates=candidates, cutoff_ts=CUTOFF,
                submission_mode="whole_window",
            )
            shards: dict[str, list[AntennaSlotCandidate]] = defaultdict(list)
            for c in candidates:
                shards[c.station_code].append(c)
            sharded = SlotOccupancyService(vault_s).submit_station_shards(
                batch_id="parity-shards", shards=dict(shards), cutoff_ts=CUTOFF,
            )
            self.assertEqual(whole.plan.occupancy_digest, sharded.plan.occupancy_digest)
            self.assertEqual(whole.plan.booking_keys(), sharded.plan.booking_keys())
            self.assertEqual(
                sorted((b.proposal_id, b.station_code, b.window_ts) for b in whole.plan.bookings),
                sorted((b.proposal_id, b.station_code, b.window_ts) for b in sharded.plan.bookings),
            )
        finally:
            vault_w.close()
            vault_s.close()

    def test_narrative_replay_report_is_fully_green(self) -> None:
        report = run_occupancy_narrative_replay()
        self.assertTrue(report["passed"], msg=json.dumps(report["checks"], ensure_ascii=False))
        self.assertTrue(all(report["checks"].values()))


class TestWithdrawalAdjudicationAndRollback(unittest.TestCase):
    def setUp(self) -> None:
        self.vault = ObsVaultStore(":memory:")
        self.service = SlotOccupancyService(self.vault)
        self.scenario = narrative()
        self.submit = self.service.submit_window(
            batch_id="test-submit", candidates=self.scenario, cutoff_ts=CUTOFF,
        )
        self.v1 = self.submit.commit_receipt.result_version

    def tearDown(self) -> None:
        self.service.close()
        self.vault.close()

    def test_initial_plan_is_conflict_free_and_pairs_baselines(self) -> None:
        plan = self.submit.plan
        self.assertEqual(len(plan.bookings), 6)
        keys = [b.occupancy_key for b in plan.bookings]
        self.assertEqual(len(keys), len(set(keys)))
        self.assertTrue(all(g.meets_baseline for g in plan.groups))
        alma = [b for b in plan.bookings if b.station_code == "ALMA" and b.window_ts == W]
        self.assertEqual(len(alma), 1)
        self.assertEqual(alma[0].proposal_id, "VLBI-26B-101")
        # P2's contested ALMA demand is recorded as occupied rejection.
        self.assertTrue(any(
            r.proposal_id == "VLBI-26B-102" and r.reason == "station_window_occupied"
            for r in plan.rejected
        ))
        self.assertEqual(self.vault.get_active_version().version_id, "v0001")

    def test_withdrawal_yields_orphan_to_pair_capable_proposal_and_preserves_others(self) -> None:
        result = self.service.withdraw_station(
            "IRAM", window_ts=W, batch_id="test-withdraw", candidates=self.scenario, cutoff_ts=CUTOFF,
        )
        report = result.report
        self.assertEqual(report.base_version, self.v1)
        self.assertEqual(report.result_version, "v0002")

        realloc = {(s, w): (old, new) for s, w, old, new in report.reallocated_keys}
        self.assertEqual(
            realloc[("ALMA", W)], ("VLBI-26B-101", "VLBI-26B-102"),
        )
        self.assertIn(("IRAM", W), set(report.revoked_keys))
        self.assertIn(("ALMA", W), set(report.released_orphan_keys))
        self.assertIn(("JCMT", W), set(report.new_booking_keys))
        # Healthy issued arrangements outside the blast radius are untouched.
        self.assertEqual(
            set(report.preserved_keys),
            {("NOEMA", W), ("LMT", W), ("SPT", W2), ("APEX", W2)},
        )
        self.assertGreaterEqual(report.retention_rate, 4 / 6)
        self.assertIn(("VLBI-26B-102", W), report.affected_group_keys)
        # Final ledger has no incomplete baseline groups and is digest-aligned.
        self.assertIsNotNone(result.audit)
        assert result.audit is not None
        self.assertTrue(result.audit.aligned)
        self.assertEqual(result.audit.incomplete_groups, ())
        # Persisted occupancy reflects the adjudicated schedule.
        persisted = {(e.proposal_id, e.station_code, e.window_ts) for e in self.vault.list_occupancy()}
        self.assertIn(("VLBI-26B-102", "ALMA", W), persisted)
        self.assertIn(("VLBI-26B-102", "JCMT", W), persisted)
        self.assertNotIn(("VLBI-26B-101", "IRAM", W), persisted)

    def test_withdrawal_is_idempotent(self) -> None:
        kwargs = dict(station_code="IRAM", window_ts=W, batch_id="idem-withdraw",
                      candidates=self.scenario, cutoff_ts=CUTOFF)
        first = self.service.withdraw_station(**kwargs)
        self.assertFalse(first.idempotent_replay)
        second = self.service.withdraw_station(**kwargs)
        self.assertTrue(second.idempotent_replay)
        self.assertEqual(self.vault.get_active_version().version_id, first.report.result_version)

    def test_rollback_restores_schedule_occupancy_and_reconcile_together(self) -> None:
        self.service.withdraw_station(
            "IRAM", window_ts=W, batch_id="rollback-withdraw",
            candidates=self.scenario, cutoff_ts=CUTOFF,
        )
        self.assertEqual(self.vault.get_active_version().version_id, "v0002")

        bundle = self.service.rollback_to_version(self.v1)
        self.assertTrue(bundle.aligned)
        self.assertEqual(bundle.rollback_receipt.restored_version, "v0001")
        self.assertEqual(bundle.corresponding_commit_batch_id, "test-submit")
        restored = self.service.list_bookings()
        self.assertEqual(
            {b.occupancy_key for b in restored}, set(self.submit.plan.booking_keys()),
        )
        # The restored reconciliation summary is the original submission's occupancy plan.
        commit = self.vault.get_commit_for_result_version("v0001")
        self.assertIsNotNone(commit)
        assert commit is not None
        self.assertEqual(commit.batch_id, "test-submit")
        self.assertEqual(commit.reconcile_summary["kind"], "occupancy_window")
        self.assertTrue(bundle.audit.digest_matches_snapshot)
        self.assertEqual(self.vault.get_active_version().version_id, self.v1)

    def test_ranking_pipeline_commit_shares_ledger_without_wiping_occupancy(self) -> None:
        coordinator = SlotReconcileCoordinator(self.vault)
        ranking_slots = generate_vlbi_schedule_window(count=24, seed=1113, cutoff_ts=CUTOFF)
        ranking_result = coordinator.process_schedule_batch(
            batch_id="shared-ranking-batch", candidates=ranking_slots,
            cutoff_ts=CUTOFF, micro_batch_size=6, top_k=5, commit=True,
        )
        self.assertEqual(ranking_result.commit_receipt.status, "COMMITTED")
        # Occupancy from the earlier submission survives the ranking-only version commit.
        occupancy_after = self.vault.list_occupancy()
        self.assertEqual(len(occupancy_after), 6)
        audit = self.service.reconcile_occupancy()
        self.assertTrue(audit.aligned, msg=str(audit.to_dict()))
        # Rolling back to the occupancy version restores its snapshot bundle.
        bundle = self.service.rollback_to_version(self.v1)
        self.assertTrue(bundle.aligned)
        self.assertEqual(len(self.vault.list_occupancy()), 6)


class TestConcurrentOccupancyUniqueness(unittest.TestCase):
    def test_concurrent_reservations_of_same_station_window_have_one_winner(self) -> None:
        vault = ObsVaultStore(":memory:")
        service = SlotOccupancyService(vault)
        barrier = threading.Barrier(16)
        successes: list[str] = []
        conflicts: list[OccupancyConflictError] = []
        lock = threading.Lock()

        def worker(idx: int) -> None:
            barrier.wait()
            try:
                booking = service.book(
                    proposal_id=f"PROP-{idx % 4:02d}", station_code="ALMA",
                    window_ts=W, batch_id=f"conc-{idx:02d}",
                )
                with lock:
                    successes.append(booking.proposal_id)
            except OccupancyConflictError as exc:
                with lock:
                    conflicts.append(exc)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(16)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=10)
        self.assertEqual(len(successes), 1, msg=f"successes={successes}")
        self.assertEqual(len(conflicts), 15)
        rows = vault.list_occupancy(station_code="ALMA", window_ts=W)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0].proposal_id, successes[0])
        service.close()
        vault.close()

    def test_book_many_reports_conflicts_without_partial_ambiguity(self) -> None:
        vault = ObsVaultStore(":memory:")
        service = SlotOccupancyService(vault)
        try:
            ok, conflicted = service.book_many([
                {"proposal_id": "A", "station_code": "JCMT", "window_ts": 1000},
                {"proposal_id": "B", "station_code": "JCMT", "window_ts": 1000},
                {"proposal_id": "C", "station_code": "IRAM", "window_ts": 1000},
            ])
            self.assertEqual(len(ok), 2)
            self.assertEqual(len(conflicted), 1)
            self.assertEqual(conflicted[0].existing_proposal, "A")
            self.assertEqual(len(vault.list_occupancy()), 2)
        finally:
            service.close()
            vault.close()

    def test_concurrent_window_submissions_never_leave_duplicate_occupancy(self) -> None:
        vault = ObsVaultStore(":memory:")
        service = SlotOccupancyService(vault)
        base = narrative()
        errors: list[Exception] = []
        lock = threading.Lock()

        def worker(idx: int) -> None:
            try:
                service.submit_window(
                    batch_id=f"concurrent-window-{idx:02d}", candidates=base,
                    cutoff_ts=CUTOFF, expected_version=None, commit=True,
                )
            except Exception as exc:  # optimistic lock contention is expected under races
                with lock:
                    errors.append(exc)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(6)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=20)
        rows = vault.list_occupancy()
        keys = [(r.station_code, r.window_ts) for r in rows]
        self.assertEqual(len(keys), len(set(keys)))
        self.assertGreaterEqual(len(vault.list_versions()), 2)
        service.close()
        vault.close()


class TestOccupancyHttpApi(unittest.TestCase):
    def setUp(self) -> None:
        self.vault = ObsVaultStore(":memory:")
        self.app = VlbiApiApplication(self.vault)
        self.slots = [c.to_dict() for c in narrative()]

    def tearDown(self) -> None:
        self.vault.close()

    def test_routes_registered(self) -> None:
        _status, body = self.app.dispatch("GET", "/routes")
        paths = {r["path"] for r in body["routes"]}
        for expected in (
            "/api/vlbi/occupancy", "/api/vlbi/occupancy/submit",
            "/api/vlbi/occupancy/book", "/api/vlbi/occupancy/withdraw",
            "/api/vlbi/occupancy/rollback", "/api/vlbi/occupancy/reconcile",
            "/api/vlbi/occupancy/events", "/api/vlbi/station-withdraw",
        ):
            self.assertIn(expected, paths)

    def test_submit_list_book_conflict_withdraw_rollback_reconcile_over_http(self) -> None:
        status, body = self.app.dispatch("POST", "/api/vlbi/occupancy", body={
            "batch_id": "http-occ-1", "slots": self.slots, "cutoff_ts": CUTOFF,
        })
        self.assertEqual(status, 200, msg=body)
        self.assertEqual(body["plan"]["booking_count"], 6)
        self.assertEqual(body["commit"]["result_version"], "v0001")
        digest_whole = body["plan"]["occupancy_digest"]

        # Station-sharded submission through the same endpoint with execution_mode.
        status, shard_body = self.app.dispatch("POST", "/api/vlbi/occupancy", body={
            "batch_id": "http-occ-shard", "slots": self.slots, "cutoff_ts": CUTOFF,
            "execution_mode": "station_sharded",
        })
        self.assertEqual(status, 200, msg=shard_body)
        self.assertEqual(shard_body["plan"]["occupancy_digest"], digest_whole)

        status, listing = self.app.dispatch("GET", "/api/vlbi/occupancy")
        self.assertEqual(status, 200)
        self.assertEqual(listing["booking_count"], 6)

        status, booked = self.app.dispatch("POST", "/api/vlbi/occupancy/book", body={
            "proposal_id": "X1", "station_code": "JCMT", "window_ts": 999001,
        })
        self.assertEqual(status, 200, msg=booked)
        status, conflict = self.app.dispatch("POST", "/api/vlbi/occupancy/book", body={
            "proposal_id": "X2", "station_code": "JCMT", "window_ts": 999001,
        })
        self.assertEqual(status, 409)
        self.assertEqual(conflict["error"], "occupancy_conflict")
        self.assertEqual(conflict["existing_proposal"], "X1")

        status, wd = self.app.dispatch("POST", "/api/vlbi/occupancy/withdraw", body={
            "station_code": "IRAM", "window_ts": W, "batch_id": "http-wd",
            "candidates": self.slots, "cutoff_ts": CUTOFF,
        })
        self.assertEqual(status, 200, msg=wd)
        self.assertEqual(
            wd["impact"]["reallocated_keys"],
            [["ALMA", W, "VLBI-26B-101", "VLBI-26B-102"]],
        )
        self.assertTrue(wd["reconciliation"]["aligned"])

        # Generic rollback endpoint restores occupancy too; default reconcile follows active version.
        status, rb = self.app.dispatch("POST", "/api/vlbi/rollback", body={"target_version": "v0001"})
        self.assertEqual(status, 200, msg=rb)
        self.assertEqual(rb["rollback"]["restored_occupancy_count"], 6)

        status, occ = self.app.dispatch("GET", "/api/vlbi/occupancy")
        self.assertEqual(status, 200)
        self.assertEqual(occ["booking_count"], 6)

        status, rec = self.app.dispatch("GET", "/api/vlbi/reconcile")
        self.assertEqual(status, 200)
        self.assertEqual(rec["result_version"], "v0001")
        self.assertEqual(rec["batch_id"], "http-occ-1")
        self.assertEqual(rec["reconcile"]["kind"], "occupancy_window")

        status, audit = self.app.dispatch("GET", "/api/vlbi/occupancy/reconcile")
        self.assertEqual(status, 200)
        self.assertTrue(audit["aligned"])

        status, events = self.app.dispatch("GET", "/api/vlbi/occupancy/events?batch_id=http-wd")
        self.assertEqual(status, 200)
        self.assertTrue(any(e["event_type"] == "PLAN_COMMIT" for e in events["events"]))

    def test_occupancy_rollback_endpoint_returns_bundle(self) -> None:
        self.app.dispatch("POST", "/api/vlbi/occupancy", body={
            "batch_id": "http-rb", "slots": self.slots, "cutoff_ts": CUTOFF,
        })
        self.app.dispatch("POST", "/api/vlbi/occupancy/withdraw", body={
            "station_code": "IRAM", "window_ts": W, "batch_id": "http-rb-wd",
            "candidates": self.slots, "cutoff_ts": CUTOFF,
        })
        status, bundle = self.app.dispatch("POST", "/api/vlbi/occupancy/rollback",
                                           body={"target_version": "v0001"})
        self.assertEqual(status, 200, msg=bundle)
        self.assertTrue(bundle["aligned"])
        self.assertEqual(bundle["corresponding_commit_batch_id"], "http-rb")

    def test_validation_errors(self) -> None:
        status, body = self.app.dispatch("POST", "/api/vlbi/occupancy", body={"batch_id": ""})
        self.assertEqual(status, 400)
        status, body = self.app.dispatch("POST", "/api/vlbi/occupancy", body={
            "batch_id": "x", "slots": [],
        })
        self.assertEqual(status, 400)
        status, body = self.app.dispatch("POST", "/api/vlbi/occupancy/withdraw", body={})
        self.assertEqual(status, 400)
        status, body = self.app.dispatch("POST", "/api/vlbi/occupancy/rollback", body={})
        self.assertEqual(status, 400)
        status, body = self.app.dispatch("POST", "/api/vlbi/occupancy/rollback",
                                         body={"target_version": "v9999"})
        self.assertEqual(status, 404)


class TestFileBackedOccupancyPersistence(unittest.TestCase):
    def test_occupancy_and_rollback_survive_reopen(self) -> None:
        scenario = narrative()
        with tempfile.TemporaryDirectory() as tmpdir:
            db = Path(tmpdir) / "occ.sqlite3"
            vault1 = ObsVaultStore(db)
            svc1 = SlotOccupancyService(vault1)
            result = svc1.submit_window(batch_id="file-submit", candidates=scenario, cutoff_ts=CUTOFF)
            v1 = result.commit_receipt.result_version
            svc1.withdraw_station("IRAM", window_ts=W, batch_id="file-wd",
                                  candidates=scenario, cutoff_ts=CUTOFF)
            svc1.close()
            vault1.close()

            vault2 = ObsVaultStore(db)
            try:
                self.assertEqual(vault2.get_active_version().version_id, "v0002")
                self.assertEqual(len(vault2.list_occupancy()), 6)
                svc2 = SlotOccupancyService(vault2)
                bundle = svc2.rollback_to_version(v1)
                self.assertTrue(bundle.aligned)
                self.assertEqual(len(vault2.list_occupancy()), 6)
                restored = {
                    (e.proposal_id, e.station_code, e.window_ts) for e in vault2.list_occupancy()
                }
                self.assertIn(("VLBI-26B-101", "IRAM", W), restored)
                self.assertNotIn(("VLBI-26B-102", "JCMT", W), restored)
                svc2.close()
            finally:
                vault2.close()


class TestBudgetAndAliases(unittest.TestCase):
    def test_budget_bench_stays_within_production_limits_and_is_parity_green(self) -> None:
        report = bench_direct(total_items=96)
        self.assertEqual(report.total_items, 96)
        self.assertTrue(report.parity_ok)
        self.assertEqual(report.withdrawal_reallocated, 1)
        self.assertLessEqual(report.peak_memory_kib, OccupancyPolicy().memory_limit_kib)
        self.assertLessEqual(report.elapsed_ms, OccupancyPolicy().elapsed_budget_ms)
        self.assertTrue(report.within_budget)
        # Top-level re-exported entry point behaves identically.
        top_report = run_occupancy_budget_bench(total_items=48)
        self.assertTrue(top_report.within_budget)

    def test_top_level_and_shim_aliases_resolve_to_same_implementation(self) -> None:
        self.assertIs(TopLevelSlotOccupancyService, SlotOccupancyService)
        self.assertIs(TopLevelOccupancyConflictError, OccupancyConflictError)
        from vlbi_slot_ranker.station_occupancy import (
            SlotOccupancyService as ShimService,
            OccupancyScheduler as ShimScheduler,
        )
        from vlbi_slot_ranker.station_occupancy.service import SlotOccupancyService as ShimServiceModule
        from vlbi_slot_ranker.occupancy import OccupancyScheduler as ShortScheduler
        from vlbi_slot_ranker.slot_booking import BookingScheduler
        self.assertIs(ShimService, SlotOccupancyService)
        self.assertIs(ShimServiceModule, SlotOccupancyService)
        self.assertIs(ShimScheduler, SlotOccupancyService)
        self.assertIs(ShortScheduler, SlotOccupancyService)
        self.assertIs(BookingScheduler, SlotOccupancyService)

    def test_occupancy_entry_contract_roundtrip(self) -> None:
        entry = OccupancyEntry(
            version_id="v0001", batch_id="b", proposal_id="P", station_code="alma",
            window_ts=W, priority_score=0.5, booking={"proposal_id": "P"},
        )
        restored = OccupancyEntry.from_dict(entry.to_dict())
        self.assertEqual(restored.station_code, "ALMA")
        self.assertEqual(restored.occupancy_key, ("ALMA", W))


if __name__ == "__main__":
    unittest.main()
