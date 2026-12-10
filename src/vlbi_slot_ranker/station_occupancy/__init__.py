"""Compatibility alias package for the canonical ``vlbi_slot_ranker.slot_occupancy`` module."""

from vlbi_slot_ranker.slot_occupancy import *  # noqa: F401,F403
from vlbi_slot_ranker.slot_occupancy import (  # noqa: F401
    OccupancyBooking,
    OccupancyConflictError,
    OccupancyPlan,
    OccupancyPolicy,
    SlotOccupancyService,
    StationOccupancyScheduler,
    WithdrawalImpactReport,
    run_occupancy_budget_bench,
    run_occupancy_narrative_replay,
)
from vlbi_slot_ranker.slot_occupancy.service import (  # noqa: F401
    OccupancyScheduler,
    plan_occupancy,
)

__all__ = [
    "OccupancyBooking",
    "OccupancyConflictError",
    "OccupancyPlan",
    "OccupancyPolicy",
    "OccupancyScheduler",
    "SlotOccupancyService",
    "StationOccupancyScheduler",
    "WithdrawalImpactReport",
    "plan_occupancy",
    "run_occupancy_budget_bench",
    "run_occupancy_narrative_replay",
]
