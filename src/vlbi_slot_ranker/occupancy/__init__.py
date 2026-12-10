"""Compatibility alias package for ``vlbi_slot_ranker.slot_occupancy`` (short name)."""

from vlbi_slot_ranker.slot_occupancy import *  # noqa: F401,F403
from vlbi_slot_ranker.slot_occupancy import (  # noqa: F401
    OccupancyBooking,
    OccupancyConflictError,
    OccupancyPlan,
    OccupancyPolicy,
    SlotOccupancyService,
    WithdrawalImpactReport,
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
    "WithdrawalImpactReport",
    "plan_occupancy",
]
