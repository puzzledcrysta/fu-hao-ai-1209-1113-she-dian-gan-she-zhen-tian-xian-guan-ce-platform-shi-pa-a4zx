"""Compatibility alias package for booking-oriented naming of the occupancy scheduler."""

from vlbi_slot_ranker.slot_occupancy import *  # noqa: F401,F403
from vlbi_slot_ranker.slot_occupancy import (  # noqa: F401
    OccupancyConflictError,
    OccupancyPlan,
    OccupancyPolicy,
    SlotOccupancyService,
)
from vlbi_slot_ranker.slot_occupancy.service import BookingScheduler

__all__ = ["BookingScheduler", "OccupancyConflictError", "OccupancyPlan", "OccupancyPolicy", "SlotOccupancyService"]
