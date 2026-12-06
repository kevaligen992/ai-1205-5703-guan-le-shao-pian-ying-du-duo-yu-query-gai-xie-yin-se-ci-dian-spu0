"""Discontinued cane lot gate with half-open UTC windows and overlap diagnostics."""

from .contracts import (
    DiscontinuedLotRule,
    LotBlockDecision,
    LotDisposition,
    LotOverlapConflict,
)
from .lot_recall_guard import validate_lot_windows
from .service import DiscontinuedLotGateService

__all__ = [
    "DiscontinuedLotGateService",
    "DiscontinuedLotRule",
    "LotBlockDecision",
    "LotDisposition",
    "LotOverlapConflict",
    "validate_lot_windows",
]
