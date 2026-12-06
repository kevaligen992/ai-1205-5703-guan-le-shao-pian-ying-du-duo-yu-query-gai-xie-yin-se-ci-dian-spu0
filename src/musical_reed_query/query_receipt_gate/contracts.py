"""Data contracts for per-order query receipts, substitution vouchers, and rollback rework."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class ReceiptStatus(str, Enum):
    """Final business verdict carried by a query receipt."""

    ORDERABLE = "ORDERABLE"
    BLOCKED = "BLOCKED"
    OOD_REJECTED = "OOD_REJECTED"


class RemediationMode(str, Enum):
    """How a rollback-triggered receipt rework was bounded."""

    FULL_RECOMPUTE = "FULL_RECOMPUTE"
    AFFECTED_LOTS_ONLY = "AFFECTED_LOTS_ONLY"


class ReworkScope(str, Enum):
    """Configured boundary for receipt re-computation after a wrong dictionary is rolled back."""

    FULL = "FULL"
    AFFECTED_LOTS_ONLY = "AFFECTED_LOTS_ONLY"


@dataclass(frozen=True)
class SubstitutionVoucher:
    """Substitution evidence attached to a receipt when the requested lot is blocked."""

    blocked_lot_code: str
    replacement_sku: str
    replacement_lot: str
    source_rule_window: tuple[str, str] | None
    disposition: str
    reason: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "blocked_lot_code": self.blocked_lot_code,
            "replacement_sku": self.replacement_sku,
            "replacement_lot": self.replacement_lot,
            "source_rule_window": list(self.source_rule_window) if self.source_rule_window else None,
            "disposition": self.disposition,
            "reason": self.reason,
        }


@dataclass(frozen=True)
class QueryReceipt:
    """Immutable per-order receipt: exactly one is issued per idempotency key on first inquiry."""

    receipt_id: str
    idempotency_key: str
    order_id: str
    query_id: str
    status: ReceiptStatus
    created_at_utc: str
    evaluated_at_utc: str
    edition_id: str
    config_hash: str
    block_ticket: dict[str, Any] | None
    substitution_voucher: SubstitutionVoucher | None
    recommended_skus: tuple[str, ...]
    diagnostics: tuple[str, ...] = field(default_factory=tuple)
    ledger_seq_id: int | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "receipt_id": self.receipt_id,
            "idempotency_key": self.idempotency_key,
            "order_id": self.order_id,
            "query_id": self.query_id,
            "status": self.status.value,
            "created_at_utc": self.created_at_utc,
            "evaluated_at_utc": self.evaluated_at_utc,
            "edition_id": self.edition_id,
            "config_hash": self.config_hash,
            "block_ticket": self.block_ticket,
            "substitution_voucher": self.substitution_voucher.to_dict()
            if self.substitution_voucher is not None
            else None,
            "recommended_skus": list(self.recommended_skus),
            "diagnostics": list(self.diagnostics),
            "ledger_seq_id": self.ledger_seq_id,
        }


@dataclass(frozen=True)
class ReceiptRemediationResult:
    """Outcome of reworking persisted receipts after a wrong-dictionary rollback."""

    remediation_mode: RemediationMode
    rework_scope: ReworkScope
    candidate_receipt_count: int
    recomputed_receipt_count: int
    corrected_from_orderable_to_blocked: int
    unaffected_receipt_count: int
    affected_lot_codes: tuple[str, ...]
    details: tuple[dict[str, Any], ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "remediation_mode": self.remediation_mode.value,
            "rework_scope": self.rework_scope.value,
            "candidate_receipt_count": self.candidate_receipt_count,
            "recomputed_receipt_count": self.recomputed_receipt_count,
            "corrected_from_orderable_to_blocked": self.corrected_from_orderable_to_blocked,
            "unaffected_receipt_count": self.unaffected_receipt_count,
            "affected_lot_codes": list(self.affected_lot_codes),
            "details": list(self.details),
        }
