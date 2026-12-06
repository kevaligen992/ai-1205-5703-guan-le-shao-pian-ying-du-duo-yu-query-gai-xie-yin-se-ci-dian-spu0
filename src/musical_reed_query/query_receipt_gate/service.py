"""Receipt issuance service: one receipt per order, retry reuse, re-confirmation, and rollback rework."""

from __future__ import annotations

import hashlib
import json
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

from musical_reed_query.core import canonical_json_hash

from .contracts import (
    QueryReceipt,
    ReceiptRemediationResult,
    ReceiptStatus,
    RemediationMode,
    ReworkScope,
    SubstitutionVoucher,
)
from .receipt_store import SqliteReceiptStore

# A re-evaluation callback supplied by the pipeline: re-runs the lot gate at an explicit UTC instant
# for the requested lot/SKU and returns the structured decision dict (LotBlockDecision.to_dict()).
LotRecheckFn = Callable[..., dict[str, Any]]


class QueryReceiptService:
    """Owns receipt lifecycle: idempotent issuance, retry reuse, re-confirmation, and rework."""

    def __init__(self, db_path: str | Path) -> None:
        self._store = SqliteReceiptStore(db_path)
        # Per-idempotency-key locks serialize in-process concurrent first-issue races so that
        # exactly one request creates the receipt (and therefore exactly one writes the ledger).
        self._key_locks_guard = threading.Lock()
        self._key_locks: dict[str, threading.Lock] = {}

    def _lock_for(self, idempotency_key: str) -> threading.Lock:
        with self._key_locks_guard:
            lock = self._key_locks.get(idempotency_key)
            if lock is None:
                lock = threading.Lock()
                self._key_locks[idempotency_key] = lock
            return lock

    # ------------------------------------------------------------------ helpers
    @staticmethod
    def build_idempotency_key(
        *,
        order_id: str,
        raw_text: str,
        requested_lot: str,
        evaluated_at: str | datetime | None,
        mouthpiece_tip_mm: float | None,
        mouthpiece_facing: str | None,
        target_timbre: str | None,
    ) -> str:
        """Deterministic key identifying one logical order inquiry across retries."""
        payload = {
            "order_id": order_id.strip().upper(),
            "raw_text": raw_text.strip(),
            "requested_lot": requested_lot.strip().upper(),
            "evaluated_at": _normalize_eval_iso(evaluated_at),
            "mouthpiece_tip_mm": mouthpiece_tip_mm,
            "mouthpiece_facing": (mouthpiece_facing or "").strip().lower() or None,
            "target_timbre": (target_timbre or "").strip().lower() or None,
        }
        digest = hashlib.sha256(
            json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
        ).hexdigest()
        return f"IDEMP:{payload['order_id']}:{digest[:16]}"

    @staticmethod
    def build_request_fingerprint(
        *,
        raw_text: str,
        requested_lot: str,
        evaluated_at: str | datetime | None,
        mouthpiece_tip_mm: float | None,
        mouthpiece_facing: str | None,
        target_timbre: str | None,
    ) -> str:
        """Full canonical fingerprint of the request payload, stored for audit and conflict checks."""
        return canonical_json_hash(
            {
                "raw_text": raw_text,
                "requested_lot": requested_lot.strip().upper(),
                "evaluated_at": _normalize_eval_iso(evaluated_at),
                "mouthpiece_tip_mm": mouthpiece_tip_mm,
                "mouthpiece_facing": mouthpiece_facing,
                "target_timbre": target_timbre,
            }
        )

    def get_receipt(self, idempotency_key: str) -> QueryReceipt | None:
        return self._store.get_by_idempotency_key(idempotency_key)

    # ------------------------------------------------------------- first issue
    def issue_receipt(
        self,
        *,
        idempotency_key: str,
        order_id: str,
        query_id: str,
        evaluated_at_utc: str,
        edition_id: str,
        config_hash: str,
        lot_decision: dict[str, Any],
        recommended_skus: list[str] | tuple[str, ...],
        is_ood: bool,
        request_fingerprint: str,
        request_context: dict[str, Any] | None = None,
        ledger_seq_id: int | None = None,
        extra_diagnostics: list[str] | tuple[str, ...] = (),
    ) -> tuple[QueryReceipt, bool, dict[str, Any] | None]:
        """Issue the single receipt for an order; retries reuse the first receipt unchanged.

        Returns ``(receipt, freshly_issued, reservation)``. On retry the stored receipt is
        returned verbatim with a ``RETRY_REUSED_FIRST_RECEIPT`` diagnostic: no new block ticket
        is generated and no additional substitution batch is occupied.
        """
        with self._lock_for(idempotency_key):
            existing = self._store.get_by_idempotency_key(idempotency_key)
            if existing is not None:
                reused = _with_diagnostic(existing, "RETRY_REUSED_FIRST_RECEIPT")
                return reused, False, None

            status = _derive_status(lot_decision=lot_decision, is_ood=is_ood)
            is_blocked = bool(lot_decision.get("blocked"))
            block_ticket = lot_decision if is_blocked else None
            voucher = _build_voucher(lot_decision) if is_blocked else None
            receipt = QueryReceipt(
                receipt_id=f"RCP-{idempotency_key.split(':')[-1]}-{_short_hash(idempotency_key)}",
                idempotency_key=idempotency_key,
                order_id=order_id,
                query_id=query_id,
                status=status,
                created_at_utc=datetime.now(timezone.utc).isoformat(),
                evaluated_at_utc=evaluated_at_utc,
                edition_id=edition_id,
                config_hash=config_hash,
                block_ticket=block_ticket,
                substitution_voucher=voucher,
                recommended_skus=tuple(recommended_skus),
                diagnostics=tuple(extra_diagnostics),
                ledger_seq_id=ledger_seq_id,
            )
            stored = self._store.insert_receipt(
                receipt=receipt,
                request_fingerprint=request_fingerprint,
                request_context=request_context,
            )

            reservation: dict[str, Any] | None = None
            if is_blocked and voucher is not None and voucher.replacement_lot:
                reservation = self._store.reserve_substitution(
                    reservation_id=f"RSV-{_short_hash(idempotency_key + voucher.blocked_lot_code)}",
                    order_id=order_id,
                    idempotency_key=idempotency_key,
                    blocked_lot_code=voucher.blocked_lot_code,
                    replacement_sku=voucher.replacement_sku,
                    replacement_lot=voucher.replacement_lot,
                    consumed_by_receipt_id=stored.receipt_id,
                )
            return stored, True, reservation

    def reservation_count(self) -> int:
        return self._store.count_reservations()

    def list_reservations(self) -> list[dict[str, Any]]:
        return self._store.list_reservations()

    def get_request_context(self, idempotency_key: str) -> dict[str, Any] | None:
        return self._store.get_request_context(idempotency_key)

    def get_live_by_order(self, order_id: str) -> list[QueryReceipt]:
        return self._store.get_live_by_order(order_id)

    # -------------------------------------------------------- re-confirmation
    def reconfirm_lot(
        self,
        *,
        idempotency_key: str,
        recheck_at: str | datetime | None,
        lot_recheck: LotRecheckFn,
        lot_code: str,
        sku_id: str,
    ) -> QueryReceipt:
        """Re-check an already-issued receipt against recall rules effective at ``recheck_at``.

        A recall record that only became effective after the original inquiry must now block the
        order according to its effective time. Writing the wrong cut never bypasses the check:
        the lot gate is keyed on lot code/SKU and evaluated independently of cut spelling.
        """
        receipt = self._store.get_by_idempotency_key(idempotency_key)
        if receipt is None:
            raise KeyError(f"No live receipt found for idempotency key: {idempotency_key}")

        fresh_decision = lot_recheck(
            lot_code=lot_code,
            sku_id=sku_id,
            evaluated_at=recheck_at,
        )
        recheck_iso = str(fresh_decision["evaluated_at_utc"])
        if not fresh_decision.get("blocked"):
            return _with_diagnostic(
                receipt,
                f"RECONFIRM_NO_NEW_BLOCK@{recheck_iso}",
            )

        # Late-arriving recall now effective: supersede the original receipt with a blocked one.
        new_status = _derive_status(lot_decision=fresh_decision, is_ood=False)
        voucher = _build_voucher(fresh_decision)
        new_receipt = QueryReceipt(
            receipt_id=f"{receipt.receipt_id}-RC1",
            idempotency_key=receipt.idempotency_key,
            order_id=receipt.order_id,
            query_id=receipt.query_id,
            status=new_status,
            created_at_utc=datetime.now(timezone.utc).isoformat(),
            evaluated_at_utc=recheck_iso,
            edition_id=str(fresh_decision["edition_id"]),
            config_hash=str(fresh_decision["config_hash"]),
            block_ticket=fresh_decision,
            substitution_voucher=voucher,
            recommended_skus=receipt.recommended_skus,
            diagnostics=(
                f"RECONFIRM_LATE_RECALL_BLOCKED@{recheck_iso}",
                "ORIGINAL_RECEIPT_SUPERSEDED",
            ),
            ledger_seq_id=receipt.ledger_seq_id,
        )
        fingerprint = self._store.get_request_fingerprint(idempotency_key) or ""
        context = self._store.get_request_context(idempotency_key)
        return self._store.supersede_receipt(
            prior_receipt_id=receipt.receipt_id,
            new_receipt=new_receipt,
            rework_note=f"late_recall_reconfirm@{recheck_iso}",
            request_fingerprint=fingerprint,
            request_context=context,
        )

    def reconfirm_order(
        self,
        *,
        order_id: str,
        recheck_at: str | datetime | None,
        lot_recheck: LotRecheckFn,
    ) -> list[QueryReceipt]:
        """Re-confirm every live receipt of an order against recalls effective at ``recheck_at``.

        Used when a recall record arrives late: each receipt is re-evaluated at the new effective
        time using the lot code and SKU captured in its stored request context.
        """
        receipts = self._store.get_live_by_order(order_id)
        if not receipts:
            raise KeyError(f"No live receipt found for order: {order_id}")
        outcomes: list[QueryReceipt] = []
        for receipt in receipts:
            context = self._store.get_request_context(receipt.idempotency_key) or {}
            lot_code = str(context.get("requested_lot", "")).strip().upper()
            if not lot_code and receipt.block_ticket is not None:
                lot_code = str(receipt.block_ticket.get("lot_code", "")).strip().upper()
            sku_id = str(context.get("source_sku", ""))
            outcomes.append(
                self.reconfirm_lot(
                    idempotency_key=receipt.idempotency_key,
                    recheck_at=recheck_at,
                    lot_recheck=lot_recheck,
                    lot_code=lot_code,
                    sku_id=sku_id,
                )
            )
        return outcomes

    # ------------------------------------------------ rollback-driven rework
    def remediate_after_rollback(
        self,
        *,
        scope: ReworkScope,
        affected_lot_codes: tuple[str, ...] | list[str],
        active_edition_id: str,
        active_config_hash: str,
        lot_recheck: LotRecheckFn,
        lot_resolver: Callable[[QueryReceipt], tuple[str, str]],
    ) -> ReceiptRemediationResult:
        """Re-compute persisted receipts after a wrong dictionary edition is rolled back.

        ``scope`` defines the system boundary:

        * ``FULL`` — every live receipt is re-evaluated under the restored edition.
        * ``AFFECTED_LOTS_ONLY`` — only receipts touching the lots present in the bad edition are
          touched; every unrelated historical receipt stays exactly as issued.

        In both modes a receipt that the wrong dictionary had left ORDERABLE but the restored
        rules actually block is corrected via supersession, so no erroneous release remains live.
        """
        if scope is ReworkScope.FULL:
            candidates = self._store.list_live_receipts()
            mode = RemediationMode.FULL_RECOMPUTE
        else:
            candidates = self._store.list_live_receipts_for_lots(tuple(affected_lot_codes))
            mode = RemediationMode.AFFECTED_LOTS_ONLY

        details: list[dict[str, Any]] = []
        recomputed = 0
        corrected = 0
        for receipt in candidates:
            lot_code, sku_id = lot_resolver(receipt)
            fresh_decision = lot_recheck(
                lot_code=lot_code,
                sku_id=sku_id,
                evaluated_at=receipt.evaluated_at_utc,
            )
            recomputed += 1
            now_blocked = bool(fresh_decision.get("blocked"))
            if now_blocked and receipt.status is ReceiptStatus.ORDERABLE:
                voucher = _build_voucher(fresh_decision)
                new_receipt = QueryReceipt(
                    receipt_id=f"{receipt.receipt_id}-RW1",
                    idempotency_key=receipt.idempotency_key,
                    order_id=receipt.order_id,
                    query_id=receipt.query_id,
                    status=ReceiptStatus.BLOCKED,
                    created_at_utc=datetime.now(timezone.utc).isoformat(),
                    evaluated_at_utc=receipt.evaluated_at_utc,
                    edition_id=active_edition_id,
                    config_hash=active_config_hash,
                    block_ticket=fresh_decision,
                    substitution_voucher=voucher,
                    recommended_skus=receipt.recommended_skus,
                    diagnostics=(
                        "ROLLBACK_REWORK_CORRECTED_ORDERABLE_TO_BLOCKED",
                        "ORIGINAL_RECEIPT_SUPERSEDED",
                    ),
                    ledger_seq_id=receipt.ledger_seq_id,
                )
                fingerprint = self._store.get_request_fingerprint(receipt.idempotency_key) or ""
                context = self._store.get_request_context(receipt.idempotency_key)
                self._store.supersede_receipt(
                    prior_receipt_id=receipt.receipt_id,
                    new_receipt=new_receipt,
                    rework_note="rollback_remediation",
                    request_fingerprint=fingerprint,
                    request_context=context,
                )
                corrected += 1
                details.append(
                    {
                        "receipt_id": receipt.receipt_id,
                        "lot_code": lot_code,
                        "action": "CORRECTED_TO_BLOCKED",
                        "replacement_lot": voucher.replacement_lot if voucher else None,
                    }
                )
            else:
                details.append(
                    {
                        "receipt_id": receipt.receipt_id,
                        "lot_code": lot_code,
                        "action": "VERDICT_UNCHANGED",
                    }
                )

        all_live = self._store.list_live_receipts()
        unaffected = len(all_live) - len(candidates)
        return ReceiptRemediationResult(
            remediation_mode=mode,
            rework_scope=scope,
            candidate_receipt_count=len(candidates),
            recomputed_receipt_count=recomputed,
            corrected_from_orderable_to_blocked=corrected,
            unaffected_receipt_count=max(0, unaffected),
            affected_lot_codes=tuple(sorted({lot.strip().upper() for lot in affected_lot_codes})),
            details=tuple(details),
        )


# ---------------------------------------------------------------- module utils
def _normalize_eval_iso(value: str | datetime | None) -> str | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        dt = value
    else:
        raw = value.strip()
        if raw.endswith("Z"):
            raw = raw[:-1] + "+00:00"
        dt = datetime.fromisoformat(raw)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).isoformat()


def _derive_status(*, lot_decision: dict[str, Any], is_ood: bool) -> ReceiptStatus:
    if lot_decision.get("blocked"):
        return ReceiptStatus.BLOCKED
    if is_ood:
        return ReceiptStatus.OOD_REJECTED
    return ReceiptStatus.ORDERABLE


def _build_voucher(lot_decision: dict[str, Any]) -> SubstitutionVoucher:
    window = lot_decision.get("matched_window")
    return SubstitutionVoucher(
        blocked_lot_code=str(lot_decision.get("lot_code", "")),
        replacement_sku=str(lot_decision.get("replacement_sku") or ""),
        replacement_lot=str(lot_decision.get("replacement_lot") or ""),
        source_rule_window=tuple(window) if window else None,
        disposition=str(lot_decision.get("disposition", "")),
        reason=str(lot_decision.get("reason", "")),
    )


def _with_diagnostic(receipt: QueryReceipt, diagnostic: str) -> QueryReceipt:
    if diagnostic in receipt.diagnostics:
        return receipt
    return QueryReceipt(
        receipt_id=receipt.receipt_id,
        idempotency_key=receipt.idempotency_key,
        order_id=receipt.order_id,
        query_id=receipt.query_id,
        status=receipt.status,
        created_at_utc=receipt.created_at_utc,
        evaluated_at_utc=receipt.evaluated_at_utc,
        edition_id=receipt.edition_id,
        config_hash=receipt.config_hash,
        block_ticket=receipt.block_ticket,
        substitution_voucher=receipt.substitution_voucher,
        recommended_skus=receipt.recommended_skus,
        diagnostics=tuple([*receipt.diagnostics, diagnostic]),
        ledger_seq_id=receipt.ledger_seq_id,
    )


def _short_hash(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()[:8]
