"""SQLite WAL persistence for idempotent per-order query receipts."""

from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
from typing import Any

from musical_reed_query.core import open_wal_connection

from .contracts import (
    QueryReceipt,
    ReceiptStatus,
    SubstitutionVoucher,
)


class SqliteReceiptStore:
    """Stores exactly one immutable receipt per idempotency key, keyed inside an IMMEDIATE txn."""

    def __init__(self, db_path: str | Path) -> None:
        self._db_path = Path(db_path)
        self._init_schema()

    def _init_schema(self) -> None:
        conn = open_wal_connection(self._db_path)
        try:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS query_receipts (
                    seq_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    receipt_id TEXT UNIQUE NOT NULL,
                    idempotency_key TEXT NOT NULL,
                    order_id TEXT NOT NULL,
                    query_id TEXT NOT NULL,
                    status TEXT NOT NULL,
                    created_at_utc TEXT NOT NULL,
                    evaluated_at_utc TEXT NOT NULL,
                    edition_id TEXT NOT NULL,
                    config_hash TEXT NOT NULL,
                    block_ticket_json TEXT,
                    substitution_voucher_json TEXT,
                    recommended_skus_json TEXT NOT NULL,
                    diagnostics_json TEXT NOT NULL,
                    ledger_seq_id INTEGER,
                    request_fingerprint TEXT NOT NULL,
                    superseded_by INTEGER,
                    rework_note TEXT,
                    request_context_json TEXT
                )
                """
            )
            # Migrate the pre-supersession schema whose column-level UNIQUE forbade reissued rows.
            schema_row = conn.execute(
                "SELECT sql FROM sqlite_master WHERE type='table' AND name='query_receipts'"
            ).fetchone()
            if schema_row is not None and "idempotency_key TEXT UNIQUE" in str(schema_row["sql"]):
                conn.execute("ALTER TABLE query_receipts RENAME TO query_receipts_legacy")
                conn.execute(
                    """
                    CREATE TABLE query_receipts (
                        seq_id INTEGER PRIMARY KEY AUTOINCREMENT,
                        receipt_id TEXT UNIQUE NOT NULL,
                        idempotency_key TEXT NOT NULL,
                        order_id TEXT NOT NULL,
                        query_id TEXT NOT NULL,
                        status TEXT NOT NULL,
                        created_at_utc TEXT NOT NULL,
                        evaluated_at_utc TEXT NOT NULL,
                        edition_id TEXT NOT NULL,
                        config_hash TEXT NOT NULL,
                        block_ticket_json TEXT,
                        substitution_voucher_json TEXT,
                        recommended_skus_json TEXT NOT NULL,
                        diagnostics_json TEXT NOT NULL,
                        ledger_seq_id INTEGER,
                        request_fingerprint TEXT NOT NULL,
                        superseded_by INTEGER,
                        rework_note TEXT,
                        request_context_json TEXT
                    )
                    """
                )
                conn.execute(
                    """
                    INSERT INTO query_receipts(
                        seq_id, receipt_id, idempotency_key, order_id, query_id, status,
                        created_at_utc, evaluated_at_utc, edition_id, config_hash,
                        block_ticket_json, substitution_voucher_json, recommended_skus_json,
                        diagnostics_json, ledger_seq_id, request_fingerprint, superseded_by,
                        rework_note, request_context_json
                    )
                    SELECT
                        seq_id, receipt_id, idempotency_key, order_id, query_id, status,
                        created_at_utc, evaluated_at_utc, edition_id, config_hash,
                        block_ticket_json, substitution_voucher_json, recommended_skus_json,
                        diagnostics_json, ledger_seq_id, request_fingerprint, superseded_by,
                        rework_note, request_context_json
                    FROM query_receipts_legacy
                    """
                )
                conn.execute("DROP TABLE query_receipts_legacy")
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_receipts_order ON query_receipts(order_id, seq_id)"
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_receipts_status ON query_receipts(status, seq_id)"
            )
            # Only one LIVE receipt per idempotency key; superseded rows keep the same key as history.
            conn.execute(
                """
                CREATE UNIQUE INDEX IF NOT EXISTS ux_receipts_live_key
                ON query_receipts(idempotency_key) WHERE superseded_by IS NULL
                """
            )
            # Lightweight migration for stores created before request_context existed.
            existing_cols = {row["name"] for row in conn.execute("PRAGMA table_info(query_receipts)").fetchall()}
            if "request_context_json" not in existing_cols:
                conn.execute("ALTER TABLE query_receipts ADD COLUMN request_context_json TEXT")
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS substitution_reservations (
                    reservation_id TEXT PRIMARY KEY,
                    order_id TEXT NOT NULL,
                    idempotency_key TEXT NOT NULL,
                    blocked_lot_code TEXT NOT NULL,
                    replacement_sku TEXT NOT NULL,
                    replacement_lot TEXT NOT NULL,
                    created_at_utc TEXT NOT NULL,
                    consumed_by_receipt_id TEXT NOT NULL,
                    UNIQUE(order_id, blocked_lot_code)
                )
                """
            )
        finally:
            conn.close()

    @staticmethod
    def _row_to_receipt(row: Any) -> QueryReceipt:
        voucher_raw = row["substitution_voucher_json"]
        voucher = None
        if voucher_raw:
            vdata = json.loads(str(voucher_raw))
            window = vdata.get("source_rule_window")
            voucher = SubstitutionVoucher(
                blocked_lot_code=str(vdata["blocked_lot_code"]),
                replacement_sku=str(vdata["replacement_sku"]),
                replacement_lot=str(vdata["replacement_lot"]),
                source_rule_window=tuple(window) if window else None,
                disposition=str(vdata["disposition"]),
                reason=str(vdata["reason"]),
            )
        ticket_raw = row["block_ticket_json"]
        return QueryReceipt(
            receipt_id=str(row["receipt_id"]),
            idempotency_key=str(row["idempotency_key"]),
            order_id=str(row["order_id"]),
            query_id=str(row["query_id"]),
            status=ReceiptStatus(str(row["status"])),
            created_at_utc=str(row["created_at_utc"]),
            evaluated_at_utc=str(row["evaluated_at_utc"]),
            edition_id=str(row["edition_id"]),
            config_hash=str(row["config_hash"]),
            block_ticket=json.loads(str(ticket_raw)) if ticket_raw else None,
            substitution_voucher=voucher,
            recommended_skus=tuple(json.loads(str(row["recommended_skus_json"]))),
            diagnostics=tuple(json.loads(str(row["diagnostics_json"]))),
            ledger_seq_id=row["ledger_seq_id"],
        )

    def get_request_context(self, idempotency_key: str) -> dict[str, Any] | None:
        """Return the request context persisted at first issuance for later re-evaluation."""
        conn = open_wal_connection(self._db_path)
        try:
            row = conn.execute(
                "SELECT request_context_json FROM query_receipts "
                "WHERE idempotency_key = ? ORDER BY seq_id ASC LIMIT 1",
                (idempotency_key,),
            ).fetchone()
            if row is None or row["request_context_json"] is None:
                return None
            return json.loads(str(row["request_context_json"]))
        finally:
            conn.close()

    def get_live_by_order(self, order_id: str) -> list[QueryReceipt]:
        """Return all live receipts belonging to an order in issuance order."""
        conn = open_wal_connection(self._db_path)
        try:
            rows = conn.execute(
                "SELECT * FROM query_receipts WHERE order_id = ? AND superseded_by IS NULL ORDER BY seq_id ASC",
                (order_id,),
            ).fetchall()
            return [self._row_to_receipt(r) for r in rows]
        finally:
            conn.close()

    def get_by_idempotency_key(self, idempotency_key: str) -> QueryReceipt | None:
        """Return the live (non-superseded) receipt bound to an idempotency key, if any."""
        conn = open_wal_connection(self._db_path)
        try:
            row = conn.execute(
                "SELECT * FROM query_receipts WHERE idempotency_key = ? AND superseded_by IS NULL",
                (idempotency_key,),
            ).fetchone()
            return self._row_to_receipt(row) if row is not None else None
        finally:
            conn.close()

    def insert_receipt(
        self,
        *,
        receipt: QueryReceipt,
        request_fingerprint: str,
        request_context: dict[str, Any] | None = None,
    ) -> QueryReceipt:
        """Atomically insert the first receipt for the key; conflict means a retry won a race."""
        conn = open_wal_connection(self._db_path)
        try:
            conn.execute("BEGIN IMMEDIATE;")
            existing = conn.execute(
                "SELECT * FROM query_receipts WHERE idempotency_key = ? AND superseded_by IS NULL",
                (receipt.idempotency_key,),
            ).fetchone()
            if existing is not None:
                conn.execute("ROLLBACK;")
                return self._row_to_receipt(existing)
            conn.execute(
                """
                INSERT INTO query_receipts(
                    receipt_id, idempotency_key, order_id, query_id, status,
                    created_at_utc, evaluated_at_utc, edition_id, config_hash,
                    block_ticket_json, substitution_voucher_json,
                    recommended_skus_json, diagnostics_json, ledger_seq_id,
                    request_fingerprint, superseded_by, rework_note, request_context_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL, ?)
                """,
                (
                    receipt.receipt_id,
                    receipt.idempotency_key,
                    receipt.order_id,
                    receipt.query_id,
                    receipt.status.value,
                    receipt.created_at_utc,
                    receipt.evaluated_at_utc,
                    receipt.edition_id,
                    receipt.config_hash,
                    json.dumps(receipt.block_ticket, sort_keys=True, ensure_ascii=False)
                    if receipt.block_ticket is not None
                    else None,
                    json.dumps(receipt.substitution_voucher.to_dict(), sort_keys=True, ensure_ascii=False)
                    if receipt.substitution_voucher is not None
                    else None,
                    json.dumps(list(receipt.recommended_skus), ensure_ascii=False),
                    json.dumps(list(receipt.diagnostics), ensure_ascii=False),
                    receipt.ledger_seq_id,
                    request_fingerprint,
                    json.dumps(request_context, sort_keys=True, ensure_ascii=False)
                    if request_context is not None
                    else None,
                ),
            )
            conn.execute("COMMIT;")
            return receipt
        except Exception:
            conn.execute("ROLLBACK;")
            raise
        finally:
            conn.close()

    def list_live_receipts(self) -> list[QueryReceipt]:
        """List all currently live receipts in issuance order."""
        conn = open_wal_connection(self._db_path)
        try:
            rows = conn.execute(
                "SELECT * FROM query_receipts WHERE superseded_by IS NULL ORDER BY seq_id ASC"
            ).fetchall()
            return [self._row_to_receipt(r) for r in rows]
        finally:
            conn.close()

    def list_live_receipts_for_lots(self, lot_codes: tuple[str, ...] | list[str]) -> list[QueryReceipt]:
        """List live receipts touching any given lot via ticket, voucher, or requested-lot context."""
        if not lot_codes:
            return []
        conn = open_wal_connection(self._db_path)
        try:
            rows = conn.execute(
                "SELECT * FROM query_receipts WHERE superseded_by IS NULL ORDER BY seq_id ASC"
            ).fetchall()
            wanted = {lot.strip().upper() for lot in lot_codes}
            matched: list[QueryReceipt] = []
            for row in rows:
                receipt = self._row_to_receipt(row)
                touched_lots = self._touched_lot_codes(receipt)
                if row["request_context_json"]:
                    context = json.loads(str(row["request_context_json"]))
                    requested = str(context.get("requested_lot", "")).strip().upper()
                    if requested:
                        touched_lots.add(requested)
                if touched_lots & wanted:
                    matched.append(receipt)
            return matched
        finally:
            conn.close()

    @staticmethod
    def _touched_lot_codes(receipt: QueryReceipt) -> set[str]:
        lots: set[str] = set()
        if receipt.block_ticket is not None:
            lot = str(receipt.block_ticket.get("lot_code", "")).strip().upper()
            if lot:
                lots.add(lot)
        if receipt.substitution_voucher is not None:
            blocked = receipt.substitution_voucher.blocked_lot_code.strip().upper()
            replacement = receipt.substitution_voucher.replacement_lot.strip().upper()
            if blocked:
                lots.add(blocked)
            if replacement:
                lots.add(replacement)
        return lots

    def supersede_receipt(
        self,
        *,
        prior_receipt_id: str,
        new_receipt: QueryReceipt,
        rework_note: str,
        request_fingerprint: str,
        request_context: dict[str, Any] | None = None,
    ) -> QueryReceipt:
        """Atomically mark a prior receipt superseded and append its recomputed replacement."""
        conn = open_wal_connection(self._db_path)
        try:
            conn.execute("BEGIN IMMEDIATE;")
            prior = conn.execute(
                "SELECT seq_id, request_context_json FROM query_receipts "
                "WHERE receipt_id = ? AND superseded_by IS NULL",
                (prior_receipt_id,),
            ).fetchone()
            if prior is None:
                conn.execute("ROLLBACK;")
                raise KeyError(f"Live receipt not found for supersession: {prior_receipt_id}")
            context_json = (
                json.dumps(request_context, sort_keys=True, ensure_ascii=False)
                if request_context is not None
                else (prior["request_context_json"] if prior["request_context_json"] is not None else None)
            )
            # Release the partial-unique live-key slot before inserting the replacement, so two
            # rows of the same idempotency key are never simultaneously live inside the txn.
            conn.execute(
                "UPDATE query_receipts SET superseded_by = -1 WHERE receipt_id = ?",
                (prior_receipt_id,),
            )
            cur = conn.execute(
                """
                INSERT INTO query_receipts(
                    receipt_id, idempotency_key, order_id, query_id, status,
                    created_at_utc, evaluated_at_utc, edition_id, config_hash,
                    block_ticket_json, substitution_voucher_json,
                    recommended_skus_json, diagnostics_json, ledger_seq_id,
                    request_fingerprint, superseded_by, rework_note, request_context_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?, ?)
                """,
                (
                    new_receipt.receipt_id,
                    new_receipt.idempotency_key,
                    new_receipt.order_id,
                    new_receipt.query_id,
                    new_receipt.status.value,
                    new_receipt.created_at_utc,
                    new_receipt.evaluated_at_utc,
                    new_receipt.edition_id,
                    new_receipt.config_hash,
                    json.dumps(new_receipt.block_ticket, sort_keys=True, ensure_ascii=False)
                    if new_receipt.block_ticket is not None
                    else None,
                    json.dumps(new_receipt.substitution_voucher.to_dict(), sort_keys=True, ensure_ascii=False)
                    if new_receipt.substitution_voucher is not None
                    else None,
                    json.dumps(list(new_receipt.recommended_skus), ensure_ascii=False),
                    json.dumps(list(new_receipt.diagnostics), ensure_ascii=False),
                    new_receipt.ledger_seq_id,
                    request_fingerprint,
                    rework_note,
                    context_json,
                ),
            )
            new_seq = int(cur.lastrowid)
            conn.execute(
                "UPDATE query_receipts SET superseded_by = ? WHERE receipt_id = ?",
                (new_seq, prior_receipt_id),
            )
            conn.execute("COMMIT;")
            return new_receipt
        except Exception:
            conn.execute("ROLLBACK;")
            raise
        finally:
            conn.close()

    def get_request_fingerprint(self, idempotency_key: str) -> str | None:
        """Return the canonical request fingerprint stored with the first receipt of a key."""
        conn = open_wal_connection(self._db_path)
        try:
            row = conn.execute(
                "SELECT request_fingerprint FROM query_receipts "
                "WHERE idempotency_key = ? ORDER BY seq_id ASC LIMIT 1",
                (idempotency_key,),
            ).fetchone()
            return str(row["request_fingerprint"]) if row is not None else None
        finally:
            conn.close()

    # ------------------------------------------------- substitution reservations
    def reserve_substitution(
        self,
        *,
        reservation_id: str,
        order_id: str,
        idempotency_key: str,
        blocked_lot_code: str,
        replacement_sku: str,
        replacement_lot: str,
        consumed_by_receipt_id: str,
    ) -> dict[str, Any]:
        """Reserve a replacement batch once per (order, blocked lot); retries never re-consume.

        Returns the existing reservation unchanged when the order already holds one for the lot,
        so a retried inquiry reuses the first voucher instead of occupying another batch.
        """
        conn = open_wal_connection(self._db_path)
        try:
            conn.execute("BEGIN IMMEDIATE;")
            existing = conn.execute(
                "SELECT * FROM substitution_reservations WHERE order_id = ? AND blocked_lot_code = ?",
                (order_id, blocked_lot_code.strip().upper()),
            ).fetchone()
            if existing is not None:
                conn.execute("ROLLBACK;")
                return self._reservation_row_to_dict(existing, reused=True)
            now_iso = datetime.now(timezone.utc).isoformat()
            conn.execute(
                """
                INSERT INTO substitution_reservations(
                    reservation_id, order_id, idempotency_key, blocked_lot_code,
                    replacement_sku, replacement_lot, created_at_utc, consumed_by_receipt_id
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    reservation_id,
                    order_id,
                    idempotency_key,
                    blocked_lot_code.strip().upper(),
                    replacement_sku,
                    replacement_lot,
                    now_iso,
                    consumed_by_receipt_id,
                ),
            )
            conn.execute("COMMIT;")
            return {
                "reservation_id": reservation_id,
                "order_id": order_id,
                "idempotency_key": idempotency_key,
                "blocked_lot_code": blocked_lot_code.strip().upper(),
                "replacement_sku": replacement_sku,
                "replacement_lot": replacement_lot,
                "created_at_utc": now_iso,
                "consumed_by_receipt_id": consumed_by_receipt_id,
                "reused": False,
            }
        except Exception:
            conn.execute("ROLLBACK;")
            raise
        finally:
            conn.close()

    def list_reservations(self) -> list[dict[str, Any]]:
        conn = open_wal_connection(self._db_path)
        try:
            rows = conn.execute(
                "SELECT * FROM substitution_reservations ORDER BY rowid ASC"
            ).fetchall()
            return [self._reservation_row_to_dict(r, reused=False) for r in rows]
        finally:
            conn.close()

    def count_reservations(self) -> int:
        conn = open_wal_connection(self._db_path)
        try:
            row = conn.execute("SELECT COUNT(*) AS n FROM substitution_reservations").fetchone()
            return int(row["n"])
        finally:
            conn.close()

    @staticmethod
    def _reservation_row_to_dict(row: Any, *, reused: bool) -> dict[str, Any]:
        return {
            "reservation_id": str(row["reservation_id"]),
            "order_id": str(row["order_id"]),
            "idempotency_key": str(row["idempotency_key"]),
            "blocked_lot_code": str(row["blocked_lot_code"]),
            "replacement_sku": str(row["replacement_sku"]),
            "replacement_lot": str(row["replacement_lot"]),
            "created_at_utc": str(row["created_at_utc"]),
            "consumed_by_receipt_id": str(row["consumed_by_receipt_id"]),
            "reused": reused,
        }

    @staticmethod
    def utc_now_iso() -> str:
        return datetime.now(timezone.utc).isoformat()
