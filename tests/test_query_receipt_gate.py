"""Tests for the per-order query receipt gate: idempotency, recalls, rework scope, and windows."""

from __future__ import annotations

import copy
from pathlib import Path
import tempfile
import threading
import unittest

from musical_reed_query.core import ReedDomainError
from musical_reed_query.pipeline import ReedQueryPipeline, _diff_affected_lot_codes
from musical_reed_query.query_receipt_gate import (
    QueryReceiptService,
    ReceiptStatus,
    ReworkScope,
    SqliteReceiptStore,
)

RECALLED_LOT_QUERY = "Vandoren Traditional 3.5 Bb Clarinet LOT-VR-2021Q4"
EVAL_AT = "2026-06-01T00:00:00Z"


class TestQueryReceiptGate(unittest.TestCase):
    """Receipt issuance, retry reuse, substitution reservation, and voucher evidence."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.pipe = ReedQueryPipeline(state_dir=Path(self._tmp.name))

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_every_inquiry_issues_one_receipt_with_clear_verdict_and_voucher(self) -> None:
        res = self.pipe.run_query(
            RECALLED_LOT_QUERY, query_id="Q-1", order_id="ORD-1", evaluated_at=EVAL_AT
        )
        receipt = res["receipt"]
        self.assertTrue(res["receipt_freshly_issued"])
        self.assertEqual(receipt["status"], ReceiptStatus.BLOCKED.value)
        self.assertIsNotNone(receipt["block_ticket"])
        voucher = receipt["substitution_voucher"]
        self.assertIsNotNone(voucher)
        self.assertEqual(voucher["blocked_lot_code"], "LOT-VR-2021Q4")
        self.assertEqual(voucher["replacement_lot"], "LOT-VT-2026Q2")
        self.assertIsNotNone(voucher["source_rule_window"])

        clean = self.pipe.run_query(
            "Vandoren V12 3.0 Bb Clarinet LOT-V12-2026Q1",
            query_id="Q-2",
            order_id="ORD-2",
            evaluated_at=EVAL_AT,
        )
        self.assertEqual(clean["receipt"]["status"], ReceiptStatus.ORDERABLE.value)
        self.assertIsNone(clean["receipt"]["substitution_voucher"])
        self.assertTrue(clean["receipt"]["recommended_skus"])

    def test_retry_reuses_first_receipt_no_duplicate_ticket_or_reservation(self) -> None:
        first = self.pipe.run_query(
            RECALLED_LOT_QUERY, query_id="Q-1", order_id="ORD-1", evaluated_at=EVAL_AT
        )
        retry = self.pipe.run_query(
            RECALLED_LOT_QUERY, query_id="Q-1-RETRY", order_id="ORD-1", evaluated_at=EVAL_AT
        )
        third = self.pipe.run_query(
            RECALLED_LOT_QUERY, query_id="Q-1-RETRY-2", order_id="ORD-1", evaluated_at=EVAL_AT
        )

        self.assertEqual(first["receipt"]["receipt_id"], retry["receipt"]["receipt_id"])
        self.assertEqual(first["receipt"]["receipt_id"], third["receipt"]["receipt_id"])
        self.assertFalse(retry["receipt_freshly_issued"])
        self.assertTrue(retry["retry_reused"])
        self.assertIn("RETRY_REUSED_FIRST_RECEIPT", retry["receipt"]["diagnostics"])
        # Exactly one substitution batch is occupied regardless of retry count.
        self.assertEqual(self.pipe.receipts.reservation_count(), 1)
        reservation = self.pipe.receipts.list_reservations()[0]
        self.assertEqual(reservation["replacement_lot"], "LOT-VT-2026Q2")
        # Only the first inquiry is written to the hash-chained ledger.
        query_rows = [
            e for e in self.pipe.ledger.recent_entries(limit=100) if e["kind"] == "QUERY_REWRITE"
        ]
        self.assertEqual(len(query_rows), 1)
        # The block ticket is shared verbatim, never regenerated.
        self.assertEqual(
            first["receipt"]["block_ticket"], retry["receipt"]["block_ticket"]
        )

    def test_distinct_orders_get_distinct_receipts_and_reservations(self) -> None:
        a = self.pipe.run_query(
            RECALLED_LOT_QUERY, query_id="Q-A", order_id="ORD-A", evaluated_at=EVAL_AT
        )
        b = self.pipe.run_query(
            RECALLED_LOT_QUERY, query_id="Q-B", order_id="ORD-B", evaluated_at=EVAL_AT
        )
        self.assertNotEqual(a["receipt"]["receipt_id"], b["receipt"]["receipt_id"])
        self.assertEqual(self.pipe.receipts.reservation_count(), 2)

    def test_concurrent_identical_inquiries_share_one_receipt_and_ledger_row(self) -> None:
        outcomes: list[tuple[str, int | None, bool]] = []
        errors: list[Exception] = []

        def worker(idx: int) -> None:
            try:
                res = self.pipe.run_query(
                    RECALLED_LOT_QUERY,
                    query_id=f"Q-C{idx}",
                    order_id="ORD-CONC",
                    evaluated_at=EVAL_AT,
                )
                outcomes.append(
                    (
                        res["receipt"]["receipt_id"],
                        res["ledger_seq_id"],
                        res["receipt_freshly_issued"],
                    )
                )
            except Exception as exc:  # pragma: no cover - failure path
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        self.assertEqual(errors, [])
        self.assertEqual(len({item[0] for item in outcomes}), 1)
        self.assertEqual(sum(1 for item in outcomes if item[2]), 1)
        self.assertEqual(sum(1 for item in outcomes if item[1] is not None), 1)
        self.assertEqual(self.pipe.receipts.reservation_count(), 1)
        query_rows = [
            e for e in self.pipe.ledger.recent_entries(limit=100) if e["kind"] == "QUERY_REWRITE"
        ]
        self.assertEqual(len(query_rows), 1)
        self.assertTrue(self.pipe.ledger.verify_integrity().valid)


class TestLotAuthoritativeGuard(unittest.TestCase):
    """A recalled lot code blocks even when the inquiry carries the wrong cut/SKU."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.pipe = ReedQueryPipeline(state_dir=Path(self._tmp.name))

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_recalled_lot_with_wrong_cut_cannot_bypass_gate(self) -> None:
        # LOT-VR-2021Q4 is a recalled Vandoren Traditional 3.5 lot; the query mislabels the cut V12.
        res = self.pipe.run_query(
            "Vandoren V12 3.5 Bb Clarinet LOT-VR-2021Q4",
            query_id="Q-WRONG-CUT",
            order_id="ORD-WRONG",
            evaluated_at=EVAL_AT,
        )
        decision = res["lot_gate_decision"]
        self.assertTrue(decision["blocked"])
        self.assertEqual(decision["lot_code"], "LOT-VR-2021Q4")
        self.assertIn(
            "LOT_RECALL_SKU_MISMATCH_BLOCKED",
            " ".join(decision["diagnostics"]),
        )
        self.assertEqual(res["receipt"]["status"], ReceiptStatus.BLOCKED.value)
        self.assertEqual(
            res["receipt"]["substitution_voucher"]["replacement_lot"], "LOT-VT-2026Q2"
        )

    def test_clean_lot_with_any_cut_stays_orderable(self) -> None:
        res = self.pipe.run_query(
            "Vandoren V12 3.0 Bb Clarinet LOT-V12-2026Q1",
            query_id="Q-CLEAN",
            order_id="ORD-CLEAN",
            evaluated_at=EVAL_AT,
        )
        self.assertFalse(res["lot_gate_decision"]["blocked"])
        self.assertEqual(res["receipt"]["status"], ReceiptStatus.ORDERABLE.value)


class TestLateRecallReconfirm(unittest.TestCase):
    """Recall records effective after the original inquiry block at re-confirmation time."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.pipe = ReedQueryPipeline(state_dir=Path(self._tmp.name))
        self.t1 = "2026-03-01T00:00:00Z"
        self.effective = "2026-06-01T00:00:00Z"
        self.query = "Vandoren V12 3.0 Bb Clarinet LOT-V12-2026Q1"
        self.initial = self.pipe.run_query(
            self.query, query_id="Q-LATE", order_id="ORD-LATE", evaluated_at=self.t1
        )
        self._deploy_late_recall()

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _deploy_late_recall(self) -> None:
        payload = copy.deepcopy(self.pipe.publisher.active_edition().payload)
        recall = {
            "lot_code": "LOT-V12-2026Q1",
            "brand": "vandoren",
            "cut": "v12",
            "instrument": "bb_clarinet",
            "sku_id": "VAN-V12-BBC-3.0",
            "disposition": "BLOCKED_RECALL",
            "reason": "Late adhesive recall",
            "replacement_sku": "VAN-V12-BBC-3.0",
            "replacement_lot": "LOT-V12-2026Q2",
            "valid_from": self.effective,
            "valid_until": "2030-01-01T00:00:00Z",
            "priority": 100,
        }
        payload["lots"] = list(payload["lots"]) + [recall]
        self.pipe.deploy_edition(
            edition_id="ed-late-recall",
            expected_version=1,
            payload_override={"lots": payload["lots"]},
            notes="late recall",
        )

    def test_pre_effective_reconfirm_keeps_order_open(self) -> None:
        out = self.pipe.reconfirm_order(
            order_id="ORD-LATE", recheck_at="2026-05-31T23:59:59Z"
        )
        self.assertEqual(out["receipts"][0]["status"], ReceiptStatus.ORDERABLE.value)
        # Same live receipt retained; no supersession before the rule is effective.
        live = self.pipe.receipts.get_live_by_order("ORD-LATE")
        self.assertEqual(len(live), 1)
        self.assertEqual(live[0].receipt_id, self.initial["receipt"]["receipt_id"])

    def test_reconfirm_at_effective_time_blocks_and_supersedes(self) -> None:
        out = self.pipe.reconfirm_order(order_id="ORD-LATE", recheck_at=self.effective)
        receipt = out["receipts"][0]
        self.assertEqual(receipt["status"], ReceiptStatus.BLOCKED.value)
        self.assertIn("RECONFIRM_LATE_RECALL_BLOCKED", receipt["diagnostics"][0])
        self.assertEqual(receipt["substitution_voucher"]["replacement_lot"], "LOT-V12-2026Q2")
        # The original receipt is preserved as superseded history, the new one is the live row.
        live = self.pipe.receipts.get_live_by_order("ORD-LATE")
        self.assertEqual(len(live), 1)
        self.assertEqual(live[0].status, ReceiptStatus.BLOCKED)
        self.assertNotEqual(live[0].receipt_id, self.initial["receipt"]["receipt_id"])
        self.assertTrue(self.pipe.ledger.verify_integrity().valid)


class TestRollbackReceiptRework(unittest.TestCase):
    """Wrong-dictionary rollback: bounded rework corrects bad releases without touching history."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.pipe = ReedQueryPipeline(state_dir=Path(self._tmp.name))
        self.t = "2026-06-01T00:00:00Z"
        self.q_lot = "Vandoren V12 3.0 Bb Clarinet LOT-V12-2026Q1"
        self.q_other = "Vandoren V12 3.5 Bb Clarinet LOT-V12-2026Q2"
        base = copy.deepcopy(self.pipe.publisher.active_edition().payload)
        self.recall = {
            "lot_code": "LOT-V12-2026Q1",
            "brand": "vandoren",
            "cut": "v12",
            "instrument": "bb_clarinet",
            "sku_id": "VAN-V12-BBC-3.0",
            "disposition": "BLOCKED_RECALL",
            "reason": "real recall",
            "replacement_sku": "VAN-V12-BBC-3.0",
            "replacement_lot": "LOT-V12-2026Q2",
            "valid_from": "2026-01-01T00:00:00Z",
            "valid_until": "2030-01-01T00:00:00Z",
            "priority": 100,
        }
        good = copy.deepcopy(base)
        good["lots"] = list(base["lots"]) + [self.recall]
        # Unrelated order on a lot never touched by the bad edition.
        self.pipe.run_query(self.q_other, query_id="QO1", order_id="ORD-UNRELATED", evaluated_at=self.t)
        self.pipe.deploy_edition(
            edition_id="ed-recall-v2",
            expected_version=1,
            payload_override={"lots": good["lots"]},
        )
        # Correctly blocked receipt under v2.
        self.pipe.run_query(self.q_lot, query_id="QB1", order_id="ORD-BLOCKED", evaluated_at=self.t)
        # Wrong edition v3 drops the recall -> erroneous release.
        wrong = copy.deepcopy(self.pipe.publisher.active_edition().payload)
        wrong["lots"] = [lot for lot in wrong["lots"] if lot["lot_code"] != "LOT-V12-2026Q1"]
        self.pipe.deploy_edition(
            edition_id="ed-wrong-v3",
            expected_version=2,
            payload_override={"lots": wrong["lots"]},
        )
        self.erroneous = self.pipe.run_query(
            self.q_lot, query_id="QW1", order_id="ORD-ERRONEOUS", evaluated_at=self.t
        )
        self.assertEqual(self.erroneous["receipt"]["status"], ReceiptStatus.ORDERABLE.value)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_affected_lots_only_corrects_bad_release_and_preserves_unrelated_history(self) -> None:
        result = self.pipe.rollback_edition(
            expected_version=3, rework_scope=ReworkScope.AFFECTED_LOTS_ONLY
        )
        remediation = result["receipt_remediation"]
        self.assertEqual(remediation["rework_scope"], ReworkScope.AFFECTED_LOTS_ONLY.value)
        self.assertEqual(remediation["affected_lot_codes"], ["LOT-V12-2026Q1"])
        self.assertEqual(remediation["corrected_from_orderable_to_blocked"], 1)
        # Only receipts touching the affected lot are candidates; the unrelated order is excluded.
        self.assertEqual(remediation["candidate_receipt_count"], 2)
        self.assertEqual(remediation["unaffected_receipt_count"], 1)

        fixed = self.pipe.receipts.get_live_by_order("ORD-ERRONEOUS")[0]
        self.assertEqual(fixed.status, ReceiptStatus.BLOCKED)
        self.assertEqual(fixed.substitution_voucher.replacement_lot, "LOT-V12-2026Q2")

        unrelated = self.pipe.receipts.get_live_by_order("ORD-UNRELATED")[0]
        self.assertEqual(unrelated.status, ReceiptStatus.ORDERABLE)
        self.assertEqual(unrelated.diagnostics, ())
        self.assertTrue(self.pipe.ledger.verify_integrity().valid)

    def test_full_recompute_touches_every_live_receipt(self) -> None:
        remediation = self.pipe.rollback_edition(
            expected_version=3, rework_scope=ReworkScope.FULL
        )["receipt_remediation"]
        self.assertEqual(remediation["rework_scope"], ReworkScope.FULL.value)
        self.assertEqual(remediation["candidate_receipt_count"], 3)
        self.assertEqual(remediation["unaffected_receipt_count"], 0)
        self.assertEqual(remediation["corrected_from_orderable_to_blocked"], 1)
        self.assertTrue(self.pipe.ledger.verify_integrity().valid)

    def test_no_erroneous_orderable_receipt_remains_live_after_rollback(self) -> None:
        self.pipe.rollback_edition(expected_version=3, rework_scope=ReworkScope.AFFECTED_LOTS_ONLY)
        for receipt in self.pipe.receipts._store.list_live_receipts():
            if receipt.order_id == "ORD-ERRONEOUS":
                self.assertEqual(receipt.status, ReceiptStatus.BLOCKED)


class TestInvertedWindowRejection(unittest.TestCase):
    """Editions carrying inverted lot validity windows are rejected before commit."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.pipe = ReedQueryPipeline(state_dir=Path(self._tmp.name))

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_deploy_with_inverted_window_rejected_422(self) -> None:
        payload = copy.deepcopy(self.pipe.publisher.active_edition().payload)
        bad_lot = {
            "lot_code": "LOT-INVERTED",
            "brand": "vandoren",
            "cut": "v12",
            "instrument": "bb_clarinet",
            "sku_id": "VAN-V12-BBC-3.0",
            "disposition": "BLOCKED_RECALL",
            "reason": "bad window",
            "replacement_sku": "VAN-V12-BBC-3.0",
            "replacement_lot": "LOT-V12-2026Q2",
            "valid_from": "2030-01-01T00:00:00Z",
            "valid_until": "2026-01-01T00:00:00Z",
            "priority": 100,
        }
        payload["lots"] = list(payload["lots"]) + [bad_lot]
        before = self.pipe.publisher.active_edition()
        with self.assertRaises(ReedDomainError) as ctx:
            self.pipe.deploy_edition(
                edition_id="ed-inverted",
                expected_version=1,
                payload_override={"lots": payload["lots"]},
            )
        self.assertEqual(ctx.exception.error_code, "ERR_INVALID_LOT_WINDOW")
        self.assertEqual(ctx.exception.http_status, 422)
        # The bad edition never commits and the active pointer is unchanged.
        self.assertEqual(self.pipe.publisher.active_edition().version_num, before.version_num)
        self.assertEqual(self.pipe.publisher.active_edition().edition_id, before.edition_id)

    def test_valid_window_edition_still_deploys(self) -> None:
        payload = copy.deepcopy(self.pipe.publisher.active_edition().payload)
        ok_lot = {
            "lot_code": "LOT-VALID-NEW",
            "brand": "vandoren",
            "cut": "v12",
            "instrument": "bb_clarinet",
            "sku_id": "VAN-V12-BBC-3.0",
            "disposition": "BLOCKED_RECALL",
            "reason": "ok window",
            "replacement_sku": "VAN-V12-BBC-3.0",
            "replacement_lot": "LOT-V12-2026Q2",
            "valid_from": "2026-01-01T00:00:00Z",
            "valid_until": "2030-01-01T00:00:00Z",
            "priority": 100,
        }
        payload["lots"] = list(payload["lots"]) + [ok_lot]
        outcome = self.pipe.deploy_edition(
            edition_id="ed-valid",
            expected_version=1,
            payload_override={"lots": payload["lots"]},
        )
        self.assertEqual(outcome.edition.version_num, 2)


class TestReceiptStorePersistence(unittest.TestCase):
    """Store-level idempotency and live-key uniqueness guarantees."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.store = SqliteReceiptStore(Path(self._tmp.name) / "receipts.sqlite")
        self.svc = QueryReceiptService(Path(self._tmp.name) / "receipts.sqlite")

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_idempotency_key_is_deterministic(self) -> None:
        kwargs = dict(
            order_id="ORD-9",
            raw_text="Vandoren V12 3.0",
            requested_lot="lot-x",
            evaluated_at="2026-06-01T00:00:00Z",
            mouthpiece_tip_mm=1.12,
            mouthpiece_facing="medium",
            target_timbre="dark_warm",
        )
        k1 = QueryReceiptService.build_idempotency_key(**kwargs)
        k2 = QueryReceiptService.build_idempotency_key(**{**kwargs, "requested_lot": "LOT-X"})
        self.assertEqual(k1, k2)
        k3 = QueryReceiptService.build_idempotency_key(**{**kwargs, "order_id": "ORD-10"})
        self.assertNotEqual(k1, k3)

    def test_issue_twice_returns_same_receipt(self) -> None:
        decision = {
            "blocked": True,
            "disposition": "BLOCKED_RECALL",
            "lot_code": "LOT-X",
            "sku_id": "SKU-1",
            "evaluated_at_utc": "2026-06-01T00:00:00+00:00",
            "edition_id": "ed-1",
            "config_hash": "h-1",
            "reason": "recall",
            "replacement_sku": "SKU-2",
            "replacement_lot": "LOT-Y",
            "matched_window": ["2026-01-01T00:00:00+00:00", "2030-01-01T00:00:00+00:00"],
        }
        common = dict(
            idempotency_key="IDEMP:ORD-9:abc",
            order_id="ORD-9",
            query_id="Q-9",
            evaluated_at_utc="2026-06-01T00:00:00+00:00",
            edition_id="ed-1",
            config_hash="h-1",
            lot_decision=decision,
            recommended_skus=["SKU-2"],
            is_ood=False,
            request_fingerprint="fp-1",
        )
        r1, fresh1, res1 = self.svc.issue_receipt(**common)
        r2, fresh2, res2 = self.svc.issue_receipt(**common)
        self.assertTrue(fresh1)
        self.assertFalse(fresh2)
        self.assertEqual(r1.receipt_id, r2.receipt_id)
        self.assertIsNotNone(res1)
        self.assertIsNone(res2)
        self.assertEqual(self.svc.reservation_count(), 1)


class TestAffectedLotDiff(unittest.TestCase):
    """The rework boundary is the rule-content diff between the wrong and restored editions."""

    @staticmethod
    def _rule(lot: str, *, window: str = "2026-01-01T00:00:00Z") -> dict:
        return {
            "lot_code": lot,
            "brand": "vandoren",
            "cut": "v12",
            "instrument": "bb_clarinet",
            "sku_id": f"SKU-{lot}",
            "disposition": "BLOCKED_RECALL",
            "reason": "r",
            "replacement_sku": "SKU-R",
            "replacement_lot": "LOT-R",
            "valid_from": window,
            "valid_until": "2030-01-01T00:00:00Z",
            "priority": 100,
        }

    def test_dropped_added_and_modified_rules_all_count_as_affected(self) -> None:
        restored = {"lots": [self._rule("LOT-A"), self._rule("LOT-B"), self._rule("LOT-C")]}
        wrong = {
            "lots": [
                # LOT-A dropped (missing recall); LOT-B identical in both -> unaffected;
                # LOT-C window modified; LOT-D only present in the wrong edition.
                self._rule("LOT-B"),
                self._rule("LOT-C", window="2027-01-01T00:00:00Z"),
                self._rule("LOT-D"),
            ]
        }
        affected = _diff_affected_lot_codes(wrong_payload=wrong, restored_payload=restored)
        self.assertEqual(affected, ("LOT-A", "LOT-C", "LOT-D"))

    def test_identical_rule_sets_yield_no_affected_lots(self) -> None:
        restored = {"lots": [self._rule("LOT-A"), self._rule("LOT-B")]}
        wrong = {"lots": [self._rule("LOT-B"), self._rule("LOT-A")]}
        self.assertEqual(
            _diff_affected_lot_codes(wrong_payload=wrong, restored_payload=restored), ()
        )


if __name__ == "__main__":
    unittest.main()
