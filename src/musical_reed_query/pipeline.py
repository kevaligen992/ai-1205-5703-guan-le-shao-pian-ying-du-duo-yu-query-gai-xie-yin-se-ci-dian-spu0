"""End-to-end orchestration pipeline connecting all seven reed query subpackages."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path
from typing import Any

from musical_reed_query.cane_cut_normalizer import CaneCutNormalizerService
from musical_reed_query.core import (
    canonical_json_hash,
    load_json_asset,
    project_root_dir,
    resolve_state_dir,
)
from musical_reed_query.discontinued_lot_gate import DiscontinuedLotGateService
from musical_reed_query.mouthpiece_syngraph import (
    CatalogSkuNode,
    MouthpieceSyngraphService,
    RewriteEdge,
)
from musical_reed_query.reed_dict_publisher import (
    EditionDeployOutcome,
    ReedDictPublisherService,
)
from musical_reed_query.reed_rewrite_ledger import (
    EditionTransitionEvent,
    ReedRewriteLedgerService,
    RewriteLedgerRecord,
)
from musical_reed_query.reed_strength_lexer import ReedStrengthLexerService
from musical_reed_query.query_receipt_gate import (
    QueryReceiptService,
    ReworkScope,
)
from musical_reed_query.timbre_logit_scorer import TimbreLogitScorerService
from musical_reed_query.timbre_logit_scorer.acoustic_calibrator import (
    decimal_logsumexp_oracle,
    fit_temperature_scaling,
    stabilized_logsumexp,
)


class ReedQueryPipeline:
    """Coordinates lexical analysis, cane normalization, graph rewrite, lot gating, timbre scoring, and WAL audit."""

    def __init__(
        self,
        *,
        state_dir: str | Path | None = None,
        config_path: str | Path | None = None,
        catalog_path: str | Path | None = None,
        lots_path: str | Path | None = None,
    ) -> None:
        root = project_root_dir()
        self.state_dir = resolve_state_dir(state_dir)
        self.policy_cfg = load_json_asset(config_path or (root / "configs" / "reed_policy.json"))
        self.catalog_data = load_json_asset(catalog_path or (root / "sample_data" / "reed_catalog_v2.json"))
        self.lots_data = load_json_asset(lots_path or (root / "sample_data" / "discontinued_lots.json"))

        self._sku_index: dict[str, dict[str, Any]] = {
            str(item["sku_id"]): item for item in self.catalog_data.get("catalog_skus", ())
        }

        nodes = [
            CatalogSkuNode(
                sku_id=str(item["sku_id"]),
                brand=str(item["brand"]),
                cut=str(item["cut"]),
                cut_style=str(item["cut_style"]),
                instrument=str(item["instrument"]),
                label_strength=float(item["label_strength"]),
                stiffness_index=float(item["stiffness_index"]),
                tip_opening_min_mm=float(item["tip_opening_min_mm"]),
                tip_opening_max_mm=float(item["tip_opening_max_mm"]),
                facing_length=str(item["facing_length"]),
                timbre_vector=tuple(float(v) for v in item["timbre_vector"]),
                active_lot=str(item.get("active_lot", "")),
            )
            for item in self.catalog_data.get("catalog_skus", ())
        ]
        edges = [
            RewriteEdge(
                src=str(e["src"]),
                dst=str(e["dst"]),
                weight=float(e["weight"]),
                reason=str(e.get("reason", "cross_brand_step")),
            )
            for e in self.catalog_data.get("rewrite_edges", ())
        ]

        allowed_cuts = {
            k: tuple(v)
            for k, v in self.policy_cfg.get("default_cut_compatibility", {}).items()
        } or None

        self.lexer = ReedStrengthLexerService()
        self.normalizer = CaneCutNormalizerService()
        self.syngraph = MouthpieceSyngraphService(
            nodes,
            edges,
            edition_id=str(self.policy_cfg.get("edition_id", "reed-lexicon-2026.01")),
            beam_width=int(self.policy_cfg.get("beam_width", 4)),
            max_hops=int(self.policy_cfg.get("max_rewrite_hops", 3)),
            length_alpha=float(self.policy_cfg.get("length_penalty_alpha", 0.65)),
            ngram_size=int(self.policy_cfg.get("no_repeat_ngram_size", 2)),
            max_step_delta=float(self.policy_cfg.get("max_stiffness_step", 0.45)),
            max_total_drift=float(self.policy_cfg.get("max_total_stiffness_drift", 0.38)),
            allowed_cuts=allowed_cuts,
        )
        self.lot_gate = DiscontinuedLotGateService.from_raw_records(
            list(self.lots_data.get("lots", ())),
            edition_id=str(self.policy_cfg.get("edition_id", "reed-lexicon-2026.01")),
        )
        self.timbre_scorer = TimbreLogitScorerService(
            edition_id=str(self.policy_cfg.get("edition_id", "reed-lexicon-2026.01")),
            temperature=float(self.policy_cfg.get("temperature", 1.35)),
            ood_energy_threshold=float(self.policy_cfg.get("ood_energy_threshold", -1.45)),
            ood_distance_threshold=float(self.policy_cfg.get("ood_distance_threshold", 3.2)),
        )
        self.ledger = ReedRewriteLedgerService(self.state_dir / "reed_ledger.sqlite")
        self.receipts = QueryReceiptService(self.state_dir / "query_receipts.sqlite")
        self.rework_scope = ReworkScope(
            str(self.policy_cfg.get("receipt_rework_scope", "AFFECTED_LOTS_ONLY")).upper()
        )
        self.publisher = ReedDictPublisherService(
            self.state_dir / "reed_editions.sqlite",
            syngraph=self.syngraph,
            lot_gate=self.lot_gate,
            timbre_scorer=self.timbre_scorer,
            ledger=self.ledger,
        )

        initial_payload = {
            "policy": self.policy_cfg,
            "catalog_skus": self.catalog_data.get("catalog_skus", ()),
            "rewrite_edges": self.catalog_data.get("rewrite_edges", ()),
            "lots": self.lots_data.get("lots", ()),
        }
        self.publisher.seed_initial(
            edition_id=str(self.policy_cfg.get("edition_id", "reed-lexicon-2026.01")),
            payload=initial_payload,
            notes="bootstrap_initial_lexicon",
        )

    def _compute_lexical_coverage(self, lexed: Any) -> float:
        score = 0.0
        if lexed.brand is not None:
            score += 0.30
        if lexed.cut is not None:
            score += 0.25
        if lexed.instrument is not None:
            score += 0.30
        if lexed.strength_value is not None:
            score += 0.15
        if lexed.brand is None and lexed.cut is None and lexed.instrument is None:
            return 0.0
        return round(min(1.0, score), 4)

    def _evaluate_query_lot(self, *, lot_code: str, source_sku: str, evaluated_at: Any) -> Any:
        """Lot-authoritative verdict: an explicitly queried lot is blocked even if its cut/SKU is wrong.

        The lot gate is evaluated on the lot code itself so a misspelled cut cannot bypass a
        recall; the SKU is still supplied for diagnostics but never downgrades a lot-level block.
        """
        decision = self.lot_gate.evaluate_lot(
            lot_code=lot_code,
            sku_id=source_sku or "",
            evaluated_at=evaluated_at,
        )
        return decision

    def run_query(
        self,
        raw_text: str,
        *,
        query_id: str = "Q-ADHOC",
        order_id: str | None = None,
        mouthpiece_tip_mm: float | None = None,
        mouthpiece_facing: str | None = None,
        target_timbre: str | None = None,
        requested_lot: str = "",
        evaluated_at: str | datetime | None = None,
        record_ledger: bool = True,
    ) -> dict[str, Any]:
        """Execute the full multilingual reed query rewrite, lot gate, and timbre calibration chain.

        Exactly one receipt is issued per order inquiry. Retries carrying the same order/request
        reuse the first receipt: no duplicate block ticket is generated and no additional
        substitution batch is reserved.
        """
        active_ed = self.publisher.active_edition()
        resolved_order_id = (order_id or query_id or "Q-ADHOC").strip().upper()
        idempotency_key = QueryReceiptService.build_idempotency_key(
            order_id=resolved_order_id,
            raw_text=raw_text,
            requested_lot=requested_lot,
            evaluated_at=evaluated_at,
            mouthpiece_tip_mm=mouthpiece_tip_mm,
            mouthpiece_facing=mouthpiece_facing,
            target_timbre=target_timbre,
        )
        request_fingerprint = QueryReceiptService.build_request_fingerprint(
            raw_text=raw_text,
            requested_lot=requested_lot,
            evaluated_at=evaluated_at,
            mouthpiece_tip_mm=mouthpiece_tip_mm,
            mouthpiece_facing=mouthpiece_facing,
            target_timbre=target_timbre,
        )

        lexed = self.lexer.analyze(raw_text)
        lex_cov = self._compute_lexical_coverage(lexed)

        normalized = self.normalizer.normalize(
            brand=lexed.brand,
            cut=lexed.cut,
            instrument=lexed.instrument,
            strength_value=lexed.strength_value,
            mouthpiece_tip_mm=mouthpiece_tip_mm,
            mouthpiece_facing=mouthpiece_facing or lexed.facing_hint,
        )

        rewrite_res = self.syngraph.rewrite(
            brand=normalized.brand,
            cut=normalized.cut,
            instrument=normalized.instrument,
            stiffness_index=normalized.stiffness_index,
            mouthpiece_tip_mm=mouthpiece_tip_mm,
        )

        query_lot = requested_lot.strip().upper() or (lexed.lot_codes[0] if lexed.lot_codes else "")
        query_lot_decision = self._evaluate_query_lot(
            lot_code=query_lot,
            source_sku=rewrite_res.source_sku or "",
            evaluated_at=evaluated_at,
        )

        blocked_tickets: list[dict[str, Any]] = []
        if query_lot_decision.blocked or query_lot_decision.disposition.value != "ALLOWED":
            blocked_tickets.append(query_lot_decision.to_dict())

        # Filter rewrite candidates through lot gate and collect SKU vectors for timbre scoring
        candidate_dicts: list[dict[str, Any]] = []
        for cand in rewrite_res.candidates:
            sku_meta = self._sku_index.get(cand.target_sku)
            if sku_meta is None:
                continue
            cand_lot = str(sku_meta.get("active_lot", ""))
            cand_lot_decision = self.lot_gate.evaluate_lot(
                lot_code=cand_lot,
                sku_id=cand.target_sku,
                evaluated_at=evaluated_at,
            )
            if cand_lot_decision.blocked:
                blocked_tickets.append(cand_lot_decision.to_dict())
                continue
            candidate_dicts.append(
                {
                    "sku_id": cand.target_sku,
                    "stiffness_index": float(sku_meta["stiffness_index"]),
                    "timbre_vector": sku_meta["timbre_vector"],
                    "rewrite_path": list(cand.path),
                    "rewrite_score": cand.normalized_score,
                    "active_lot": cand_lot,
                }
            )

        resolved_timbre = target_timbre or (lexed.timbre_hints[0] if lexed.timbre_hints else "balanced_orchestral")
        timbre_res = self.timbre_scorer.score_candidates(
            target_timbre=resolved_timbre,
            target_stiffness=normalized.stiffness_index,
            candidates=candidate_dicts,
            lexical_coverage=lex_cov,
        )

        final_recs: list[dict[str, Any]] = []
        if not timbre_res.is_ood:
            cand_by_sku = {c["sku_id"]: c for c in candidate_dicts}
            for item in timbre_res.ranked_candidates:
                meta = cand_by_sku.get(item.sku_id, {})
                final_recs.append(
                    {
                        "sku_id": item.sku_id,
                        "calibrated_prob": round(item.calibrated_prob, 6),
                        "timbre_alignment": round(item.timbre_alignment, 4),
                        "rewrite_path": meta.get("rewrite_path", [item.sku_id]),
                        "active_lot": meta.get("active_lot", ""),
                    }
                )

        top_sku = final_recs[0]["sku_id"] if final_recs else None
        recommended_skus = tuple(item["sku_id"] for item in final_recs)
        request_context = {
            "raw_text": raw_text,
            "requested_lot": query_lot,
            "evaluated_at": query_lot_decision.evaluated_at_utc,
            "mouthpiece_tip_mm": mouthpiece_tip_mm,
            "mouthpiece_facing": mouthpiece_facing or (lexed.facing_hint if lexed else None),
            "target_timbre": target_timbre
            or (lexed.timbre_hints[0] if lexed.timbre_hints else "balanced_orchestral"),
            "source_sku": rewrite_res.source_sku or "",
            "query_id": query_id,
            "order_id": resolved_order_id,
        }
        # The store is the authority on whether this is a genuine first issue or a retry/race.
        receipt, freshly_issued, reservation = self.receipts.issue_receipt(
            idempotency_key=idempotency_key,
            order_id=resolved_order_id,
            query_id=query_id,
            evaluated_at_utc=query_lot_decision.evaluated_at_utc,
            edition_id=active_ed.edition_id,
            config_hash=active_ed.config_hash,
            lot_decision=query_lot_decision.to_dict(),
            recommended_skus=recommended_skus,
            is_ood=timbre_res.is_ood,
            request_fingerprint=request_fingerprint,
            request_context=request_context,
            ledger_seq_id=None,
        )
        # Only the thread/request that actually created the receipt writes the hash-chained audit
        # row; concurrent retries and ordinary retries append nothing and reuse the first receipt.
        ledger_entry = None
        if record_ledger and freshly_issued:
            ledger_entry = self.ledger.record_query_rewrite(
                RewriteLedgerRecord(
                    query_id=query_id,
                    raw_query=raw_text,
                    edition_id=active_ed.edition_id,
                    config_hash=active_ed.config_hash,
                    top_target_sku=top_sku,
                    blocked_lot_code=query_lot or None,
                    lot_blocked=query_lot_decision.blocked,
                    is_ood=timbre_res.is_ood,
                    free_energy=timbre_res.free_energy,
                    payload={
                        "query_id": query_id,
                        "order_id": resolved_order_id,
                        "idempotency_key": idempotency_key,
                        "receipt_id": receipt.receipt_id,
                        "detected_language": lexed.detected_language,
                        "normalized_stiffness": round(normalized.stiffness_index, 4),
                        "top_target_sku": top_sku,
                        "lot_blocked": query_lot_decision.blocked,
                        "is_ood": timbre_res.is_ood,
                    },
                )
            )
        ledger_seq_id = ledger_entry["seq_id"] if ledger_entry else receipt.ledger_seq_id

        return {
            "query_id": query_id,
            "order_id": resolved_order_id,
            "idempotency_key": idempotency_key,
            "receipt": receipt.to_dict(),
            "receipt_freshly_issued": freshly_issued,
            "retry_reused": not freshly_issued,
            "substitution_reservation": reservation,
            "edition_id": active_ed.edition_id,
            "config_hash": active_ed.config_hash,
            "lexical_coverage": lex_cov,
            "lexed": lexed.to_dict(),
            "normalized_profile": normalized.to_dict(),
            "rewrite_graph": rewrite_res.to_dict(),
            "lot_gate_decision": query_lot_decision.to_dict(),
            "discontinued_block_tickets": blocked_tickets,
            "timbre_scoring": timbre_res.to_dict(),
            "final_recommendations": final_recs,
            "ledger_seq_id": ledger_seq_id,
        }

    def deploy_edition(
        self,
        *,
        edition_id: str,
        expected_version: int,
        payload_override: dict[str, Any] | None = None,
        notes: str = "",
    ) -> EditionDeployOutcome:
        """Publish a new dictionary edition with optimistic locking and downstream cache invalidation."""
        base_payload = dict(self.publisher.active_edition().payload)
        if payload_override:
            base_payload.update(payload_override)
        return self.publisher.deploy_edition(
            edition_id=edition_id,
            payload=base_payload,
            expected_version=expected_version,
            notes=notes,
        )

    def rollback_edition(
        self,
        *,
        expected_version: int,
        target_version: int | None = None,
        remediate_receipts: bool = True,
        rework_scope: ReworkScope | None = None,
    ) -> dict[str, Any]:
        """Roll back to a prior edition, invalidate caches, and rework receipts within the set boundary.

        The rework boundary is configurable via ``rework_scope`` or the policy's
        ``receipt_rework_scope``: full recompute vs. only the lots whose rules differ between the
        rolled-back (wrong) edition and the restored target. Unrelated historical receipts are
        never overturned.
        """
        active_before = self.publisher.active_edition()
        target_record = self._resolve_rollback_target(target_version)
        affected_lot_codes = _diff_affected_lot_codes(
            wrong_payload=active_before.payload,
            restored_payload=target_record.payload,
        )
        outcome = self.publisher.rollback_edition(
            expected_version=expected_version,
            target_version=target_version,
        )
        restored = self.publisher.active_edition()
        remediation = None
        if remediate_receipts:
            remediation = self.remediate_receipts_after_rollback(
                affected_lot_codes=affected_lot_codes,
                rework_scope=rework_scope or self.rework_scope,
                active_edition_id=restored.edition_id,
                active_config_hash=restored.config_hash,
            )
        return {
            "rollback": outcome.to_dict(),
            "receipt_remediation": remediation.to_dict() if remediation is not None else None,
        }

    def _resolve_rollback_target(self, target_version: int | None) -> Any:
        """Return the edition record that a rollback will restore, without mutating state."""
        editions = {record.version_num: record for record in self.publisher.list_editions()}
        if target_version is not None:
            if target_version not in editions:
                return self.publisher.active_edition()
            return editions[target_version]
        current = self.publisher.active_edition().version_num
        priors = sorted(ver for ver in editions if ver < current)
        return editions[priors[-1]] if priors else self.publisher.active_edition()

    def remediate_receipts_after_rollback(
        self,
        *,
        affected_lot_codes: tuple[str, ...] | list[str],
        rework_scope: ReworkScope,
        active_edition_id: str | None = None,
        active_config_hash: str | None = None,
    ) -> Any:
        """Re-evaluate persisted receipts under the restored edition, bounded by ``rework_scope``."""
        active = self.publisher.active_edition()
        edition_id = active_edition_id or active.edition_id
        config_hash = active_config_hash or active.config_hash

        def _lot_recheck(*, lot_code: str, sku_id: str, evaluated_at: Any) -> dict[str, Any]:
            return self.lot_gate.evaluate_lot(
                lot_code=lot_code,
                sku_id=sku_id,
                evaluated_at=evaluated_at,
            ).to_dict()

        def _lot_resolver(receipt: Any) -> tuple[str, str]:
            context = self.receipts.get_request_context(receipt.idempotency_key) or {}
            lot_code = str(context.get("requested_lot", "")).strip().upper()
            if not lot_code and receipt.block_ticket is not None:
                lot_code = str(receipt.block_ticket.get("lot_code", "")).strip().upper()
            return lot_code, str(context.get("source_sku", ""))

        return self.receipts.remediate_after_rollback(
            scope=rework_scope,
            affected_lot_codes=tuple(affected_lot_codes),
            active_edition_id=edition_id,
            active_config_hash=config_hash,
            lot_recheck=_lot_recheck,
            lot_resolver=_lot_resolver,
        )

    def reconfirm_order(self, *, order_id: str, recheck_at: str | datetime | None) -> dict[str, Any]:
        """Re-confirm an order's receipts against recall rules effective at ``recheck_at`` UTC.

        A recall arriving after the original inquiry blocks the order once it becomes effective;
        the half-open effective time is re-evaluated, so pre-effective re-confirmation stays open.
        """
        def _lot_recheck(*, lot_code: str, sku_id: str, evaluated_at: Any) -> dict[str, Any]:
            return self.lot_gate.evaluate_lot(
                lot_code=lot_code,
                sku_id=sku_id,
                evaluated_at=evaluated_at,
            ).to_dict()

        receipts = self.receipts.reconfirm_order(
            order_id=order_id.strip().upper(),
            recheck_at=recheck_at,
            lot_recheck=_lot_recheck,
        )
        active = self.publisher.active_edition()
        ledger_event = self.ledger.record_edition_transition(
            EditionTransitionEvent(
                action="RECONFIRM_ORDER",
                edition_id=active.edition_id,
                version_num=active.version_num,
                config_hash=active.config_hash,
                invalidated_caches={"receipts_reconfirmed": len(receipts)},
                actor=f"order:{order_id.strip().upper()}",
            )
        )
        return {
            "order_id": order_id.strip().upper(),
            "recheck_at": recheck_at,
            "receipts": [r.to_dict() for r in receipts],
            "ledger_seq_id": ledger_event["seq_id"],
        }

    def run_batch_demo(self, queries_path: str | Path | None = None) -> dict[str, Any]:
        """Run all realistic multilingual queries from sample_data and verify the ledger hash chain."""
        root = project_root_dir()
        q_data = load_json_asset(queries_path or (root / "sample_data" / "multilingual_queries.json"))
        results: list[dict[str, Any]] = []
        for item in q_data.get("queries", ()):
            res = self.run_query(
                str(item["raw_text"]),
                query_id=str(item["query_id"]),
                mouthpiece_tip_mm=item.get("mouthpiece_tip_mm"),
                mouthpiece_facing=item.get("mouthpiece_facing"),
                target_timbre=item.get("target_timbre"),
                requested_lot=str(item.get("requested_lot", "")),
            )
            results.append(res)
        verification = self.ledger.verify_integrity().to_dict()
        return {
            "edition": self.publisher.active_edition().to_dict(),
            "total_queries": len(results),
            "blocked_count": sum(1 for r in results if r["lot_gate_decision"]["blocked"]),
            "ood_rejected_count": sum(1 for r in results if r["timbre_scoring"]["is_ood"]),
            "results": results,
            "ledger_verification": verification,
        }

    def run_degraded_demo(self) -> dict[str, Any]:
        """Exercise all 8 edge-case traps deterministically and return verifiable diagnostics."""
        # Combining mark + fullwidth + Unicode fraction + emoji alignment
        tricky_query = "Blatt Vandoren Sta\u0308rke ３½ B-Klarinette 🎶"
        lexed = self.lexer.analyze(tricky_query)
        span_exact = self.lexer.verify_span_alignment(lexed)

        # Cycle detection via Tarjan SCC
        cycle_diag = self.syngraph.validate_graph(
            [
                RewriteEdge("VAN-V12-BBC-3.0", "DAD-RES-BBC-3.0", -0.2),
                RewriteEdge("DAD-RES-BBC-3.0", "GON-FOF-BBC-3.25", -0.2),
                RewriteEdge("GON-FOF-BBC-3.25", "VAN-V12-BBC-3.0", -0.2),
            ]
        )

        # Soft-to-hard mismatch pruning
        soft_to_hard = self.syngraph.rewrite(
            brand="rico",
            cut="orange",
            instrument="bb_clarinet",
            stiffness_index=2.18,
        )

        # Half-open UTC boundary and overlap conflict audit
        overlaps = self.lot_gate.detect_overlaps()
        at_boundary = self.lot_gate.evaluate_lot(
            lot_code="LOT-VT-LEGACY",
            sku_id="VAN-TRAD-BBC-3.0",
            evaluated_at="2025-12-31T23:59:59Z",
        )

        # Extreme ±500 logits stability vs Decimal oracle
        extreme_logits = [500.0, 498.5, -500.0]
        lse_val = stabilized_logsumexp(extreme_logits)
        lse_oracle = decimal_logsumexp_oracle(extreme_logits)
        lse_err = abs(lse_val - lse_oracle)

        # Temperature calibration ECE reduction + OOD rejection
        cal_summary = fit_temperature_scaling(
            [
                [6.0, 0.2, -1.0],
                [5.5, 4.8, -1.0],
                [6.2, 5.4, -0.8],
                [5.8, 0.4, -0.5],
                [4.9, 4.3, -1.2],
                [5.2, 4.7, -0.9],
            ],
            [0, 1, 1, 0, 1, 1],
        )
        ood_res = self.run_query("Vincent Bach 3C silver trumpet mouthpiece", query_id="DEGRADED-OOD")

        #  & Optimistic lock rejection + version deploy cache invalidation
        cur_ver = self.publisher.active_edition().version_num
        stale_rejected = False
        try:
            self.deploy_edition(edition_id="stale-attempt", expected_version=max(0, cur_ver - 1))
        except Exception:
            stale_rejected = True

        deploy_out = self.deploy_edition(
            edition_id=f"reed-lexicon-degraded-v{cur_ver + 1}",
            expected_version=cur_ver,
            payload_override={"policy": {**self.policy_cfg, "temperature": 1.48}},
            notes="degraded_demo_cache_invalidation",
        )
        rollback_out = self.rollback_edition(expected_version=deploy_out.edition.version_num)

        return {
            "guard_45_span_alignment_exact": span_exact,
            "guard_45_flags": [f.value for f in lexed.flags],
            "guard_20_cycle_detected": cycle_diag.has_cycle,
            "guard_20_cycle_path": list(cycle_diag.cycle_paths[0]) if cycle_diag.cycle_paths else [],
            "guard_49_pruned_mismatches": soft_to_hard.pruned_mismatch_count,
            "guard_25_overlaps_found": len(overlaps),
            "guard_25_boundary_disposition": at_boundary.disposition.value,
            "guard_31_extreme_lse_abs_error": lse_err,
            "guard_44_raw_ece": round(cal_summary.raw_ece, 6),
            "guard_44_calibrated_ece": round(cal_summary.calibrated_ece, 6),
            "guard_44_ood_rejected": ood_res["timbre_scoring"]["is_ood"],
            "guard_26_stale_lock_rejected": stale_rejected,
            "guard_54_invalidated_on_deploy": deploy_out.invalidated_caches,
            "guard_54_rolled_back_to_edition": rollback_out["rollback"]["edition"]["edition_id"],
            "guard_54_receipt_remediation": rollback_out["receipt_remediation"],
        }


def _index_lot_rules(payload: dict[str, Any]) -> dict[tuple[str, str], str]:
    """Map (lot_code, sku_id) rule identity to a canonical hash of its rule content."""
    index: dict[tuple[str, str], str] = {}
    for item in payload.get("lots", ()):
        lot_code = str(item.get("lot_code", "")).strip().upper()
        sku_id = str(item.get("sku_id", "")).strip()
        if not lot_code:
            continue
        index[(lot_code, sku_id)] = canonical_json_hash(item)
    return index


def _diff_affected_lot_codes(
    *,
    wrong_payload: dict[str, Any],
    restored_payload: dict[str, Any],
) -> tuple[str, ...]:
    """Lot codes whose rule set changed between the wrong edition and the restored edition.

    Covers rules missing in the wrong edition (dropped recalls), added rules, and modified
    windows/dispositions, so affected-only rework still catches erroneous releases.
    """
    wrong_index = _index_lot_rules(wrong_payload)
    restored_index = _index_lot_rules(restored_payload)
    affected: set[str] = set()
    for key, restored_hash in restored_index.items():
        if wrong_index.get(key) != restored_hash:
            affected.add(key[0])
    for key in wrong_index:
        if key not in restored_index:
            affected.add(key[0])
    return tuple(sorted(affected))
