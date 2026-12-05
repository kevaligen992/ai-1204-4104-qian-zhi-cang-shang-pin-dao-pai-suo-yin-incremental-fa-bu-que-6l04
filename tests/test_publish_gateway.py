"""Tests for M8 publish_gateway: out-of-order adjudication ruling, receipts,
independent immutable segments, conflict orphan cleanup, and idempotent retry.

The scenario fixture ``sample_data/out_of_order_stream.json`` exercises every
adjudication branch (stale ordinary drop, correction lane, correction
supersession, in-batch dedup, future-leak quarantine, and CAS conflict).
"""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from fresh_index_ledger.api import LedgerApplication, invoke_endpoint
from fresh_index_ledger.core.epoch_db import (
    EpochLedgerStore,
    canonical_sha256,
    load_depot_config,
    write_segment_atomic,
)
from fresh_index_ledger.depot_delta_ingest.window_validator import validate_single_delta_record
from fresh_index_ledger.publish_gateway import (
    AdjudicationConflict,
    AdjudicationPolicyConfig,
    PublishConflictError,
    PublishStreamService,
    adjudicate_stream,
    parse_correction_marker,
)
from fresh_index_ledger.publish_gateway.adjudicator import ValidatedStreamRecord
from fresh_index_ledger.publish_gateway.contracts import IdempotencyKeyConflict
from fresh_index_ledger.cli import run_stream_scenario

REPO_ROOT = Path(__file__).resolve().parents[1]
SAMPLE_DIR = REPO_ROOT / "sample_data"
CONFIG_PATH = REPO_ROOT / "configs" / "depot_index.json"
DEPOT = "SH-PD-07"
CUTOFF = "2026-12-04T12:30:00Z"


def raw_event(**overrides: object) -> dict[str, object]:
    """Build a schema-valid raw SKU event with the standard temporal envelope."""
    base: dict[str, object] = {
        "event_id": "evt-1",
        "depot_id": DEPOT,
        "sku_id": "SKU-T-001",
        "sku_code": "T001",
        "op": "upsert",
        "sequence_no": 1,
        "title": "测试商品 500g",
        "category": "测试类目",
        "tags": ["测试"],
        "price_cents": 1000,
        "stock_qty": 10,
        "shelf_life_minutes": 1440,
        "event_ts": "2026-12-04T11:00:00Z",
        "price_effective_ts": "2026-12-04T11:00:00Z",
        "effective_start_ts": "2026-12-04T10:00:00Z",
        "effective_end_ts": "2026-12-04T20:00:00Z",
    }
    base.update(overrides)
    return base


def validate_records(raw_events: list[dict[str, object]], cutoff: str = CUTOFF) -> tuple[ValidatedStreamRecord, ...]:
    records: list[ValidatedStreamRecord] = []
    for index, raw in enumerate(raw_events):
        try:
            event = validate_single_delta_record(dict(raw), DEPOT, cutoff)
        except Exception as exc:  # noqa: BLE001 - mirror gateway validation mapping
            records.append(
                ValidatedStreamRecord(
                    arrival_index=index,
                    raw=dict(raw),
                    event=None,
                    error_code=type(exc).__name__,
                    error_detail=str(exc),
                )
            )
        else:
            records.append(ValidatedStreamRecord(arrival_index=index, raw=dict(raw), event=event))
    return tuple(records)


def decision_map(outcome) -> dict[str, str]:
    return {v.event_id: v.decision for v in outcome.verdicts}


class TestAdjudicatorPolicy(unittest.TestCase):
    """Pure ruling table and fold ordering."""

    def test_delayed_old_ordinary_after_newer_is_rejected_with_basis(self) -> None:
        stream = [
            raw_event(
                event_id="new-101", sequence_no=101, event_ts="2026-12-04T11:00:00Z",
                price_effective_ts="2026-12-04T11:00:00Z", price_cents=1500,
            ),
            raw_event(
                event_id="old-100", sequence_no=100, event_ts="2026-12-04T10:00:00Z",
                price_effective_ts="2026-12-04T10:00:00Z", price_cents=1200,
            ),
        ]
        outcome = adjudicate_stream(validate_records(stream))
        verdicts = {v.event_id: v for v in outcome.verdicts}
        self.assertEqual(verdicts["new-101"].decision, "ACCEPTED")
        self.assertEqual(verdicts["old-100"].decision, "REJECTED_STALE")
        self.assertEqual(verdicts["old-100"].reason_code, "REJECT_STALE_BEHIND_WATERMARK")
        self.assertIn("水位", verdicts["old-100"].basis)
        self.assertIn("sequence_no=101", verdicts["old-100"].basis)
        # Only the newer fact reaches the segment fold.
        self.assertEqual([e.event_id for e in outcome.ordered_segment_events], ["new-101"])

    def test_default_policy_is_hybrid_ruling(self) -> None:
        policy = AdjudicationPolicyConfig()
        self.assertEqual(policy.name, "watermark_plus_correction_lane_v1")
        self.assertTrue(policy.reject_stale_ordinary)
        self.assertTrue(policy.correction_bypasses_business_watermark)

    def test_strict_watermark_preset_blocks_retroactive_correction(self) -> None:
        """Naive policy A trades the correction channel for strict timestamp gating."""
        stream = [
            raw_event(event_id="new-101", sequence_no=101, event_ts="2026-12-04T11:00:00Z", price_cents=1500),
            raw_event(
                event_id="corr-old", sequence_no=100, event_ts="2026-12-04T10:00:00Z", price_cents=1100,
                is_correction=True, correction_id="COR-1", correction_seq=1,
            ),
        ]
        outcome = adjudicate_stream(validate_records(stream), policy=AdjudicationPolicyConfig.strict_watermark())
        self.assertEqual(decision_map(outcome)["corr-old"], "REJECTED_STALE")

    def test_arrival_lww_preset_admits_delayed_old_ordinary(self) -> None:
        """Naive policy B admits the late old message at adjudication layer (the regression risk)."""
        stream = [
            raw_event(event_id="new-101", sequence_no=101, event_ts="2026-12-04T11:00:00Z", price_cents=1500),
            raw_event(event_id="old-100", sequence_no=100, event_ts="2026-12-04T10:00:00Z", price_cents=1200),
        ]
        outcome = adjudicate_stream(
            validate_records(stream), policy=AdjudicationPolicyConfig.arrival_last_writer_wins()
        )
        self.assertEqual(decision_map(outcome)["old-100"], "ACCEPTED")

    def test_marked_correction_with_old_business_time_is_accepted(self) -> None:
        stream = [
            raw_event(
                event_id="corr-1", sequence_no=90, event_ts="2026-12-04T09:00:00Z",
                price_effective_ts="2026-12-04T09:00:00Z", price_cents=888,
                is_correction=True, correction_id="COR-BACKFILL-1", correction_seq=1,
                correction_scope="current",
            )
        ]
        outcome = adjudicate_stream(validate_records(stream))
        verdict = outcome.verdicts[0]
        self.assertEqual(verdict.decision, "ACCEPTED_CORRECTION")
        self.assertEqual(verdict.reason_code, "ACCEPT_CORRECTION_LANE")
        self.assertIn("补录", verdict.basis)
        self.assertEqual([e.event_id for e in outcome.ordered_segment_events], ["corr-1"])

    def test_correction_without_id_is_quarantined(self) -> None:
        stream = [raw_event(event_id="corr-noid", is_correction=True, price_cents=888)]
        outcome = adjudicate_stream(validate_records(stream))
        verdict = outcome.verdicts[0]
        self.assertEqual(verdict.decision, "QUARANTINED")
        self.assertEqual(verdict.reason_code, "CORRECTION_ID_REQUIRED")

    def test_older_correction_seq_is_rejected(self) -> None:
        stream = [
            raw_event(
                event_id="corr-new", sku_id="SKU-C-1", sequence_no=200,
                event_ts="2026-12-04T11:00:00Z",
                is_correction=True, correction_id="COR-C-2", correction_seq=2,
            ),
            raw_event(
                event_id="corr-old", sku_id="SKU-C-1", sequence_no=199,
                event_ts="2026-12-04T10:00:00Z",
                is_correction=True, correction_id="COR-C-1", correction_seq=1,
            ),
        ]
        outcome = adjudicate_stream(validate_records(stream))
        self.assertEqual(decision_map(outcome)["corr-new"], "ACCEPTED_CORRECTION")
        self.assertEqual(decision_map(outcome)["corr-old"], "REJECTED_SUPERSEDED_CORRECTION")

    def test_durable_replay_identical_and_identity_conflict(self) -> None:
        records = validate_records([raw_event(event_id="evt-x", price_cents=1000)])
        event = records[0].event
        from fresh_index_ledger.publish_gateway.adjudicator import AppliedEventView

        same_hash = canonical_sha256(event.to_dict())
        applied = {
            "evt-x": AppliedEventView(
                event_id="evt-x", sku_id="SKU-T-001", payload_hash=same_hash, lane="ORDINARY",
                sequence_no=1, event_ts="2026-12-04T11:00:00Z", correction_id=None,
                correction_seq=None, corrects_event_id=None,
            )
        }
        outcome = adjudicate_stream(records, applied_events=applied)
        self.assertEqual(outcome.verdicts[0].decision, "REPLAYED")
        self.assertEqual(outcome.accepted, ())

        applied_conflict = dict(applied)
        applied_conflict["evt-x"] = AppliedEventView(
            event_id="evt-x", sku_id="SKU-T-001", payload_hash="different-hash", lane="ORDINARY",
            sequence_no=1, event_ts="2026-12-04T11:00:00Z", correction_id=None,
            correction_seq=None, corrects_event_id=None,
        )
        with self.assertRaises(AdjudicationConflict) as ctx:
            adjudicate_stream(records, applied_events=applied_conflict)
        self.assertEqual(ctx.exception.reason_code, "EVENT_ID_PAYLOAD_MISMATCH")

    def test_history_correction_folds_at_target_position(self) -> None:
        stream = [
            raw_event(
                event_id="apple-new", sku_id="SKU-A-1", sequence_no=311,
                event_ts="2026-12-04T12:10:00Z", price_cents=6190,
            ),
            raw_event(
                event_id="apple-fix", sku_id="SKU-A-1", sequence_no=310,
                event_ts="2026-12-04T11:30:00Z", price_cents=5490,
                is_correction=True, correction_id="COR-A1", correction_seq=1,
                corrects_sequence_no=310, correction_scope="history",
            ),
        ]
        outcome = adjudicate_stream(validate_records(stream))
        ordered = [e.event_id for e in outcome.ordered_segment_events]
        self.assertEqual(ordered, ["apple-fix", "apple-new"])

    def test_current_scope_correction_is_authoritative_last_write(self) -> None:
        stream = [
            raw_event(event_id="ord-1", sku_id="SKU-P-1", sequence_no=100, event_ts="2026-12-04T11:00:00Z"),
            raw_event(
                event_id="cur-fix", sku_id="SKU-P-1", sequence_no=90, event_ts="2026-12-04T09:00:00Z",
                price_cents=4990, is_correction=True, correction_id="COR-P1",
                correction_seq=1, correction_scope="current",
            ),
        ]
        outcome = adjudicate_stream(validate_records(stream))
        ordered = [e.event_id for e in outcome.ordered_segment_events]
        self.assertEqual(ordered, ["ord-1", "cur-fix"])

    def test_marker_parsing_aliases(self) -> None:
        marker = parse_correction_marker(
            {"correction": "true", "correction_no": "COR-9", "revision": "3", "corrects_event": "evt-1"}
        )
        self.assertTrue(marker.is_correction)
        self.assertEqual(marker.correction_id, "COR-9")
        self.assertEqual(marker.correction_seq, 3)
        self.assertEqual(marker.corrects_event_id, "evt-1")


class TestPublishGatewayIntegration(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        root = Path(self._tmp.name)
        self.store = EpochLedgerStore(root / "gateway.sqlite3", root / "segments", config=load_depot_config(CONFIG_PATH))
        self.app = LedgerApplication(self.store)
        self.gateway: PublishStreamService = self.app.publish_stream
        self.sample = json.loads((SAMPLE_DIR / "out_of_order_stream.json").read_text(encoding="utf-8"))

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _segment_files(self, depot: str = DEPOT) -> list[Path]:
        directory = self.store.segment_dir / depot
        return sorted(directory.glob("*.json")) if directory.is_dir() else []

    def _catalog_count(self) -> int:
        with self.store.read_session() as conn:
            return int(conn.execute("SELECT COUNT(*) AS c FROM segment_catalog").fetchone()["c"])

    def test_sample_stream_receipt_rulings_and_no_price_regression(self) -> None:
        receipt = self.app.handle_publish_stream(self.sample)
        self.assertEqual(receipt["status"], "PUBLISHED")
        self.assertFalse(receipt["idempotent_replay"])
        self.assertEqual(
            receipt["counts"],
            {
                "received": 8,
                "accepted": 4,
                "accepted_ordinary": 2,
                "accepted_correction": 2,
                "stale_rejected": 1,
                "superseded_correction_rejected": 1,
                "replayed": 1,
                "quarantined": 1,
            },
        )
        # The same event_id appears twice in the fixture (arrival 0 accepted,
        # arrival 5 redelivered); key verdicts by arrival position for the first occurrence.
        by_arrival = {d["arrival_index"]: d for d in receipt["decisions"]}
        by_event_first: dict[str, dict] = {}
        for d in receipt["decisions"]:
            by_event_first.setdefault(d["event_id"], d)
        self.assertEqual(by_event_first["ooo-milk-301-old-delayed"]["decision"], "REJECTED_STALE")
        self.assertEqual(by_event_first["ooo-milk-302-new"]["decision"], "ACCEPTED")
        self.assertEqual(by_event_first["ooo-apple-310-corrected"]["decision"], "ACCEPTED_CORRECTION")
        self.assertEqual(by_event_first["ooo-pear-correction-01"]["decision"], "ACCEPTED_CORRECTION")
        self.assertEqual(
            by_event_first["ooo-pear-correction-00-delayed"]["decision"],
            "REJECTED_SUPERSEDED_CORRECTION",
        )
        self.assertEqual(by_event_first["ooo-dirty-future-price-01"]["decision"], "QUARANTINED")
        self.assertEqual(by_arrival[5]["decision"], "REPLAYED")
        # Every verdict carries the adjudicated basis.
        self.assertTrue(all(d["basis"] for d in receipt["decisions"]))
        self.assertIn("decision_table", receipt["policy"])

        segment_id = receipt["segment_id"]
        self.assertIsNotNone(segment_id)
        self.assertTrue((self.store.segment_dir / DEPOT / f"{segment_id}.json").is_file())
        pointer = self.app.activator.get_active_pointer(DEPOT)
        self.assertEqual(pointer.active_segment_id, segment_id)
        self.assertEqual(pointer.version, 1)

        payload = self.app.segmenter.load_segment_payload(segment_id)
        prices = {sku: doc["price_cents"] for sku, doc in payload["documents"].items()}
        # Delayed ordinary old price (2690) never overwrites the newer 2890.
        self.assertEqual(prices["SKU-MILK-902"], 2890)
        # History correction folds at seq 310 before the newer ordinary seq 311 -> 6190.
        self.assertEqual(prices["SKU-APPLE-318"], 6190)
        # Current-scope ops correction is visible as the authoritative current price.
        self.assertEqual(prices["SKU-PEAR-220"], 4990)

        search = self.app.handle_search(
            {"depot_id": DEPOT, "query": "库尔勒香梨", "query_ts": "2026-12-04T12:35:00Z", "top_k": 5, "use_cache": False}
        )
        pear = next(h for h in search["hits"] if h["sku_id"] == "SKU-PEAR-220")
        self.assertEqual(pear["price_cents"], 4990)

        milk_search = self.app.handle_search(
            {"depot_id": DEPOT, "query": "娟姗低温鲜牛奶", "query_ts": "2026-12-04T12:35:00Z", "top_k": 5, "use_cache": False}
        )
        milk = next(h for h in milk_search["hits"] if h["sku_id"] == "SKU-MILK-902")
        self.assertEqual(milk["price_cents"], 2890)

    def test_same_key_retry_replays_receipt_without_duplicate_segment(self) -> None:
        first = self.gateway.publish_stream(self.sample)
        files_after_first = {p.name for p in self._segment_files()}
        catalog_after_first = self._catalog_count()

        replay = self.gateway.publish_stream(self.sample)
        self.assertTrue(replay.idempotent_replay)
        self.assertEqual(replay.receipt_id, first.receipt_id)
        self.assertEqual(replay.segment_id, first.segment_id)
        self.assertEqual({p.name for p in self._segment_files()}, files_after_first)
        self.assertEqual(self._catalog_count(), catalog_after_first)

        code, body = invoke_endpoint(self.app, "POST", "/api/publish_stream", self.sample)
        self.assertEqual(code, 200)
        self.assertTrue(body["idempotent_replay"])
        self.assertEqual(body["segment_id"], first.segment_id)

        with self.store.read_session() as conn:
            receipt_rows = conn.execute("SELECT COUNT(*) AS c FROM publish_receipts").fetchone()["c"]
        self.assertEqual(receipt_rows, 1)

    def test_redelivery_same_events_under_new_key_is_noop(self) -> None:
        self.app.handle_publish_stream(self.sample)
        second = dict(self.sample)
        second["idempotency_key"] = "demo-ooo-stream-REDELIVERY"
        receipt = self.gateway.publish_stream(second)
        self.assertEqual(receipt.status, "NO_CHANGES")
        self.assertIsNone(receipt.segment_id)
        self.assertEqual(self._catalog_count(), 1)
        # The four accepted identities were replayed at event level.
        self.assertGreaterEqual(receipt.counts["replayed"], 4)

    def test_conflict_failure_removes_orphan_and_retry_keeps_clean(self) -> None:
        self.app.handle_publish_stream(self.sample)
        probe = self.sample["conflict_probe"]

        code, body = invoke_endpoint(self.app, "POST", "/api/publish_stream", probe)
        self.assertEqual(code, 409)
        self.assertEqual(body["status"], "CONFLICT_FAILED")
        self.assertEqual(body["conflict_code"], "StaleEpochCommitError")
        self.assertTrue(body["cleanup"]["catalog_row_deleted"])
        self.assertTrue(body["cleanup"]["file_removed"])
        conflict_segment = body["segment_id"]
        self.assertFalse((self.store.segment_dir / DEPOT / f"{conflict_segment}.json").exists())
        self.assertEqual(self._catalog_count(), 1)
        self.assertEqual(len(self._segment_files()), 1)

        # Direct service call raises the receipt-bearing conflict error.
        with self.assertRaises(PublishConflictError) as ctx:
            self.gateway.publish_stream(probe)
        self.assertEqual(ctx.exception.receipt.status, "CONFLICT_FAILED")
        self.assertTrue(ctx.exception.receipt.cleanup.file_removed)

        # Repeated same-key retry fails the same way and still leaves no orphan.
        # The direct service call above was attempt 2; this HTTP retry is attempt 3.
        code2, body2 = invoke_endpoint(self.app, "POST", "/api/publish_stream", probe)
        self.assertEqual(code2, 409)
        self.assertEqual(body2["attempt_count"], 3)
        self.assertFalse((self.store.segment_dir / DEPOT / f"{conflict_segment}.json").exists())
        self.assertEqual(self._catalog_count(), 1)
        self.assertEqual(len(self._segment_files()), 1)

    def test_conflict_then_corrected_retry_with_new_key_succeeds(self) -> None:
        self.app.handle_publish_stream(self.sample)
        probe = dict(self.sample["conflict_probe"])

        code, _ = invoke_endpoint(self.app, "POST", "/api/publish_stream", probe)
        self.assertEqual(code, 409)

        retry_payload = dict(probe)
        retry_payload["idempotency_key"] = "demo-ooo-conflict-probe-RETRY-OK"
        retry_payload["expected_version"] = 1  # current pointer version after sample publish
        # Adjacent non-overlapping epoch window after the active [12:30,16:30).
        retry_payload["epoch_window"] = {"start_ts": "2026-12-04T16:30:00Z", "end_ts": "2026-12-04T20:30:00Z"}
        receipt = self.gateway.publish_stream(retry_payload)
        self.assertEqual(receipt.status, "PUBLISHED")
        self.assertEqual(receipt.activation["new_version"], 2)
        self.assertEqual(self._catalog_count(), 2)
        self.assertEqual(len(self._segment_files()), 2)
        pointer = self.app.activator.get_active_pointer(DEPOT)
        self.assertEqual(pointer.active_segment_id, receipt.segment_id)

    def test_idempotency_key_reused_with_different_payload_conflicts(self) -> None:
        self.app.handle_publish_stream(self.sample)
        tampered = dict(self.sample)
        tampered["events"] = [dict(self.sample["events"][0], price_cents=1)]
        with self.assertRaises(IdempotencyKeyConflict):
            self.gateway.publish_stream(tampered)
        code, body = invoke_endpoint(self.app, "POST", "/api/publish_stream", tampered)
        self.assertEqual(code, 409)
        self.assertEqual(body["error"], "IdempotencyKeyConflict")

    def test_receipt_lookup_endpoint(self) -> None:
        receipt = self.app.handle_publish_stream(self.sample)
        code, body = invoke_endpoint(
            self.app,
            "GET",
            "/api/publish_receipt",
            None,
            {"depot_id": DEPOT, "idempotency_key": self.sample["idempotency_key"]},
        )
        self.assertEqual(code, 200)
        self.assertEqual(body["receipt_id"], receipt["receipt_id"])

        code_missing, missing_body = invoke_endpoint(self.app, "GET", "/api/publish_receipt", None, {})
        self.assertEqual(code_missing, 400)
        self.assertIn("missing_idempotency_key", missing_body["error"])

        code_404, _ = invoke_endpoint(
            self.app,
            "GET",
            "/api/publish_receipt",
            None,
            {"depot_id": DEPOT, "idempotency_key": "does-not-exist"},
        )
        self.assertEqual(code_404, 404)

    def test_routes_list_exposes_gateway_endpoints(self) -> None:
        code, routes_body = invoke_endpoint(self.app, "GET", "/routes")
        self.assertEqual(code, 200)
        paths = {item["path"] for item in routes_body["routes"]}
        self.assertIn("/api/publish_stream", paths)
        self.assertIn("/api/publish_receipt", paths)

    def test_legacy_publish_stale_conflict_leaves_no_orphan_segment(self) -> None:
        v1 = json.loads((SAMPLE_DIR / "depot_delta_batch_v1.json").read_text(encoding="utf-8"))
        v2 = json.loads((SAMPLE_DIR / "depot_delta_batch_v2.json").read_text(encoding="utf-8"))
        code1, _ = invoke_endpoint(self.app, "POST", "/api/publish", v1)
        self.assertEqual(code1, 200)
        self.assertEqual(self._catalog_count(), 1)

        stale_v2 = dict(v2)
        stale_v2["expected_version"] = 0
        code2, err = invoke_endpoint(self.app, "POST", "/api/publish", stale_v2)
        self.assertEqual(code2, 409)
        self.assertEqual(err["error"], "StaleEpochCommitError")
        # The segment staged before the CAS failure was compensated away.
        self.assertEqual(self._catalog_count(), 1)
        self.assertEqual(len(self._segment_files()), 1)

    def test_each_publish_creates_independent_immutable_segment(self) -> None:
        depot = "SH-TEST-09"
        first = {
            "depot_id": depot,
            "idempotency_key": "indep-key-1",
            "epoch_id": "ep-indep-1",
            "snapshot_cutoff_ts": "2026-12-04T08:00:00Z",
            "epoch_window": {"start_ts": "2026-12-04T08:00:00Z", "end_ts": "2026-12-04T12:00:00Z"},
            "events": [
                raw_event(
                    event_id="indep-1", depot_id=depot, sku_id="SKU-INDEP-1", sku_code="IND1",
                    sequence_no=1, event_ts="2026-12-04T07:55:00Z",
                    price_effective_ts="2026-12-04T07:55:00Z", price_cents=1000,
                    effective_start_ts="2026-12-04T08:00:00Z", effective_end_ts="2026-12-04T20:00:00Z",
                )
            ],
        }
        r1 = self.gateway.publish_stream(first)
        self.assertEqual(r1.status, "PUBLISHED")

        second = {
            "depot_id": depot,
            "idempotency_key": "indep-key-2",
            "epoch_id": "ep-indep-2",
            "snapshot_cutoff_ts": "2026-12-04T12:00:00Z",
            "epoch_window": {"start_ts": "2026-12-04T12:00:00Z", "end_ts": "2026-12-04T16:00:00Z"},
            "events": [
                raw_event(
                    event_id="indep-2", depot_id=depot, sku_id="SKU-INDEP-1", sku_code="IND1",
                    sequence_no=2, event_ts="2026-12-04T11:55:00Z", price_cents=1200,
                    effective_start_ts="2026-12-04T12:00:00Z", effective_end_ts="2026-12-04T20:00:00Z",
                )
            ],
        }
        r2 = self.gateway.publish_stream(second)
        self.assertEqual(r2.status, "PUBLISHED")
        self.assertNotEqual(r1.segment_id, r2.segment_id)

        # Both independent segment files are registered and the old segment content is untouched.
        old_payload = self.app.segmenter.load_segment_payload(r1.segment_id)
        self.assertEqual(old_payload["documents"]["SKU-INDEP-1"]["price_cents"], 1000)
        new_payload = self.app.segmenter.load_segment_payload(r2.segment_id)
        self.assertEqual(new_payload["documents"]["SKU-INDEP-1"]["price_cents"], 1200)
        self.assertTrue((self.store.segment_dir / depot / f"{r1.segment_id}.json").is_file())
        self.assertTrue((self.store.segment_dir / depot / f"{r2.segment_id}.json").is_file())
        self.assertEqual(
            self.app.activator.get_active_pointer(depot).active_segment_id, r2.segment_id
        )

        # A third stream containing only an already-behind ordinary message builds nothing.
        stale_only = {
            "depot_id": depot,
            "idempotency_key": "indep-key-3",
            "snapshot_cutoff_ts": "2026-12-04T12:30:00Z",
            "events": [
                raw_event(
                    event_id="indep-old", depot_id=depot, sku_id="SKU-INDEP-1", sku_code="IND1",
                    sequence_no=1, event_ts="2026-12-04T07:55:00Z", price_cents=900,
                    effective_start_ts="2026-12-04T12:00:00Z", effective_end_ts="2026-12-04T20:00:00Z",
                )
            ],
        }
        r3 = self.gateway.publish_stream(stale_only)
        self.assertEqual(r3.status, "NO_CHANGES")
        self.assertEqual(r3.decisions[0].decision, "REJECTED_STALE")
        with self.store.read_session() as conn:
            rows = conn.execute(
                "SELECT COUNT(*) AS c FROM segment_catalog WHERE depot_id = ?", (depot,)
            ).fetchone()["c"]
        self.assertEqual(rows, 2)

    def test_sweep_removes_unreferenced_segment_artifact(self) -> None:
        orphan_id = "seg-orphan-manual"
        depot = "SH-ORPHAN-1"
        path = self.store.segment_dir / depot / f"{orphan_id}.json"
        digest = write_segment_atomic(path, {"segment_id": orphan_id, "documents": {}})
        with self.store.write_transaction() as conn:
            conn.execute(
                """
                INSERT INTO segment_catalog (
                    segment_id, depot_id, epoch_id, parent_segment_id, snapshot_cutoff_ts,
                    doc_count, term_count, segment_path, sha256_digest, created_ts
                ) VALUES (?, ?, 'ep-orphan', NULL, '2026-12-04T12:00:00Z', 0, 0, ?, ?, '2026-12-04T12:00:00Z')
                """,
                (orphan_id, depot, str(path), digest),
            )
        swept = self.gateway.sweep_orphans(depot)
        self.assertEqual(len(swept), 1)
        self.assertTrue(swept[0]["catalog_row_deleted"])
        self.assertTrue(swept[0]["file_removed"])
        self.assertFalse(path.exists())


class TestStreamCliScenario(unittest.TestCase):
    def test_stream_demo_scenario_invariants(self) -> None:
        summary = run_stream_scenario(SAMPLE_DIR)
        self.assertEqual(summary["mode"], "stream")
        self.assertEqual(summary["receipt_status"], "PUBLISHED")
        self.assertTrue(summary["replay_idempotent"])
        self.assertTrue(summary["replay_same_segment"])
        self.assertEqual(summary["receipt_lookup_status"], 200)
        self.assertEqual(summary["final_prices"]["SKU-MILK-902"], 2890)
        self.assertEqual(summary["final_prices"]["SKU-PEAR-220"], 4990)
        self.assertTrue(summary["milk_old_price_rejected"])
        self.assertEqual(summary["conflict_http_status"], 409)
        self.assertTrue(summary["conflict_cleanup"]["file_removed"])
        self.assertFalse(summary["conflict_orphan_file_exists"])
        self.assertEqual(summary["conflict_retry_http_status"], 409)
        self.assertEqual(summary["conflict_retry_attempt"], 2)
        self.assertEqual(summary["catalog_segment_rows"], 1)
        self.assertEqual(summary["segment_files"], [summary["segment_id"] + ".json"])


if __name__ == "__main__":
    unittest.main()
