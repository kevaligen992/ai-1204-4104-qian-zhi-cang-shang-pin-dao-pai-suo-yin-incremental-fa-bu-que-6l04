"""Service facade for the out-of-order incremental publish entry and receipt ledger."""

from __future__ import annotations

import datetime as dt
import json
import sqlite3
from typing import Any

from fresh_index_ledger.core.epoch_db import (
    EpochLedgerStore,
    FutureLeakageError,
    LedgerError,
    WindowBoundaryError,
    canonical_sha256,
    format_iso_utc,
    parse_iso_utc,
)
from fresh_index_ledger.depot_delta_ingest.contracts import QuarantinedRecord, SkuDeltaEvent
from fresh_index_ledger.depot_delta_ingest.window_validator import validate_single_delta_record
from fresh_index_ledger.epoch_activator.contracts import EpochCandidate
from fresh_index_ledger.epoch_activator.service import EpochActivatorService
from fresh_index_ledger.inverted_segmenter.contracts import SegmentBuildRequest
from fresh_index_ledger.inverted_segmenter.service import InvertedSegmentService

from .adjudicator import (
    AppliedEventView,
    AdjudicationOutcome,
    SkuWatermarkView,
    ValidatedStreamRecord,
    adjudicate_stream,
    policy_descriptor,
)
from .contracts import (
    DECISION_ACCEPTED,
    DECISION_ACCEPTED_CORRECTION,
    TERMINAL_CONFLICT_FAILED,
    TERMINAL_NO_CHANGES,
    TERMINAL_PUBLISHED,
    IdempotencyKeyConflict,
    PublishConflictError,
    PublishReceipt,
    PublishStreamRequest,
)
from .orphan_cleanup import discard_staged_segment, sweep_unreferenced_segments

def _now_iso() -> str:
    return format_iso_utc(dt.datetime.now(dt.timezone.utc))


def _coerce_policy(raw: Any) -> Any:
    from .contracts import AdjudicationPolicyConfig

    if isinstance(raw, AdjudicationPolicyConfig):
        return raw
    if isinstance(raw, str):
        if raw in {"hybrid", "watermark_plus_correction_lane_v1", "default"}:
            return AdjudicationPolicyConfig()
        if raw == "strict_watermark":
            return AdjudicationPolicyConfig.strict_watermark()
        if raw in {"arrival_lww", "arrival_order_last_writer_wins"}:
            return AdjudicationPolicyConfig.arrival_last_writer_wins()
        raise ValueError(f"unknown policy mode: {raw!r}")
    if isinstance(raw, dict):
        allowed = {f for f in AdjudicationPolicyConfig.__dataclass_fields__}
        kwargs = {k: v for k, v in raw.items() if k in allowed}
        return AdjudicationPolicyConfig(**kwargs)
    return AdjudicationPolicyConfig()


def coerce_request(payload: PublishStreamRequest | dict[str, Any]) -> PublishStreamRequest:
    """Build a :class:`PublishStreamRequest` from a dataclass or raw HTTP/CLI dict."""
    if isinstance(payload, PublishStreamRequest):
        return payload
    if not isinstance(payload, dict):
        raise ValueError("publish stream payload must be an object")

    depot_id = str(payload.get("depot_id", "")).strip()
    if not depot_id:
        raise ValueError("depot_id is required")
    raw_events = tuple(payload.get("events") or payload.get("stream") or payload.get("messages") or ())
    if not raw_events:
        raise ValueError("events stream must contain at least one message")

    window_obj = payload.get("epoch_window") or {}
    window_start = payload.get("window_start_ts") or window_obj.get("start_ts")
    window_end = payload.get("window_end_ts") or window_obj.get("end_ts")

    expected_version = payload.get("expected_version")
    if expected_version is not None:
        expected_version = int(expected_version)

    policy = _coerce_policy(payload.get("policy") or payload.get("policy_mode"))

    cutoff = payload.get("snapshot_cutoff_ts") or payload.get("cutoff_ts")
    request_ts = payload.get("request_ts") or payload.get("committed_ts")

    return PublishStreamRequest(
        depot_id=depot_id,
        events=raw_events,  # type: ignore[arg-type]
        idempotency_key=(
            str(payload["idempotency_key"]).strip()
            or str(payload.get("request_id") or payload.get("publish_key") or "").strip()
            or None
        ),
        snapshot_cutoff_ts=str(cutoff) if cutoff else None,
        epoch_id=(str(payload["epoch_id"]).strip() if payload.get("epoch_id") else None),
        window_start_ts=str(window_start) if window_start else None,
        window_end_ts=str(window_end) if window_end else None,
        expected_version=expected_version,
        parent_segment_id=payload.get("parent_segment_id"),
        policy=policy,
        request_ts=str(request_ts) if request_ts else None,
    )


class PublishStreamService:
    """Adjudicate an out-of-order stream, publish one immutable segment per accepted change set,
    and persist a verifiable receipt with per-message rulings and idempotent retry semantics."""

    def __init__(self, store: EpochLedgerStore) -> None:
        self.store = store
        self.segmenter = InvertedSegmentService(store)
        self.activator = EpochActivatorService(store)

    # ------------------------------------------------------------------ entry

    def publish_stream(self, payload: PublishStreamRequest | dict[str, Any]) -> PublishReceipt:
        """Process one arrival-ordered (possibly scrambled) change stream."""
        request = coerce_request(payload)
        now_ts = request.request_ts or _now_iso()
        cutoff_ts = request.snapshot_cutoff_ts or now_ts
        norm_cutoff = format_iso_utc(parse_iso_utc(cutoff_ts))

        idempotency_key = request.idempotency_key or "auto-" + canonical_sha256(
            request.to_hash_payload()
        )[:24]
        request_hash = canonical_sha256(request.to_hash_payload())
        key_fingerprint = canonical_sha256({"depot_id": request.depot_id, "key": idempotency_key})[:20]
        receipt_id = f"rcp-{key_fingerprint}"
        default_epoch_id = f"ep-stream-{canonical_sha256({'depot_id': request.depot_id, 'key': idempotency_key})[:16]}"
        epoch_id = request.epoch_id or default_epoch_id

        existing = self._load_receipt_row(request.depot_id, idempotency_key)
        attempt = 1
        if existing is not None:
            if existing["request_hash"] != request_hash:
                raise IdempotencyKeyConflict(
                    f"idempotency_key {idempotency_key!r} for depot {request.depot_id} "
                    "was already used with a different request payload; use a new key"
                )
            if existing["status"] in (TERMINAL_PUBLISHED, TERMINAL_NO_CHANGES):
                stored = PublishReceipt.from_dict(json.loads(existing["receipt_json"]))
                return stored.with_replay(_now_iso())
            if existing["status"] == TERMINAL_CONFLICT_FAILED:
                attempt = int(existing["attempt_count"]) + 1
            # IN_PROGRESS rows are not written by this implementation; a leftover is retried.

        records, quarantines = self._validate_records(request, norm_cutoff)
        watermarks = self._load_watermarks(request.depot_id)
        applied_events = self._load_applied_events(request.depot_id)

        # Hard identity conflicts (same event/correction id, different payload)
        # raise before any segment is staged, so there is nothing to clean up.
        outcome = adjudicate_stream(
            records,
            depot_id=request.depot_id,
            policy=request.policy,
            watermarks=watermarks,
            applied_events=applied_events,
        )

        counts = self._count_decisions(outcome)

        if not outcome.accepted:
            receipt = self._build_receipt(
                status=TERMINAL_NO_CHANGES,
                receipt_id=receipt_id,
                key=idempotency_key,
                request=request,
                request_hash=request_hash,
                attempt=attempt,
                now_ts=now_ts,
                cutoff=norm_cutoff,
                epoch_id=None,
                segment_id=None,
                parent_segment_id=None,
                activation=None,
                outcome=outcome,
                counts=counts,
                cleanup=None,
                conflict_code=None,
                conflict_detail=None,
            )
            self._persist_terminal_receipt(
                receipt=receipt,
                attempt=attempt,
                outcome=outcome,
                quarantines=quarantines,
            )
            return receipt

        pointer = self.activator.get_active_pointer(request.depot_id)
        parent_segment_id = request.parent_segment_id or (
            pointer.active_segment_id if pointer is not None else None
        )
        expected_version = (
            request.expected_version
            if request.expected_version is not None
            else (pointer.version if pointer is not None else 0)
        )
        window_start, window_end = self._resolve_window(request, norm_cutoff)

        segment_result = self.segmenter.build_segment(
            SegmentBuildRequest(
                depot_id=request.depot_id,
                epoch_id=epoch_id,
                snapshot_cutoff_ts=norm_cutoff,
                delta_events=outcome.ordered_segment_events,
                parent_segment_id=parent_segment_id,
            )
        )
        segment_id = segment_result.manifest.segment_id

        candidate = EpochCandidate(
            depot_id=request.depot_id,
            epoch_id=epoch_id,
            segment_id=segment_id,
            window_start_ts=window_start,
            window_end_ts=window_end,
            expected_version=expected_version,
            committed_ts=now_ts,
        )

        try:
            activation = self.activator.activate_epoch(candidate)
        except LedgerError as exc:
            cleanup = discard_staged_segment(
                self.store, request.depot_id, segment_id, reason=f"activation_{type(exc).__name__}"
            )
            # Crash-recovery / same-epoch retry: the segment is already the active one
            # from a prior committed attempt whose receipt finalization did not run.
            active_pointer = self.activator.get_active_pointer(request.depot_id)
            already_committed = (
                cleanup.referenced
                and active_pointer is not None
                and active_pointer.active_epoch_id == epoch_id
                and active_pointer.active_segment_id == segment_id
            )
            if already_committed:
                activation_dict = self._activation_snapshot(request.depot_id, epoch_id)
                receipt = self._build_receipt(
                    status=TERMINAL_PUBLISHED,
                    receipt_id=receipt_id,
                    key=idempotency_key,
                    request=request,
                    request_hash=request_hash,
                    attempt=attempt,
                    now_ts=now_ts,
                    cutoff=norm_cutoff,
                    epoch_id=epoch_id,
                    segment_id=segment_id,
                    parent_segment_id=parent_segment_id,
                    activation=activation_dict,
                    outcome=outcome,
                    counts=counts,
                    cleanup=cleanup,
                    conflict_code=None,
                    conflict_detail=None,
                )
                self._persist_terminal_receipt(
                    receipt=receipt,
                    attempt=attempt,
                    outcome=outcome,
                    quarantines=quarantines,
                    accepted_for_watermark=outcome.accepted,
                    segment_id=segment_id,
                )
                return receipt

            failure = self._build_receipt(
                status=TERMINAL_CONFLICT_FAILED,
                receipt_id=receipt_id,
                key=idempotency_key,
                request=request,
                request_hash=request_hash,
                attempt=attempt,
                now_ts=now_ts,
                cutoff=norm_cutoff,
                epoch_id=epoch_id,
                segment_id=segment_id,
                parent_segment_id=parent_segment_id,
                activation=None,
                outcome=outcome,
                counts=counts,
                cleanup=cleanup,
                conflict_code=type(exc).__name__,
                conflict_detail=str(exc),
            )
            self._persist_terminal_receipt(
                receipt=failure,
                attempt=attempt,
                outcome=outcome,
                quarantines=quarantines,
            )
            raise PublishConflictError(failure) from exc

        receipt = self._build_receipt(
            status=TERMINAL_PUBLISHED,
            receipt_id=receipt_id,
            key=idempotency_key,
            request=request,
            request_hash=request_hash,
            attempt=attempt,
            now_ts=now_ts,
            cutoff=norm_cutoff,
            epoch_id=epoch_id,
            segment_id=segment_id,
            parent_segment_id=parent_segment_id,
            activation=activation.to_dict(),
            outcome=outcome,
            counts=counts,
            cleanup=None,
            conflict_code=None,
            conflict_detail=None,
        )
        self._persist_terminal_receipt(
            receipt=receipt,
            attempt=attempt,
            outcome=outcome,
            quarantines=quarantines,
            accepted_for_watermark=outcome.accepted,
            segment_id=segment_id,
        )
        return receipt

    def handle_payload(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Dict-in / dict-out entry used by ``LedgerApplication.handle_publish_stream``."""
        return self.publish_stream(payload).to_dict()

    def get_receipt(self, depot_id: str, idempotency_key: str) -> dict[str, Any] | None:
        """Fetch a persisted publish receipt by its idempotency key."""
        row = self._load_receipt_row(depot_id, idempotency_key)
        if row is None:
            return None
        return json.loads(row["receipt_json"])

    def sweep_orphans(self, depot_id: str | None = None) -> list[dict[str, Any]]:
        """Expose the conservative unreferenced-segment sweep for ops/verification."""
        return sweep_unreferenced_segments(self.store, depot_id)

    # ------------------------------------------------------------- validation

    def _validate_records(
        self, request: PublishStreamRequest, cutoff: str
    ) -> tuple[tuple[ValidatedStreamRecord, ...], tuple[QuarantinedRecord, ...]]:
        records: list[ValidatedStreamRecord] = []
        quarantines: list[QuarantinedRecord] = []
        for arrival_index, raw in enumerate(request.events):
            raw_dict = dict(raw)
            event_id = str(raw_dict.get("event_id") or f"unknown-{arrival_index}")
            sku_id = str(raw_dict.get("sku_id") or f"unknown-sku-{arrival_index}")
            try:
                event = validate_single_delta_record(
                    raw_dict, expected_depot_id=request.depot_id, snapshot_cutoff_ts=cutoff
                )
            except (FutureLeakageError, WindowBoundaryError, ValueError, TypeError) as exc:
                code = self._quarantine_code(exc)
                detail = str(exc)
                records.append(
                    ValidatedStreamRecord(
                        arrival_index=arrival_index,
                        raw=raw_dict,
                        event=None,
                        error_code=code,
                        error_detail=detail,
                    )
                )
                quarantines.append(
                    QuarantinedRecord(
                        event_id=event_id,
                        depot_id=request.depot_id,
                        sku_id=sku_id,
                        reason_code=code,
                        detail=detail,
                        raw_payload=raw_dict,
                    )
                )
                continue
            records.append(
                ValidatedStreamRecord(
                    arrival_index=arrival_index, raw=raw_dict, event=event
                )
            )
        return tuple(records), tuple(quarantines)

    @staticmethod
    def _quarantine_code(exc: Exception) -> str:
        if isinstance(exc, FutureLeakageError):
            return "FUTURE_TIMESTAMP_LEAK"
        if isinstance(exc, WindowBoundaryError):
            return "INVALID_EFFECTIVE_WINDOW"
        return "SCHEMA_CONSTRAINT_VIOLATION"

    # ----------------------------------------------------------- ledger reads

    def _load_receipt_row(self, depot_id: str, key: str) -> sqlite3.Row | None:
        with self.store.read_session() as conn:
            return conn.execute(
                "SELECT * FROM publish_receipts WHERE depot_id = ? AND idempotency_key = ?",
                (depot_id, key),
            ).fetchone()

    def _load_watermarks(self, depot_id: str) -> dict[str, SkuWatermarkView]:
        with self.store.read_session() as conn:
            rows = conn.execute(
                "SELECT * FROM sku_order_watermarks WHERE depot_id = ?", (depot_id,)
            ).fetchall()
        result: dict[str, SkuWatermarkView] = {}
        for row in rows:
            result[row["sku_id"]] = SkuWatermarkView(
                sku_id=row["sku_id"],
                applied_event_id=row["applied_event_id"],
                sequence_no=(
                    int(row["applied_sequence_no"]) if row["applied_sequence_no"] is not None else -1
                ),
                event_ts=row["applied_event_ts"],
                correction_id=row["last_correction_id"],
                correction_seq=int(row["last_correction_seq"]) if row["last_correction_seq"] is not None else -1,
            )
        return result

    def _load_applied_events(self, depot_id: str) -> dict[str, AppliedEventView]:
        with self.store.read_session() as conn:
            rows = conn.execute(
                "SELECT event_id, sku_id, payload_hash, lane, sequence_no, event_ts, "
                "correction_id, correction_seq, corrects_event_id "
                "FROM applied_change_events WHERE depot_id = ?",
                (depot_id,),
            ).fetchall()
        return {
            row["event_id"]: AppliedEventView(
                event_id=row["event_id"],
                sku_id=row["sku_id"],
                payload_hash=row["payload_hash"],
                lane=row["lane"],
                sequence_no=(int(row["sequence_no"]) if row["sequence_no"] is not None else None),
                event_ts=row["event_ts"],
                correction_id=row["correction_id"],
                correction_seq=(
                    int(row["correction_seq"]) if row["correction_seq"] is not None else None
                ),
                corrects_event_id=row["corrects_event_id"],
            )
            for row in rows
        }

    def _activation_snapshot(self, depot_id: str, epoch_id: str) -> dict[str, Any]:
        with self.store.read_session() as conn:
            ptr = conn.execute(
                "SELECT * FROM depot_epochs WHERE depot_id = ?", (depot_id,)
            ).fetchone()
            hist = conn.execute(
                "SELECT * FROM epoch_history WHERE epoch_id = ?", (epoch_id,)
            ).fetchone()
        if ptr is None or hist is None:
            return {"epoch_id": epoch_id, "depot_id": depot_id}
        return {
            "depot_id": depot_id,
            "epoch_id": epoch_id,
            "segment_id": ptr["active_segment_id"],
            "previous_epoch_id": hist["previous_epoch_id"],
            "previous_version": int(ptr["version"]) - 1,
            "new_version": int(ptr["version"]),
            "cache_generation": int(ptr["cache_generation"]),
            "fingerprint": ptr["fingerprint"],
            "window_start_ts": hist["window_start_ts"],
            "window_end_ts": hist["window_end_ts"],
            "committed_ts": hist["committed_ts"],
            "recovered_from_committed_attempt": True,
        }

    # ------------------------------------------------------------- helpers

    @staticmethod
    def _resolve_window(request: PublishStreamRequest, cutoff: str) -> tuple[str, str]:
        if request.window_start_ts and request.window_end_ts:
            start = format_iso_utc(parse_iso_utc(request.window_start_ts))
            end = format_iso_utc(parse_iso_utc(request.window_end_ts))
            return start, end
        start_dt = parse_iso_utc(cutoff)
        end_dt = start_dt + dt.timedelta(hours=4)
        return format_iso_utc(start_dt), format_iso_utc(end_dt)

    @staticmethod
    def _count_decisions(outcome: AdjudicationOutcome) -> dict[str, int]:
        counts = {
            "received": len(outcome.verdicts),
            "accepted": 0,
            "accepted_ordinary": 0,
            "accepted_correction": 0,
            "stale_rejected": 0,
            "superseded_correction_rejected": 0,
            "replayed": 0,
            "quarantined": 0,
        }
        for verdict in outcome.verdicts:
            if verdict.decision == DECISION_ACCEPTED:
                counts["accepted"] += 1
                counts["accepted_ordinary"] += 1
            elif verdict.decision == DECISION_ACCEPTED_CORRECTION:
                counts["accepted"] += 1
                counts["accepted_correction"] += 1
            elif verdict.decision == "REJECTED_STALE":
                counts["stale_rejected"] += 1
            elif verdict.decision == "REJECTED_SUPERSEDED_CORRECTION":
                counts["superseded_correction_rejected"] += 1
            elif verdict.decision == "REPLAYED":
                counts["replayed"] += 1
            elif verdict.decision == "QUARANTINED":
                counts["quarantined"] += 1
        return counts

    def _build_receipt(
        self,
        *,
        status: str,
        receipt_id: str,
        key: str,
        request: PublishStreamRequest,
        request_hash: str,
        attempt: int,
        now_ts: str,
        cutoff: str,
        epoch_id: str | None,
        segment_id: str | None,
        parent_segment_id: str | None,
        activation: dict[str, Any] | None,
        outcome: AdjudicationOutcome | None,
        counts: dict[str, int],
        cleanup: Any,
        conflict_code: str | None,
        conflict_detail: str | None,
    ) -> PublishReceipt:
        decisions: tuple[EventAdjudication, ...] = outcome.verdicts if outcome is not None else ()
        return PublishReceipt(
            receipt_id=receipt_id,
            idempotency_key=key,
            depot_id=request.depot_id,
            status=status,
            request_hash=request_hash,
            attempt_count=attempt,
            policy=policy_descriptor(request.policy),
            rulings=tuple(policy_descriptor(request.policy)["rules"]),
            decisions=decisions,
            counts=counts,
            snapshot_cutoff_ts=cutoff,
            epoch_id=epoch_id,
            segment_id=segment_id,
            parent_segment_id=parent_segment_id,
            activation=activation,
            cleanup=cleanup,
            conflict_code=conflict_code,
            conflict_detail=conflict_detail,
            idempotent_replay=False,
            created_ts=now_ts,
            completed_ts=now_ts,
        )

    def _persist_terminal_receipt(
        self,
        *,
        receipt: PublishReceipt,
        attempt: int,
        outcome: AdjudicationOutcome | None,
        quarantines: tuple[QuarantinedRecord, ...],
        accepted_for_watermark: tuple[Any, ...] = (),
        segment_id: str | None = None,
    ) -> None:
        receipt_json = json.dumps(receipt.to_dict(), ensure_ascii=False, sort_keys=True)
        cleanup_json = (
            json.dumps(receipt.cleanup.to_dict(), ensure_ascii=False, sort_keys=True)
            if receipt.cleanup is not None
            else None
        )
        with self.store.write_transaction() as conn:
            conn.execute(
                """
                INSERT INTO publish_receipts (
                    receipt_id, idempotency_key, depot_id, request_hash, status, attempt_count,
                    epoch_id, segment_id, parent_segment_id, counts_json, policy_json,
                    conflict_code, conflict_detail, cleanup_json, receipt_json,
                    created_ts, updated_ts, completed_ts
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(receipt_id) DO UPDATE SET
                    request_hash = excluded.request_hash,
                    status = excluded.status,
                    attempt_count = excluded.attempt_count,
                    epoch_id = excluded.epoch_id,
                    segment_id = excluded.segment_id,
                    parent_segment_id = excluded.parent_segment_id,
                    counts_json = excluded.counts_json,
                    policy_json = excluded.policy_json,
                    conflict_code = excluded.conflict_code,
                    conflict_detail = excluded.conflict_detail,
                    cleanup_json = excluded.cleanup_json,
                    receipt_json = excluded.receipt_json,
                    updated_ts = excluded.updated_ts,
                    completed_ts = excluded.completed_ts
                """,
                (
                    receipt.receipt_id,
                    receipt.idempotency_key,
                    receipt.depot_id,
                    receipt.request_hash,
                    receipt.status,
                    attempt,
                    receipt.epoch_id,
                    receipt.segment_id,
                    receipt.parent_segment_id,
                    json.dumps(receipt.counts, ensure_ascii=False, sort_keys=True),
                    json.dumps(receipt.policy, ensure_ascii=False, sort_keys=True),
                    receipt.conflict_code,
                    receipt.conflict_detail,
                    cleanup_json if receipt.cleanup is not None else None,
                    receipt_json,
                    receipt.created_ts,
                    receipt.completed_ts,
                    receipt.completed_ts,
                ),
            )

            for verdict in receipt.decisions:
                conn.execute(
                    """
                    INSERT OR IGNORE INTO publish_event_decisions (
                        receipt_id, attempt_no, depot_id, arrival_index, event_id, sku_id,
                        decision, reason_code, basis, order_key_json, payload_hash, created_ts
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        receipt.receipt_id,
                        attempt,
                        receipt.depot_id,
                        verdict.arrival_index,
                        verdict.event_id,
                        verdict.sku_id,
                        verdict.decision,
                        verdict.reason_code,
                        verdict.basis,
                        json.dumps(verdict.order_key, ensure_ascii=False, sort_keys=True)
                        if verdict.order_key is not None
                        else None,
                        verdict.payload_hash,
                        receipt.completed_ts,
                    ),
                )

            for item in quarantines:
                conn.execute(
                    """
                    INSERT INTO delta_quarantine (
                        depot_id, event_id, sku_id, reason_code, detail, raw_payload, recorded_ts
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        item.depot_id,
                        item.event_id,
                        item.sku_id,
                        item.reason_code,
                        item.detail,
                        json.dumps(item.raw_payload, ensure_ascii=False, sort_keys=True),
                        receipt.snapshot_cutoff_ts,
                    ),
                )

            if receipt.status == TERMINAL_PUBLISHED and outcome is not None:
                self._persist_watermarks_and_log(
                    conn,
                    receipt=receipt,
                    outcome=outcome,
                    accepted_for_watermark=accepted_for_watermark,
                    segment_id=segment_id or receipt.segment_id or "",
                )

    def _persist_watermarks_and_log(
        self,
        conn: sqlite3.Connection,
        *,
        receipt: PublishReceipt,
        outcome: AdjudicationOutcome,
        accepted_for_watermark: tuple[Any, ...],
        segment_id: str,
    ) -> None:
        # Merge ordinary + correction coordinates per SKU against committed state.
        wm_by_sku: dict[str, dict[str, Any]] = {}
        for adjudicated in outcome.accepted:
            event = adjudicated.event
            slot = wm_by_sku.setdefault(
                event.sku_id,
                {
                    "applied_event_id": None,
                    "sequence_no": -1,
                    "event_ts": None,
                    "price_effective_ts": None,
                    "order_key_json": None,
                    "correction_id": None,
                    "correction_seq": -1,
                },
            )
            if adjudicated.verdict.decision == DECISION_ACCEPTED:
                slot["applied_event_id"] = event.event_id
                slot["sequence_no"] = int(event.sequence_no)
                slot["event_ts"] = event.event_ts
                slot["price_effective_ts"] = event.price_effective_ts
                slot["order_key_json"] = json.dumps(
                    {
                        "sequence_no": int(event.sequence_no),
                        "event_ts": event.event_ts,
                        "price_effective_ts": event.price_effective_ts,
                    },
                    sort_keys=True,
                )
            elif adjudicated.verdict.decision == DECISION_ACCEPTED_CORRECTION and adjudicated.marker:
                slot["correction_id"] = adjudicated.marker.correction_id or f"event:{event.event_id}"
                if adjudicated.marker.correction_seq is not None:
                    slot["correction_seq"] = adjudicated.marker.correction_seq

        for sku_id, slot in wm_by_sku.items():
            conn.execute(
                """
                INSERT INTO sku_order_watermarks (
                    depot_id, sku_id, applied_event_id, applied_sequence_no, applied_event_ts,
                    applied_price_effective_ts, applied_order_key_json,
                    last_correction_id, last_correction_seq, last_receipt_id, updated_ts
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(depot_id, sku_id) DO UPDATE SET
                    applied_event_id = COALESCE(excluded.applied_event_id, sku_order_watermarks.applied_event_id),
                    applied_sequence_no = CASE
                        WHEN excluded.applied_event_id IS NOT NULL THEN excluded.applied_sequence_no
                        ELSE sku_order_watermarks.applied_sequence_no END,
                    applied_event_ts = COALESCE(excluded.applied_event_ts, sku_order_watermarks.applied_event_ts),
                    applied_price_effective_ts = COALESCE(
                        excluded.applied_price_effective_ts, sku_order_watermarks.applied_price_effective_ts),
                    applied_order_key_json = COALESCE(
                        excluded.applied_order_key_json, sku_order_watermarks.applied_order_key_json),
                    last_correction_id = COALESCE(excluded.last_correction_id, sku_order_watermarks.last_correction_id),
                    last_correction_seq = CASE
                        WHEN excluded.last_correction_seq > sku_order_watermarks.last_correction_seq
                        THEN excluded.last_correction_seq
                        ELSE sku_order_watermarks.last_correction_seq END,
                    last_receipt_id = excluded.last_receipt_id,
                    updated_ts = excluded.updated_ts
                """,
                (
                    receipt.depot_id,
                    sku_id,
                    slot["applied_event_id"],
                    slot["sequence_no"],
                    slot["event_ts"],
                    slot["price_effective_ts"],
                    slot["order_key_json"],
                    slot["correction_id"],
                    slot["correction_seq"],
                    receipt.receipt_id,
                    receipt.completed_ts,
                ),
            )

        for adjudicated in outcome.accepted:
            event: SkuDeltaEvent = adjudicated.event
            marker = adjudicated.marker
            lane = "CORRECTION" if adjudicated.verdict.decision == DECISION_ACCEPTED_CORRECTION else "ORDINARY"
            conn.execute(
                """
                INSERT OR IGNORE INTO applied_change_events (
                    depot_id, event_id, sku_id, lane, decision, sequence_no, event_ts,
                    price_effective_ts, order_key_json, correction_id, correction_seq,
                    corrects_event_id, payload_hash, receipt_id, segment_id, payload_json, applied_ts
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    receipt.depot_id,
                    event.event_id,
                    event.sku_id,
                    lane,
                    adjudicated.verdict.decision,
                    int(event.sequence_no),
                    event.event_ts,
                    event.price_effective_ts,
                    json.dumps(
                        {"sequence_no": int(event.sequence_no), "event_ts": event.event_ts},
                        sort_keys=True,
                    ),
                    marker.correction_id if marker else None,
                    marker.correction_seq if marker else None,
                    marker.corrects_event_id if marker else None,
                    adjudicated.verdict.payload_hash or canonical_sha256(event.to_dict()),
                    receipt.receipt_id,
                    segment_id,
                    json.dumps(event.to_dict(), ensure_ascii=False, sort_keys=True),
                    receipt.completed_ts,
                ),
            )
