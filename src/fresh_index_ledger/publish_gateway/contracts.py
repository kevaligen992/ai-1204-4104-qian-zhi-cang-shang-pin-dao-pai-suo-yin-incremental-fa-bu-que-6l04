"""Contracts for the out-of-order change-stream publish gateway and its result receipts."""

from __future__ import annotations

import dataclasses
from dataclasses import dataclass, field
from typing import Any

from fresh_index_ledger.core.epoch_db import LedgerError
from fresh_index_ledger.depot_delta_ingest.contracts import SkuDeltaEvent


# ---------------------------------------------------------------------------
# Adjudication decision vocabulary
# ---------------------------------------------------------------------------

DECISION_ACCEPTED = "ACCEPTED"
DECISION_ACCEPTED_CORRECTION = "ACCEPTED_CORRECTION"
DECISION_REJECTED_STALE = "REJECTED_STALE"
DECISION_REJECTED_SUPERSEDED_CORRECTION = "REJECTED_SUPERSEDED_CORRECTION"
DECISION_REPLAYED = "REPLAYED"
DECISION_QUARANTINED = "QUARANTINED"

TERMINAL_PUBLISHED = "PUBLISHED"
TERMINAL_NO_CHANGES = "NO_CHANGES"
TERMINAL_CONFLICT_FAILED = "CONFLICT_FAILED"
TERMINAL_IN_PROGRESS = "IN_PROGRESS"

# Reason codes (stable contract for receipts and downstream audit).
REASON_ACCEPT_NEWER = "ACCEPT_NEWER_ORDER_KEY"
REASON_ACCEPT_CORRECTION = "ACCEPT_CORRECTION_LANE"
REASON_STALE_BEHIND_WATERMARK = "REJECT_STALE_BEHIND_WATERMARK"
REASON_SUPERSEDED_CORRECTION = "REJECT_SUPERSEDED_CORRECTION"
REASON_REPLAY_EVENT = "REPLAY_EVENT_IDENTICAL"
REASON_REPLAY_CORRECTION = "REPLAY_CORRECTION_IDENTICAL"
REASON_DEDUP_IN_BATCH = "DEDUPLICATED_IN_BATCH"
REASON_CORRECTION_ID_REQUIRED = "CORRECTION_ID_REQUIRED"
REASON_EVENT_ID_PAYLOAD_MISMATCH = "EVENT_ID_PAYLOAD_MISMATCH"
REASON_CORRECTION_ID_PAYLOAD_MISMATCH = "CORRECTION_ID_PAYLOAD_MISMATCH"
REASON_IDEMPOTENCY_KEY_MISMATCH = "IDEMPOTENCY_KEY_PAYLOAD_MISMATCH"

QUARANTINE_REASON_MAP = {
    "FutureLeakageError": "FUTURE_TIMESTAMP_LEAK",
    "WindowBoundaryError": "INVALID_EFFECTIVE_WINDOW",
    "ValueError": "SCHEMA_CONSTRAINT_VIOLATION",
    "TypeError": "SCHEMA_CONSTRAINT_VIOLATION",
}


class PublishGatewayError(LedgerError):
    """Base error for the out-of-order publish gateway."""


class IdempotencyKeyConflict(PublishGatewayError):
    """Raised when an idempotency key is reused with a different request hash."""


class AdjudicationConflict(PublishGatewayError):
    """Hard per-message identity conflict (same event/correction id, different payload)."""

    def __init__(self, reason_code: str, detail: str) -> None:
        super().__init__(detail)
        self.reason_code = reason_code
        self.detail = detail


class PublishConflictError(PublishGatewayError):
    """Raised after a staged segment fails epoch activation; carries the failure receipt."""

    def __init__(self, receipt: "PublishReceipt") -> None:
        super().__init__(f"Publish conflict for {receipt.depot_id}: {receipt.conflict_code}")
        self.receipt = receipt


@dataclass(frozen=True)
class CorrectionMarker:
    """Parsed operations backfill/correction marker carried by a raw stream message."""

    is_correction: bool = False
    correction_id: str | None = None
    correction_seq: int | None = None
    corrects_event_id: str | None = None
    corrects_sequence_no: int | None = None
    scope: str = "current"  # "history" (amends an old fact) or "current" (authoritative current write)
    reason: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "is_correction": self.is_correction,
            "correction_id": self.correction_id,
            "correction_seq": self.correction_seq,
            "corrects_event_id": self.corrects_event_id,
            "corrects_sequence_no": self.corrects_sequence_no,
            "scope": self.scope,
            "reason": self.reason,
        }


@dataclass(frozen=True)
class AdjudicationPolicyConfig:
    """Tunable ruling parameters. The default is the system-adjudicated hybrid policy."""

    name: str = "watermark_plus_correction_lane_v1"
    reject_stale_ordinary: bool = True
    correction_bypasses_business_watermark: bool = True
    require_correction_id: bool = True
    correction_monotonic: bool = True
    strict_identity_payload: bool = True

    def to_dict(self) -> dict[str, Any]:
        return dataclasses.asdict(self)

    @classmethod
    def strict_watermark(cls) -> "AdjudicationPolicyConfig":
        """Naive policy A: every message older than the SKU watermark is dropped, corrections included."""
        return cls(
            name="strict_watermark_only",
            reject_stale_ordinary=True,
            correction_bypasses_business_watermark=False,
            require_correction_id=False,
            correction_monotonic=False,
        )

    @classmethod
    def arrival_last_writer_wins(cls) -> "AdjudicationPolicyConfig":
        """Naive policy B: accept everything in arrival order (marker only relaxes validation)."""
        return cls(
            name="arrival_order_last_writer_wins",
            reject_stale_ordinary=False,
            correction_bypasses_business_watermark=True,
            require_correction_id=False,
            correction_monotonic=False,
        )


@dataclass(frozen=True)
class PublishStreamRequest:
    """Input envelope for the out-of-order incremental publish entry."""

    depot_id: str
    events: tuple[dict[str, Any], ...]
    idempotency_key: str | None = None
    snapshot_cutoff_ts: str | None = None
    epoch_id: str | None = None
    window_start_ts: str | None = None
    window_end_ts: str | None = None
    expected_version: int | None = None
    parent_segment_id: str | None = None
    policy: AdjudicationPolicyConfig = field(default_factory=AdjudicationPolicyConfig)
    request_ts: str | None = None

    def to_hash_payload(self) -> dict[str, Any]:
        """Canonical payload covered by the idempotency request hash."""
        return {
            "depot_id": self.depot_id,
            "snapshot_cutoff_ts": self.snapshot_cutoff_ts,
            "epoch_id": self.epoch_id,
            "window_start_ts": self.window_start_ts,
            "window_end_ts": self.window_end_ts,
            "expected_version": self.expected_version,
            "parent_segment_id": self.parent_segment_id,
            "policy": self.policy.to_dict(),
            "events": list(self.events),
        }


@dataclass(frozen=True)
class EventAdjudication:
    """Per-message verdict with the adjudicated reason and human-auditable basis."""

    arrival_index: int
    event_id: str
    sku_id: str
    decision: str
    reason_code: str
    basis: str
    order_key: dict[str, Any] | None = None
    payload_hash: str | None = None
    correction: CorrectionMarker | None = None
    event: SkuDeltaEvent | None = None
    quarantine_reason: str | None = None
    quarantine_detail: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "arrival_index": self.arrival_index,
            "event_id": self.event_id,
            "sku_id": self.sku_id,
            "decision": self.decision,
            "reason_code": self.reason_code,
            "basis": self.basis,
            "order_key": self.order_key,
            "payload_hash": self.payload_hash,
            "correction": self.correction.to_dict() if self.correction is not None else None,
            "quarantine_reason": self.quarantine_reason,
            "quarantine_detail": self.quarantine_detail,
        }


@dataclass(frozen=True)
class OrphanCleanupRecord:
    """Evidence that a failed staging segment was removed without leaving an orphan."""

    segment_id: str
    depot_id: str
    catalog_row_deleted: bool
    file_removed: bool
    segment_path: str | None
    referenced: bool = False
    detail: str = ""

    def to_dict(self) -> dict[str, Any]:
        return dataclasses.asdict(self)


@dataclass(frozen=True)
class PublishReceipt:
    """Publish result receipt delivered by the gateway (also persisted verbatim as JSON)."""

    receipt_id: str
    idempotency_key: str
    depot_id: str
    status: str
    request_hash: str
    attempt_count: int
    policy: dict[str, Any]
    rulings: tuple[dict[str, Any], ...]
    decisions: tuple[EventAdjudication, ...]
    counts: dict[str, int]
    snapshot_cutoff_ts: str
    epoch_id: str | None = None
    segment_id: str | None = None
    parent_segment_id: str | None = None
    activation: dict[str, Any] | None = None
    cleanup: OrphanCleanupRecord | None = None
    conflict_code: str | None = None
    conflict_detail: str | None = None
    idempotent_replay: bool = False
    created_ts: str = ""
    completed_ts: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "receipt_id": self.receipt_id,
            "idempotency_key": self.idempotency_key,
            "depot_id": self.depot_id,
            "status": self.status,
            "idempotent_replay": self.idempotent_replay,
            "attempt_count": self.attempt_count,
            "request_hash": self.request_hash,
            "policy": self.policy,
            "rulings": list(self.rulings),
            "counts": dict(self.counts),
            "snapshot_cutoff_ts": self.snapshot_cutoff_ts,
            "epoch_id": self.epoch_id,
            "segment_id": self.segment_id,
            "parent_segment_id": self.parent_segment_id,
            "activation": self.activation,
            "cleanup": self.cleanup.to_dict() if self.cleanup is not None else None,
            "conflict_code": self.conflict_code,
            "conflict_detail": self.conflict_detail,
            "decisions": [item.to_dict() for item in self.decisions],
            "created_ts": self.created_ts,
            "completed_ts": self.completed_ts,
        }

    def with_replay(self, replay_ts: str) -> "PublishReceipt":
        return dataclasses.replace(
            self,
            idempotent_replay=True,
            completed_ts=replay_ts,
        )

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "PublishReceipt":
        """Reconstruct a receipt from its persisted JSON form (replay path)."""
        cleanup_data = data.get("cleanup")
        cleanup = OrphanCleanupRecord(**cleanup_data) if isinstance(cleanup_data, dict) else None
        decisions: list[EventAdjudication] = []
        for item in data.get("decisions", ()):  # type: ignore[arg-type]
            correction_data = item.get("correction")
            correction = (
                CorrectionMarker(**correction_data) if isinstance(correction_data, dict) else None
            )
            decisions.append(
                EventAdjudication(
                    arrival_index=int(item["arrival_index"]),
                    event_id=str(item["event_id"]),
                    sku_id=str(item["sku_id"]),
                    decision=str(item["decision"]),
                    reason_code=str(item["reason_code"]),
                    basis=str(item["basis"]),
                    order_key=item.get("order_key"),
                    payload_hash=item.get("payload_hash"),
                    correction=correction,
                    event=None,
                    quarantine_reason=item.get("quarantine_reason"),
                    quarantine_detail=item.get("quarantine_detail"),
                )
            )
        return cls(
            receipt_id=str(data["receipt_id"]),
            idempotency_key=str(data["idempotency_key"]),
            depot_id=str(data["depot_id"]),
            status=str(data["status"]),
            request_hash=str(data["request_hash"]),
            attempt_count=int(data.get("attempt_count", 1)),
            policy=dict(data.get("policy") or {}),
            rulings=tuple(data.get("rulings") or ()),
            decisions=tuple(decisions),
            counts=dict(data.get("counts") or {}),
            snapshot_cutoff_ts=str(data["snapshot_cutoff_ts"]),
            epoch_id=data.get("epoch_id"),
            segment_id=data.get("segment_id"),
            parent_segment_id=data.get("parent_segment_id"),
            activation=data.get("activation"),
            cleanup=cleanup,
            conflict_code=data.get("conflict_code"),
            conflict_detail=data.get("conflict_detail"),
            idempotent_replay=bool(data.get("idempotent_replay", False)),
            created_ts=str(data.get("created_ts", "")),
            completed_ts=str(data.get("completed_ts", "")),
        )
