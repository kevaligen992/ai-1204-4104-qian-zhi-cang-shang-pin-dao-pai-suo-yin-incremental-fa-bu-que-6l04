"""M8 publish_gateway: out-of-order change-stream adjudication, independent
immutable segment publication, conflict orphan cleanup, and idempotent receipts.

Public entry points
-------------------
- :class:`PublishStreamService` — orchestrates validate -> adjudicate -> segment
  -> atomic epoch switch -> receipt ledger with orphan compensation.
- :func:`coerce_request` — build a :class:`PublishStreamRequest` from a dict.
- :func:`adjudicate_stream` — pure deterministic policy engine.
- :func:`discard_staged_segment` — reference-safe orphan segment cleanup.
- :class:`PublishReceipt` / :class:`PublishStreamRequest` /
  :class:`AdjudicationPolicyConfig` — contracts and policy presets.
"""

from .adjudicator import (
    RULING_RULES,
    AdjudicatedEvent,
    AdjudicationOutcome,
    OrderKey,
    OutOfOrderAdjudicator,
    ValidatedStreamRecord,
    adjudicate_stream,
    make_order_key,
    parse_correction_marker,
    policy_descriptor,
)
from .contracts import (
    DECISION_ACCEPTED,
    DECISION_ACCEPTED_CORRECTION,
    DECISION_QUARANTINED,
    DECISION_REJECTED_SUPERSEDED_CORRECTION,
    DECISION_REJECTED_STALE,
    DECISION_REPLAYED,
    REASON_ACCEPT_CORRECTION,
    REASON_ACCEPT_NEWER,
    REASON_CORRECTION_ID_REQUIRED,
    REASON_STALE_BEHIND_WATERMARK,
    TERMINAL_CONFLICT_FAILED,
    TERMINAL_NO_CHANGES,
    TERMINAL_PUBLISHED,
    AdjudicationConflict,
    AdjudicationPolicyConfig,
    CorrectionMarker,
    EventAdjudication,
    IdempotencyKeyConflict,
    OrphanCleanupRecord,
    PublishConflictError,
    PublishGatewayError,
    PublishReceipt,
    PublishStreamRequest,
)
from .orphan_cleanup import discard_staged_segment, sweep_unreferenced_segments
from .service import PublishStreamService, coerce_request

__all__ = [
    "AdjudicatedEvent",
    "AdjudicationConflict",
    "AdjudicationOutcome",
    "AdjudicationPolicyConfig",
    "CorrectionMarker",
    "DECISION_ACCEPTED",
    "DECISION_ACCEPTED_CORRECTION",
    "DECISION_QUARANTINED",
    "DECISION_REJECTED_SUPERSEDED_CORRECTION",
    "DECISION_REJECTED_STALE",
    "DECISION_REPLAYED",
    "EventAdjudication",
    "IdempotencyKeyConflict",
    "OrderKey",
    "OrphanCleanupRecord",
    "OutOfOrderAdjudicator",
    "PublishConflictError",
    "PublishGatewayError",
    "PublishReceipt",
    "PublishStreamRequest",
    "PublishStreamService",
    "REASON_ACCEPT_CORRECTION",
    "REASON_ACCEPT_NEWER",
    "REASON_CORRECTION_ID_REQUIRED",
    "REASON_STALE_BEHIND_WATERMARK",
    "RULING_RULES",
    "TERMINAL_CONFLICT_FAILED",
    "TERMINAL_NO_CHANGES",
    "TERMINAL_PUBLISHED",
    "ValidatedStreamRecord",
    "adjudicate_stream",
    "coerce_request",
    "discard_staged_segment",
    "make_order_key",
    "parse_correction_marker",
    "policy_descriptor",
    "sweep_unreferenced_segments",
]
