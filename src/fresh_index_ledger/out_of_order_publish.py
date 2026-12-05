"""Compatibility entry module for the out-of-order publish adjudication feature.

The canonical implementation lives in :mod:`fresh_index_ledger.publish_gateway`
(M8).  This module re-exports its public surface under the domain name used by
the task statement ("乱序报文接纳口径 / 发布回执") so callers can import either
path:

    from fresh_index_ledger.out_of_order_publish import (
        OutOfOrderPublishService, PublishResultReceipt, OutOfOrderAdjudicator,
    )
"""

from __future__ import annotations

from fresh_index_ledger.publish_gateway.adjudicator import (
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
from fresh_index_ledger.publish_gateway.contracts import (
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
from fresh_index_ledger.publish_gateway.orphan_cleanup import (
    discard_staged_segment,
    sweep_unreferenced_segments,
)
from fresh_index_ledger.publish_gateway.service import PublishStreamService, coerce_request

# Descriptive aliases for the publish-entry vocabulary.
OutOfOrderPublishService = PublishStreamService
StreamPublishService = PublishStreamService
PublishResultReceipt = PublishReceipt
OutOfOrderPublishRequest = PublishStreamRequest
AcceptancePolicy = AdjudicationPolicyConfig

__all__ = [
    "AcceptancePolicy",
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
    "OutOfOrderPublishRequest",
    "OutOfOrderPublishService",
    "PublishConflictError",
    "PublishGatewayError",
    "PublishResultReceipt",
    "PublishReceipt",
    "PublishStreamRequest",
    "PublishStreamService",
    "REASON_ACCEPT_CORRECTION",
    "REASON_ACCEPT_NEWER",
    "REASON_CORRECTION_ID_REQUIRED",
    "REASON_STALE_BEHIND_WATERMARK",
    "RULING_RULES",
    "StreamPublishService",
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
