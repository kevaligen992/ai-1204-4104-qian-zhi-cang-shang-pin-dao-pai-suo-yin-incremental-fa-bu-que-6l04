"""Pure out-of-order adjudication engine for the incremental publish entry.

The gateway receives a change stream whose *arrival order* may differ from the
business order of the underlying price / stock facts (queue delay).  Two naive
rulings are known to be unsafe:

* strict watermark drop (``AdjudicationPolicyConfig.strict_watermark``): an
  old message behind the per-SKU product timestamp is always discarded.  This
  blocks stale-price backflow but also discards operations' retroactive
  corrections (补录), which legitimately carry old business timestamps.
* arrival-order last-writer-wins with a correction marker
  (``AdjudicationPolicyConfig.arrival_last_writer_wins``): every message is
  applied in arrival order.  A delayed ordinary old price then overwrites the
  newer price -> price regression (价格回退), and interleaved corrections can
  do the same.

The system-adjudicated ruling implemented here is
``watermark_plus_correction_lane_v1``:

1. Every record first passes the existing schema / half-open-window /
   no-future-leak guards; failures are quarantined with a reason code.
2. Each message carries two ordering coordinates: the producer order key
   ``(sequence_no, event_ts)`` (the SKU's "product moment") and, for
   corrections, a monotonic correction coordinate
   ``(correction_seq, correction_id)`` plus an optional target linkage.
3. Ordinary (non-correction) messages are accepted only when their order key
   is strictly newer than the committed per-SKU watermark (or the provisional
   watermark of the current stream).  Older late messages are
   ``REJECTED_STALE`` with the watermark basis recorded.  This is the
  anti-stale-price-backflow gate.
4. Explicitly marked corrections ride a separate correction lane: they are
  admitted even when their business timestamp is old (the 补录 channel), but
  require a stable ``correction_id``, are idempotent on that id, and are
  rejected when a newer correction for the same SKU/target was already
  applied (monotonic correction lane).
5. Accepted events are folded into the new immutable segment in *authoritative
  business order*, not raw arrival order: ordinary facts ascend by
  ``(sequence_no, event_ts)``; a history correction is positioned at the key of
  the fact it amends (so the corrected old fact folds before a later ordinary
  adjustment); a current-scope correction is the authoritative last write.
  The segment itself is always a brand-new immutable segment; old segments are
  never rewritten.

Every verdict carries a stable ``reason_code`` and a Chinese ``basis`` string so
the publish receipt itself is the auditable adjudication record.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping

from fresh_index_ledger.core.epoch_db import canonical_sha256, parse_iso_utc
from fresh_index_ledger.depot_delta_ingest.contracts import SkuDeltaEvent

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
    REASON_CORRECTION_ID_PAYLOAD_MISMATCH,
    REASON_DEDUP_IN_BATCH,
    REASON_EVENT_ID_PAYLOAD_MISMATCH,
    REASON_REPLAY_CORRECTION,
    REASON_REPLAY_EVENT,
    REASON_SUPERSEDED_CORRECTION,
    REASON_STALE_BEHIND_WATERMARK,
    AdjudicationConflict,
    AdjudicationPolicyConfig,
    CorrectionMarker,
    EventAdjudication,
)

POLICY_NAME = "watermark_plus_correction_lane_v1"
POLICY_VERSION = "1.0"

# Human-auditable ruling basis texts (the "依据" delivered in every receipt).
BASIS_ACCEPT_NEWER = (
    "普通价库报文的次序键 (sequence_no, event_ts) 新于该 SKU 已发布商品水位，"
    "按单调业务次序接纳并产出独立段；旧段保持不可变。"
)
BASIS_ACCEPT_CORRECTION = (
    "运营追溯修正携带 correction_id 与修正标记，走独立修正通道："
    "其业务时刻虽早于当前商品水位，仍予接纳以兼容补录；"
    "修正按 correction_id 幂等、按 correction_seq 单调，且落段时按被修正事实的次序折叠，"
    "不会让旧普通报文造成价格回退。"
)
BASIS_STALE = (
    "该普通报文的次序键早于/等于该 SKU 当前已发布商品水位，"
    "判定为队列延迟到达的早前报文；若接纳将使过期价格/库存倒灌并回退新状态，"
    "依单调水位口径拦弃。运营补录请显式携带 is_correction 与 correction_id 走修正通道。"
)
BASIS_SUPERSEDED_CORRECTION = (
    "该修正的修正序号不新于同一 SKU 已应用的修正（或同一批次内已接纳的更新修正），"
    "为避免旧修正覆盖新修正，依修正通道单调口径拦弃。"
)
BASIS_REPLAY_EVENT = "event_id 已在先前已发布回执中以相同载荷应用，重试不重复建段，直接回放回执。"
BASIS_REPLAY_CORRECTION = "correction_id 已应用且载荷一致，修正重试幂等，不重复产出段。"
BASIS_DEDUP_BATCH = "同一发布流内 event_id 与载荷完全重复，按去重回放处理，仅保留一次接纳。"
BASIS_CORRECTION_ID_REQUIRED = (
    "标记为修正的报文必须携带非空 correction_id（或 correction_no/revision_id），"
    "否则无法对补录做幂等与单调裁定，转入隔离。"
)
BASIS_QUARANTINE = "报文未通过既有结构/半开窗口/无未来泄漏校验，转入隔离表，不参与接纳与建段。"

RULING_RULES: tuple[dict[str, str], ...] = (
    {
        "rule_id": "R1_VALIDATE_FIRST",
        "title": "先校验后裁定",
        "basis": "所有报文先过 schema、半开窗口 [start,end) 与未来时间/促销价泄漏守卫；"
        "不合格记录隔离并附原因，不进入接纳口径。",
    },
    {
        "rule_id": "R2_ORDINARY_WATERMARK",
        "title": "普通报文单调商品水位",
        "basis": "非修正报文以 (sequence_no, event_ts) 为商品次序键；"
        "次序键不新于该 SKU 已发布水位（含本批临时水位）一律 REJECTED_STALE，"
        "阻断队列延迟的早前调价/库存报文造成过期价格倒灌与价格回退。",
    },
    {
        "rule_id": "R3_CORRECTION_LANE",
        "title": "修正报文独立通道兼容补录",
        "basis": "显式修正标记 + 稳定 correction_id 的追溯修正不受业务时刻水位限制，"
        "即使 event_ts 很早也接纳；correction_id 相同且载荷一致即幂等回放，"
        "同 id 不同载荷判冲突；correction_seq 单调，旧修正不得覆盖新修正。",
    },
    {
        "rule_id": "R4_CANONICAL_FOLD",
        "title": "按权威业务次序折叠入新段",
        "basis": "被接纳事件不按原始到达顺序覆写，而按权威次序折叠："
        "普通事件按 (sequence_no, event_ts) 升序；历史修正定位到被修正事实的次序；"
        "current 作用域修正作为权威末写。每次发布产出全新 segment_id，旧段文件与目录登记不改。",
    },
    {
        "rule_id": "R5_ATOMIC_PUBLISH_AND_IDEMPOTENT_RETRY",
        "title": "冲突清孤儿与键幂等",
        "basis": "段先落盘登记，世代 CAS/窗口切换失败时补偿删除本次未被引用的段文件与目录行，"
        "不留孤儿段；同一 idempotency_key 的成功重试直接回放原回执，"
        "失败重试重新裁定且不产生重复段/世代/水位。",
    },
)


def policy_descriptor(policy: AdjudicationPolicyConfig | None = None) -> dict[str, Any]:
    """Return the machine-readable ruling statement embedded in every receipt."""
    cfg = policy or AdjudicationPolicyConfig()
    return {
        "policy_name": cfg.name,
        "policy_version": POLICY_VERSION,
        "ruling": "watermark_gated_ordinary_lane_plus_monotonic_correction_lane",
        "decision_table": [
            {
                "condition": "校验失败（结构/窗口/未来泄漏）",
                "decision": DECISION_QUARANTINED,
                "reason_code": "QUARANTINE_*",
            },
            {
                "condition": "event_id 已应用且载荷一致（跨请求重投/重试）",
                "decision": DECISION_REPLAYED,
                "reason_code": REASON_REPLAY_EVENT,
            },
            {
                "condition": "同流内 event_id 重复且载荷一致",
                "decision": DECISION_REPLAYED,
                "reason_code": REASON_DEDUP_IN_BATCH,
            },
            {
                "condition": "修正标记且 correction_id 已应用、载荷一致",
                "decision": DECISION_REPLAYED,
                "reason_code": REASON_REPLAY_CORRECTION,
            },
            {
                "condition": "修正报文缺少 correction_id",
                "decision": DECISION_QUARANTINED,
                "reason_code": REASON_CORRECTION_ID_REQUIRED,
            },
            {
                "condition": "修正序号不新于已应用/本批更新修正",
                "decision": DECISION_REJECTED_SUPERSEDED_CORRECTION,
                "reason_code": REASON_SUPERSEDED_CORRECTION,
            },
            {
                "condition": "修正报文（合法、未重复、未被更新修正取代）",
                "decision": DECISION_ACCEPTED_CORRECTION,
                "reason_code": REASON_ACCEPT_CORRECTION,
            },
            {
                "condition": "普通报文次序键 <= SKU 已发布/本批水位",
                "decision": DECISION_REJECTED_STALE,
                "reason_code": REASON_STALE_BEHIND_WATERMARK,
            },
            {
                "condition": "普通报文次序键 > SKU 已发布/本批水位",
                "decision": DECISION_ACCEPTED,
                "reason_code": REASON_ACCEPT_NEWER,
            },
            {
                "condition": "同一 event_id/correction_id 但载荷不同",
                "decision": "HARD_CONFLICT",
                "reason_code": REASON_EVENT_ID_PAYLOAD_MISMATCH,
            },
        ],
        "rules": list(RULING_RULES),
    }


@dataclass(frozen=True)
class OrderKey:
    """Comparable producer/business ordering coordinate for one SKU fact."""

    sequence_no: int
    event_ts: str
    event_dt: Any  # timezone-aware datetime
    price_effective_ts: str | None = None

    def tuple_key(self) -> tuple[int, Any]:
        return (self.sequence_no, self.event_dt)

    def to_dict(self) -> dict[str, Any]:
        return {
            "sequence_no": self.sequence_no,
            "event_ts": self.event_ts,
            "price_effective_ts": self.price_effective_ts,
        }


def make_order_key(event: SkuDeltaEvent) -> OrderKey:
    return OrderKey(
        sequence_no=int(event.sequence_no),
        event_ts=event.event_ts,
        event_dt=parse_iso_utc(event.event_ts),
        price_effective_ts=event.price_effective_ts,
    )


def parse_optional_int(raw: Mapping[str, Any], *names: str) -> int | None:
    for name in names:
        if name in raw and raw[name] not in (None, ""):
            try:
                return int(raw[name])
            except (TypeError, ValueError):
                continue
    return None


def parse_correction_marker(raw: Mapping[str, Any]) -> CorrectionMarker:
    """Extract the operations correction marker from a raw stream message.

    Accepts the explicit ``is_correction`` boolean as well as common marker
    aliases (``correction`` / ``correction_id`` presence / ``op=correction``).
    """
    flag = raw.get("is_correction", raw.get("correction", False))
    if isinstance(flag, str):
        is_correction = flag.strip().lower() in {"1", "true", "yes", "y", "on"}
    else:
        is_correction = bool(flag)
    op = str(raw.get("op", "upsert")).strip().lower()
    if op == "correction":
        is_correction = True

    correction_id = raw.get("correction_id") or raw.get("correction_no") or raw.get("revision_id")
    correction_id = str(correction_id).strip() if correction_id not in (None, "") else None
    if correction_id:
        is_correction = True

    correction_seq = parse_optional_int(
        raw, "correction_seq", "correction_sequence_no", "correction_version", "revision"
    )
    corrects_event_id = raw.get("corrects_event_id") or raw.get("corrects_event") or raw.get("supersedes_event_id")
    corrects_event_id = str(corrects_event_id).strip() if corrects_event_id not in (None, "") else None
    corrects_seq = parse_optional_int(raw, "corrects_sequence_no", "corrects_seq", "target_sequence_no")

    scope_raw = str(raw.get("correction_scope", "")).strip().lower()
    if scope_raw in {"history", "retroactive", "backfill", "trace"}:
        scope = "history"
    elif scope_raw in {"current", "snapshot", "current_state"}:
        scope = "current"
    else:
        scope = "history" if (corrects_event_id or corrects_seq is not None) else "current"

    reason = str(raw.get("correction_reason") or raw.get("adjustment_reason") or raw.get("reason") or "").strip()
    return CorrectionMarker(
        is_correction=is_correction,
        correction_id=correction_id,
        correction_seq=correction_seq,
        corrects_event_id=corrects_event_id,
        corrects_sequence_no=corrects_seq,
        scope=scope,
        reason=reason,
    )


@dataclass(frozen=True)
class ValidatedStreamRecord:
    """One raw stream position after the M1 validation guards."""

    arrival_index: int
    raw: dict[str, Any]
    event: SkuDeltaEvent | None
    error_code: str | None = None
    error_detail: str | None = None


@dataclass(frozen=True)
class AppliedEventView:
    """Persisted view of an already published change event used for replay checks."""

    event_id: str
    sku_id: str
    payload_hash: str
    lane: str
    sequence_no: int | None
    event_ts: str | None
    correction_id: str | None
    correction_seq: int | None
    corrects_event_id: str | None


@dataclass(frozen=True)
class SkuWatermarkView:
    """Committed per-SKU ordering watermark from the publish ledger."""

    sku_id: str
    applied_event_id: str | None
    sequence_no: int
    event_ts: str | None
    correction_id: str | None
    correction_seq: int


@dataclass(frozen=True)
class AdjudicatedEvent:
    """An accepted event plus its verdict and segment fold coordinates."""

    event: SkuDeltaEvent
    verdict: EventAdjudication
    marker: CorrectionMarker
    fold_rank: int
    fold_key: tuple[int, Any]


@dataclass(frozen=True)
class AdjudicationOutcome:
    verdicts: tuple[EventAdjudication, ...]
    accepted: tuple[AdjudicatedEvent, ...]

    @property
    def accepted_events(self) -> tuple[SkuDeltaEvent, ...]:
        return tuple(item.event for item in self.ordered_segment_events)

    @property
    def ordered_segment_events(self) -> tuple[SkuDeltaEvent, ...]:
        """Accepted events ordered by authoritative fold order for the segment builder."""
        ordered = sorted(self.accepted, key=lambda item: (item.event.sku_id, item.fold_rank, item.fold_key))
        return tuple(item.event for item in ordered)


def _quarantine_verdict(record: ValidatedStreamRecord) -> EventAdjudication:
    event_id = str(record.raw.get("event_id") or f"unknown-{record.arrival_index}")
    sku_id = str(record.raw.get("sku_id") or f"unknown-sku-{record.arrival_index}")
    return EventAdjudication(
        arrival_index=record.arrival_index,
        event_id=event_id,
        sku_id=sku_id,
        decision=DECISION_QUARANTINED,
        reason_code=record.error_code or "SCHEMA_CONSTRAINT_VIOLATION",
        basis=BASIS_QUARANTINE,
        quarantine_reason=record.error_code,
        quarantine_detail=record.error_detail,
    )


def adjudicate_stream(
    records: tuple[ValidatedStreamRecord, ...],
    *,
    depot_id: str = "",
    policy: AdjudicationPolicyConfig | None = None,
    watermarks: Mapping[str, SkuWatermarkView] | None = None,
    applied_events: Mapping[str, AppliedEventView] | None = None,
) -> AdjudicationOutcome:
    """Adjudicate an entire arrival-ordered stream against committed ledger state.

    Pure function: no SQLite or filesystem access, so the ruling is unit-testable
    and deterministic.  Raises :class:`AdjudicationConflict` on hard identity
    conflicts before any segment is staged.
    """
    cfg = policy or AdjudicationPolicyConfig()
    watermarks = watermarks or {}
    applied_events = applied_events or {}

    verdicts: list[EventAdjudication] = []
    accepted: list[AdjudicatedEvent] = []

    # Provisional state inside this stream (arrival-ordered adjudication).
    provisional_ordinary_key: dict[str, OrderKey] = {}
    provisional_correction_seq: dict[str, int] = {}
    batch_event_hashes: dict[str, str] = {}
    batch_correction_hashes: dict[str, str] = {}

    # Map event ids / sequence keys present in the accepted batch so history
    # corrections can be positioned at the fact they amend.
    batch_event_by_id: dict[str, SkuDeltaEvent] = {}
    batch_ordinary_key_by_sku_seq: dict[tuple[str, int], OrderKey] = {}

    for record in records:
        if record.event is None:
            verdicts.append(_quarantine_verdict(record))
            continue

        event = record.event
        payload_hash = canonical_sha256(event.to_dict())
        marker = parse_correction_marker(record.raw)
        order_key = make_order_key(event)
        committed_wm = watermarks.get(event.sku_id)

        # -- 1. Durable event-id identity (cross-request redelivery / retry) ----
        prior_event = applied_events.get(event.event_id)
        if prior_event is not None:
            if prior_event.payload_hash == payload_hash:
                verdicts.append(
                    EventAdjudication(
                        arrival_index=record.arrival_index,
                        event_id=event.event_id,
                        sku_id=event.sku_id,
                        decision=DECISION_REPLAYED,
                        reason_code=REASON_REPLAY_EVENT,
                        basis=BASIS_REPLAY_EVENT,
                        order_key=order_key.to_dict(),
                        payload_hash=payload_hash,
                        correction=marker,
                    )
                )
                continue
            if cfg.strict_identity_payload:
                raise AdjudicationConflict(
                    REASON_EVENT_ID_PAYLOAD_MISMATCH,
                    f"event_id {event.event_id!r} already applied with a different payload "
                    f"(depot={depot_id}); refusing to overwrite identity",
                )

        # -- 2. In-stream duplicate event_id -------------------------------------
        if event.event_id in batch_event_hashes:
            if batch_event_hashes[event.event_id] == payload_hash:
                verdicts.append(
                    EventAdjudication(
                        arrival_index=record.arrival_index,
                        event_id=event.event_id,
                        sku_id=event.sku_id,
                        decision=DECISION_REPLAYED,
                        reason_code=REASON_DEDUP_IN_BATCH,
                        basis=BASIS_DEDUP_BATCH,
                        order_key=order_key.to_dict(),
                        payload_hash=payload_hash,
                        correction=marker,
                    )
                )
                continue
            if cfg.strict_identity_payload:
                raise AdjudicationConflict(
                    REASON_EVENT_ID_PAYLOAD_MISMATCH,
                    f"Same event_id {event.event_id!r} appears twice in one stream with different payloads",
                )
        batch_event_hashes[event.event_id] = payload_hash
        batch_event_by_id[event.event_id] = event
        batch_ordinary_key_by_sku_seq[(event.sku_id, event.sequence_no)] = order_key

        # -- 3. Correction lane --------------------------------------------------
        # The default ruling opens a dedicated correction channel; the strict
        # watermark preset closes it so corrections are gated by the ordinary
        # product watermark like every other message.
        use_correction_lane = marker.is_correction and cfg.correction_bypasses_business_watermark
        if use_correction_lane:
            if cfg.require_correction_id and not marker.correction_id:
                verdicts.append(
                    EventAdjudication(
                        arrival_index=record.arrival_index,
                        event_id=event.event_id,
                        sku_id=event.sku_id,
                        decision=DECISION_QUARANTINED,
                        reason_code=REASON_CORRECTION_ID_REQUIRED,
                        basis=BASIS_CORRECTION_ID_REQUIRED,
                        order_key=order_key.to_dict(),
                        payload_hash=payload_hash,
                        correction=marker,
                        quarantine_reason=REASON_CORRECTION_ID_REQUIRED,
                        quarantine_detail="correction marker present but correction_id is empty",
                    )
                )
                continue

            cid = marker.correction_id or f"event:{event.event_id}"
            prior_correction = next(
                (view for view in applied_events.values() if view.correction_id == cid),
                None,
            )
            if prior_correction is not None:
                if prior_correction.payload_hash == payload_hash:
                    verdicts.append(
                        EventAdjudication(
                            arrival_index=record.arrival_index,
                            event_id=event.event_id,
                            sku_id=event.sku_id,
                            decision=DECISION_REPLAYED,
                            reason_code=REASON_REPLAY_CORRECTION,
                            basis=BASIS_REPLAY_CORRECTION,
                            order_key=order_key.to_dict(),
                            payload_hash=payload_hash,
                            correction=marker,
                        )
                    )
                    continue
                if cfg.strict_identity_payload:
                    raise AdjudicationConflict(
                        REASON_CORRECTION_ID_PAYLOAD_MISMATCH,
                        f"correction_id {cid!r} already applied with a different payload",
                    )

            if cid in batch_correction_hashes:
                if batch_correction_hashes[cid] == payload_hash:
                    verdicts.append(
                        EventAdjudication(
                            arrival_index=record.arrival_index,
                            event_id=event.event_id,
                            sku_id=event.sku_id,
                            decision=DECISION_REPLAYED,
                            reason_code=REASON_DEDUP_IN_BATCH,
                            basis=BASIS_DEDUP_BATCH,
                            order_key=order_key.to_dict(),
                            payload_hash=payload_hash,
                            correction=marker,
                        )
                    )
                    continue
                if cfg.strict_identity_payload:
                    raise AdjudicationConflict(
                        REASON_CORRECTION_ID_PAYLOAD_MISMATCH,
                        f"correction_id {cid!r} appears twice in one stream with different payloads",
                    )
            batch_correction_hashes[cid] = payload_hash

            if cfg.correction_monotonic and marker.correction_seq is not None:
                committed_cseq = committed_wm.correction_seq if committed_wm is not None else -1
                provisional_cseq = provisional_correction_seq.get(event.sku_id, -1)
                if marker.correction_seq <= max(committed_cseq, provisional_cseq):
                    verdict = EventAdjudication(
                        arrival_index=record.arrival_index,
                        event_id=event.event_id,
                        sku_id=event.sku_id,
                        decision=DECISION_REJECTED_SUPERSEDED_CORRECTION,
                        reason_code=REASON_SUPERSEDED_CORRECTION,
                        basis=BASIS_SUPERSEDED_CORRECTION,
                        order_key=order_key.to_dict(),
                        payload_hash=payload_hash,
                        correction=marker,
                    )
                    verdicts.append(verdict)
                    continue
                provisional_correction_seq[event.sku_id] = marker.correction_seq

            fold_rank, fold_key = _correction_fold_coordinate(
                marker=marker,
                event=event,
                order_key=order_key,
                batch_event_by_id=batch_event_by_id,
                batch_ordinary_key_by_sku_seq=batch_ordinary_key_by_sku_seq,
                applied_events=applied_events,
            )
            verdict = EventAdjudication(
                arrival_index=record.arrival_index,
                event_id=event.event_id,
                sku_id=event.sku_id,
                decision=DECISION_ACCEPTED_CORRECTION,
                reason_code=REASON_ACCEPT_CORRECTION,
                basis=BASIS_ACCEPT_CORRECTION,
                order_key=order_key.to_dict(),
                payload_hash=payload_hash,
                correction=marker,
            )
            verdicts.append(verdict)
            accepted.append(AdjudicatedEvent(event, verdict, marker, fold_rank, fold_key))
            continue

        # -- 4. Ordinary lane with monotonic product watermark ------------------
        reference_key = provisional_ordinary_key.get(event.sku_id)
        if reference_key is None and committed_wm is not None and committed_wm.applied_event_id:
            reference_key = OrderKey(
                sequence_no=committed_wm.sequence_no,
                event_ts=committed_wm.event_ts or event.event_ts,
                event_dt=parse_iso_utc(committed_wm.event_ts or event.event_ts),
            )

        if cfg.reject_stale_ordinary and reference_key is not None and order_key.tuple_key() <= reference_key.tuple_key():
            basis = (
                f"{BASIS_STALE} 当前水位="
                f"(sequence_no={reference_key.sequence_no}, event_ts={reference_key.event_ts})；"
                f"本报文=(sequence_no={order_key.sequence_no}, event_ts={order_key.event_ts})。"
            )
            verdicts.append(
                EventAdjudication(
                    arrival_index=record.arrival_index,
                    event_id=event.event_id,
                    sku_id=event.sku_id,
                    decision=DECISION_REJECTED_STALE,
                    reason_code=REASON_STALE_BEHIND_WATERMARK,
                    basis=basis,
                    order_key=order_key.to_dict(),
                    payload_hash=payload_hash,
                    correction=marker,
                )
            )
            continue

        if reference_key is None or order_key.tuple_key() > reference_key.tuple_key():
            provisional_ordinary_key[event.sku_id] = order_key

        fold_key = order_key.tuple_key()
        verdict = EventAdjudication(
            arrival_index=record.arrival_index,
            event_id=event.event_id,
            sku_id=event.sku_id,
            decision=DECISION_ACCEPTED,
            reason_code=REASON_ACCEPT_NEWER,
            basis=BASIS_ACCEPT_NEWER,
            order_key=order_key.to_dict(),
            payload_hash=payload_hash,
            correction=marker,
        )
        verdicts.append(verdict)
        accepted.append(AdjudicatedEvent(event, verdict, marker, 0, fold_key))

    return AdjudicationOutcome(verdicts=tuple(verdicts), accepted=tuple(accepted))


def _correction_fold_coordinate(
    *,
    marker: CorrectionMarker,
    event: SkuDeltaEvent,
    order_key: OrderKey,
    batch_event_by_id: Mapping[str, SkuDeltaEvent],
    batch_ordinary_key_by_sku_seq: Mapping[tuple[str, int], OrderKey],
    applied_events: Mapping[str, AppliedEventView],
) -> tuple[int, tuple[int, Any]]:
    """Compute where a correction folds relative to ordinary facts.

    History corrections sit at the position of the fact they amend; current-scope
    corrections are authoritative last writes (rank 1, maximal key).
    """
    if marker.scope == "current" and not marker.corrects_event_id and marker.corrects_sequence_no is None:
        return 1, (10**12, parse_iso_utc("2999-12-31T23:59:59Z"))

    target_key: OrderKey | None = None
    if marker.corrects_event_id and marker.corrects_event_id in batch_event_by_id:
        target_event = batch_event_by_id[marker.corrects_event_id]
        target_key = make_order_key(target_event)
    elif marker.corrects_event_id and marker.corrects_event_id in applied_events:
        view = applied_events[marker.corrects_event_id]
        if view.event_ts:
            target_key = OrderKey(
                sequence_no=view.sequence_no if view.sequence_no is not None else event.sequence_no,
                event_ts=view.event_ts,
                event_dt=parse_iso_utc(view.event_ts),
            )
    elif marker.corrects_sequence_no is not None:
        target_key = batch_ordinary_key_by_sku_seq.get((event.sku_id, marker.corrects_sequence_no))

    if target_key is not None:
        return 0, target_key.tuple_key()

    # No resolvable target: the correction carries the corrected fact's own old
    # business time, so fold at that business position (before newer ordinaries).
    return 0, order_key.tuple_key()


class OutOfOrderAdjudicator:
    """State-less class facade over :func:`adjudicate_stream` for callers that prefer
    an object-oriented policy handle (the policy ruling is injected at construction)."""

    def __init__(self, policy: AdjudicationPolicyConfig | None = None) -> None:
        self.policy = policy or AdjudicationPolicyConfig()

    def adjudicate(
        self,
        records: tuple[ValidatedStreamRecord, ...],
        *,
        depot_id: str = "",
        watermarks: Mapping[str, SkuWatermarkView] | None = None,
        applied_events: Mapping[str, AppliedEventView] | None = None,
    ) -> AdjudicationOutcome:
        return adjudicate_stream(
            records,
            depot_id=depot_id,
            policy=self.policy,
            watermarks=watermarks,
            applied_events=applied_events,
        )

    def descriptor(self) -> dict[str, Any]:
        return policy_descriptor(self.policy)
