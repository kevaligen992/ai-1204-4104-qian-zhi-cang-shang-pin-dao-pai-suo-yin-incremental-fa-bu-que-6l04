"""Compensation for staged segments whose epoch activation conflicted.

A publish gateway writes the immutable segment file and registers it in
``segment_catalog`` *before* the atomic epoch switch.  If activation then fails
(CAS stale version TRAP-26, overlapping window TRAP-25, integrity error), the
staged segment must be rolled back so no orphan segment remains on disk or in
the catalog.

The cleanup is reference-safe: a segment that is already referenced by an
``epoch_history`` row or by the depot active pointer (e.g. a previous attempt
that committed before a crash) is never deleted.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from fresh_index_ledger.core.epoch_db import EpochLedgerStore

from .contracts import OrphanCleanupRecord


def _segment_path_for(store: EpochLedgerStore, depot_id: str, segment_id: str, row_path: str | None) -> Path:
    if row_path:
        return Path(row_path)
    return store.segment_dir / depot_id / f"{segment_id}.json"


def discard_staged_segment(
    store: EpochLedgerStore,
    depot_id: str,
    segment_id: str,
    *,
    reason: str = "epoch_activation_failed",
) -> OrphanCleanupRecord:
    """Delete an unreferenced staged segment's catalog row and snapshot file.

    Returns an :class:`OrphanCleanupRecord` used as receipt evidence.  Idempotent:
    calling it twice for the same segment reports the second call as already gone.
    """
    with store.read_session() as conn:
        row = conn.execute(
            "SELECT segment_path FROM segment_catalog WHERE segment_id = ?",
            (segment_id,),
        ).fetchone()
        history_refs = int(
            conn.execute(
                "SELECT COUNT(*) AS cnt FROM epoch_history WHERE segment_id = ?",
                (segment_id,),
            ).fetchone()["cnt"]
        )
        pointer = conn.execute(
            "SELECT active_segment_id FROM depot_epochs WHERE depot_id = ?",
            (depot_id,),
        ).fetchone()
    active_ref = pointer is not None and str(pointer["active_segment_id"]) == segment_id
    referenced = history_refs > 0 or active_ref

    segment_path = _segment_path_for(store, depot_id, segment_id, str(row["segment_path"]) if row is not None else None)

    if referenced:
        return OrphanCleanupRecord(
            segment_id=segment_id,
            depot_id=depot_id,
            catalog_row_deleted=False,
            file_removed=False,
            segment_path=str(segment_path),
            referenced=True,
            detail=(
                f"Refusing cleanup for {segment_id}: referenced by "
                f"epoch_history={history_refs}, active_pointer={active_ref}; "
                "the segment is part of committed state."
            ),
        )

    catalog_row_deleted = False
    with store.write_transaction() as conn:
        existing = conn.execute(
            "SELECT segment_id FROM segment_catalog WHERE segment_id = ?",
            (segment_id,),
        ).fetchone()
        if existing is not None:
            conn.execute("DELETE FROM segment_catalog WHERE segment_id = ?", (segment_id,))
            catalog_row_deleted = True

    file_removed = False
    path_to_remove: Path | None = segment_path
    try:
        resolved_base = store.segment_dir.resolve()
        resolved_path = segment_path.resolve()
        resolved_path.relative_to(resolved_base)
    except (OSError, ValueError):
        # Path escapes the segment store root (or cannot be resolved): do not unlink.
        path_to_remove = None

    if path_to_remove is not None and path_to_remove.is_file():
        path_to_remove.unlink()
        file_removed = True
        try:
            path_to_remove.parent.rmdir()  # remove empty per-depot directory only
        except OSError:
            pass

    detail = f"Staged segment discarded after {reason}; catalog_deleted={catalog_row_deleted}, file_removed={file_removed}."
    return OrphanCleanupRecord(
        segment_id=segment_id,
        depot_id=depot_id,
        catalog_row_deleted=catalog_row_deleted,
        file_removed=file_removed,
        segment_path=str(segment_path),
        referenced=False,
        detail=detail,
    )


def sweep_unreferenced_segments(store: EpochLedgerStore, depot_id: str | None = None) -> list[dict[str, Any]]:
    """Operational sweep: remove catalog segments with no epoch references.

    Conservative maintenance helper; active/scheduled/history segments (including
    superseded rollback targets) are always retained.
    """
    sql = """
        SELECT c.segment_id, c.depot_id, c.segment_path
        FROM segment_catalog c
        WHERE NOT EXISTS (SELECT 1 FROM epoch_history h WHERE h.segment_id = c.segment_id)
          AND NOT EXISTS (SELECT 1 FROM depot_epochs p WHERE p.active_segment_id = c.segment_id)
    """
    params: tuple[Any, ...] = ()
    if depot_id is not None:
        sql += " AND c.depot_id = ?"
        params = (depot_id,)
    with store.read_session() as conn:
        rows = conn.execute(sql, params).fetchall()

    swept: list[dict[str, Any]] = []
    for row in rows:
        record = discard_staged_segment(
            store,
            str(row["depot_id"]),
            str(row["segment_id"]),
            reason="unreferenced_segment_sweep",
        )
        swept.append(record.to_dict())
    return swept
