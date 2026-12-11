"""Durable segmented-delivery coordinator facade over :class:`SnowgunOptimizationEngine`.

The engine itself owns the SQLite ledger and the pinned-policy batch computation; this
module provides the named delivery entry point used by the HTTP layer and by restart
recovery scripts, keeping the seven-module DAG style of the rest of the codebase.
"""

from __future__ import annotations

from typing import Any, Sequence

from snowgun_opt.pipeline import SnowgunOptimizationEngine

from .contracts import SegmentSubmission


class DeliveryCoordinator:
    """Receive ordered segments durably, survive restart, and finalize batch-invariant results."""

    def __init__(self, engine: SnowgunOptimizationEngine) -> None:
        self._engine = engine

    @property
    def engine(self) -> SnowgunOptimizationEngine:
        return self._engine

    def submit(self, submission: SegmentSubmission) -> dict[str, Any]:
        return self._engine.submit_delivery_segment(
            batch_id=submission.batch_id,
            segment_index=submission.segment_index,
            telemetry=submission.telemetry,
            segment_total=submission.segment_total,
            batch_span=submission.batch_span,
            policy_gen=submission.policy_gen,
            idem_key=submission.idem_key,
            note=submission.note,
            expected_slopes=submission.expected_slopes,
            deadline_ts=submission.deadline_ts,
            auto_finalize=submission.auto_finalize,
        )

    def submit_segment(
        self,
        batch_id: str | None,
        segment_index: int,
        telemetry: Sequence[dict[str, Any]],
        **kwargs: Any,
    ) -> dict[str, Any]:
        return self._engine.submit_delivery_segment(
            batch_id=batch_id, segment_index=segment_index, telemetry=list(telemetry), **kwargs
        )

    def finalize(self, batch_id: str, force: bool = True) -> dict[str, Any]:
        return self._engine.finalize_delivery_batch(batch_id, force=force)

    def resume(self, batch_id: str) -> dict[str, Any]:
        return self._engine.resume_delivery_batch(batch_id)

    def status(self, batch_id: str, include_items: bool = False) -> dict[str, Any]:
        return self._engine.get_delivery_batch(batch_id, include_items=include_items)

    def resumable(self) -> list[dict[str, Any]]:
        return self._engine.list_resumable_batches()
