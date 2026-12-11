"""Contracts for durable segmented delivery batches and restart resume."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Sequence


@dataclass(slots=True)
class SegmentSubmission:
    """One ordered segment of a logical multi-slope delivery batch."""

    batch_id: str | None
    segment_index: int
    telemetry: Sequence[dict[str, Any]]
    segment_total: int | None = None
    batch_span: int = 3
    policy_gen: str | None = None
    idem_key: str | None = None
    note: str | None = None
    expected_slopes: int | None = None
    deadline_ts: int | None = None
    auto_finalize: bool = True


@dataclass(slots=True)
class DeliveryResumeReport:
    """Summary returned when a persisted batch is recovered after a restart."""

    batch_id: str
    policy_gen: str
    status: str
    received_segments: int
    segment_total: int
    resumed: bool
    ranking_tags: list[str] = field(default_factory=list)
    epoch_seq: int | None = None
