"""Contracts for resort snowmaking policy generations, weight snapshots, and rollbacks."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


class OptimisticVersionMismatch(RuntimeError):
    """Signaled when concurrent snapshot or policy writes collide on epoch sequence."""


class DeliveryConflict(ValueError):
    """Raised when a re-delivered segment index carries different payload or policy pin."""


@dataclass(slots=True)
class PolicyGeneration:
    """Versioned nozzle optimization generation persisted in resort_store."""

    policy_gen: str
    gen_seq: int
    window_end_ts: int
    coeffs_map: dict[str, float]
    settings_map: dict[str, object]
    active_flag: bool = True


@dataclass(slots=True)
class WeightSnapshot:
    """Persisted fixed-point tick weights and gradient step state for a policy generation."""

    snap_key: str
    policy_gen: str
    epoch_seq: int
    sample_total: int
    coeff_ticks: dict[str, int]
    coeff_floats: dict[str, float]
    state_label: str = "ACTIVE"


@dataclass(slots=True)
class ReplayReceipt:
    """Idempotency ledger item preventing duplicate gradient step replay."""

    idem_key: str
    snap_key: str
    policy_gen: str
    stream_hash: str
    was_cached: bool = False


@dataclass(slots=True)
class FrozenZoneAlert:
    """Recorded freeze-clogged ski zone alert with preserved marginal wet-bulb tags."""

    piste_zone: str
    policy_gen: str
    alert_tag: str
    avg_freeze_risk: float
    gun_total: int
    shielded_guns: list[str] = field(default_factory=list)


@dataclass(slots=True)
class RollbackRecord:
    """Audit entry capturing an optimistic-lock rollback to a clean prior epoch."""

    rollback_id: str
    policy_gen: str
    from_epoch: int
    to_epoch: int
    reason_note: str


@dataclass(slots=True)
class DeliveryBatchRecord:
    """Durable logical delivery batch assembled from an ordered sequence of segments."""

    batch_id: str
    policy_gen: str
    batch_span: int
    segment_total: int
    received_segments: int
    received_items: int
    status: str  # RECEIVING | COMPLETE | FINALIZED
    created_ts: int
    updated_ts: int
    stream_hash: str | None = None
    final_snap_key: str | None = None
    epoch_seq: int | None = None
    publish_decision_id: str | None = None
    result_blob: str | None = None
    meta: dict[str, Any] = field(default_factory=dict)


@dataclass(slots=True)
class DeliverySegmentRecord:
    """One durably received segmented telemetry payload bound to its batch policy pin."""

    segment_key: str
    batch_id: str
    segment_index: int
    policy_gen: str
    segment_hash: str
    item_count: int
    received_ts: int
    items: list[dict[str, Any]] = field(default_factory=list)
    segment_total: int | None = None
    idem_key: str | None = None


@dataclass(slots=True)
class PublishDecisionRecord:
    """Immutable publish/no-publish decision with the evidence basis used by the decider."""

    decision_id: str
    board_key: str
    policy_gen: str
    revision: int
    board_revision: int
    action: str  # PUBLISH | HOLD
    reason_code: str
    rationale: str
    basis: dict[str, Any]
    created_ts: int
    supersedes_decision_id: str | None = None
