"""Contracts for the leaderboard publish-timing gate and its audit evidence."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(slots=True)
class PublishRules:
    """Configurable trade-off between waiting for completeness and hitting the schedule."""

    min_coverage: float = 0.60
    publish_on_complete: bool = True
    allow_partial_at_deadline: bool = True

    @classmethod
    def from_settings(cls, settings: dict[str, Any] | None) -> "PublishRules":
        cfg = (settings or {}).get("publish_rules", {})
        if not isinstance(cfg, dict):
            cfg = {}
        return cls(
            min_coverage=float(cfg.get("min_coverage", 0.60)),
            publish_on_complete=bool(cfg.get("publish_on_complete", True)),
            allow_partial_at_deadline=bool(cfg.get("allow_partial_at_deadline", True)),
        )


@dataclass(slots=True)
class PublishEvidence:
    """Facts about one board evaluation; every field is persisted as the decision basis."""

    board_key: str
    policy_gen: str
    now_ts: int
    expected_parts: int = 0
    received_parts: int = 0
    expected_slopes: int = 0
    received_slopes: int = 0
    complete: bool = False
    deadline_ts: int | None = None
    board_digest: str = ""
    leader_tags: list[str] = field(default_factory=list)
    top_configs: list[dict[str, Any]] = field(default_factory=list)
    prior_published_digest: str | None = None
    prior_decision_id: str | None = None
    batch_id: str | None = None
    extra: dict[str, Any] = field(default_factory=dict)

    def coverage_ratio(self) -> float:
        """Coverage of the most specific declared completion denominator."""
        if self.expected_parts > 0:
            return min(1.0, self.received_parts / self.expected_parts)
        if self.expected_slopes > 0:
            return min(1.0, self.received_slopes / self.expected_slopes)
        return 1.0 if self.complete else 0.0

    def to_basis(self) -> dict[str, Any]:
        return {
            "board_key": self.board_key,
            "policy_gen": self.policy_gen,
            "now_ts": self.now_ts,
            "deadline_ts": self.deadline_ts,
            "expected_parts": self.expected_parts,
            "received_parts": self.received_parts,
            "expected_slopes": self.expected_slopes,
            "received_slopes": self.received_slopes,
            "coverage_ratio": round(self.coverage_ratio(), 6),
            "complete": self.complete,
            "board_digest": self.board_digest,
            "leader_tags": list(self.leader_tags),
            "top_configs": list(self.top_configs),
            "prior_published_digest": self.prior_published_digest,
            "prior_decision_id": self.prior_decision_id,
            "batch_id": self.batch_id,
            **self.extra,
        }


@dataclass(slots=True)
class PublishVerdict:
    """Deterministic gate decision plus human-readable rationale (the audit reason)."""

    action: str  # PUBLISH | HOLD
    reason_code: str
    rationale: str
    coverage_ratio: float
    supersedes_decision_id: str | None = None
