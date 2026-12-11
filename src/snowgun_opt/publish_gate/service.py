"""Deterministic publish-timing decider: completeness vs scheduling deadline with audit basis."""

from __future__ import annotations

from snowgun_opt.resort_store.contracts import PolicyGeneration

from .contracts import PublishEvidence, PublishRules, PublishVerdict


class PublishDecider:
    """Decides when a nozzle leaderboard may be published.

    The gate is deliberately pure and deterministic: the same evidence and rules always
    yield the same action/reason. The orchestration layer persists the verdict together
    with the full evidence basis, so every board publication or hold is auditable and a
    later arriving dataset can supersede a prior board as a new revision.
    """

    def __init__(self, rules: PublishRules | None = None) -> None:
        self._rules = rules or PublishRules()

    @classmethod
    def from_generation(cls, generation: PolicyGeneration) -> "PublishDecider":
        return cls(PublishRules.from_settings(generation.settings_map if hasattr(generation, "settings_map") else None))

    @property
    def rules(self) -> PublishRules:
        return self._rules

    def decide(self, evidence: PublishEvidence) -> PublishVerdict:
        coverage = evidence.coverage_ratio()
        deadline_due = evidence.deadline_ts is not None and evidence.now_ts >= evidence.deadline_ts

        # 1) All declared parts/slopes arrived -> publish the complete board immediately.
        if evidence.complete and self._rules.publish_on_complete:
            return PublishVerdict(
                action="PUBLISH",
                reason_code="ALL_PARTS_RECEIVED",
                rationale=(
                    f"全部 {evidence.expected_parts or evidence.received_parts} 个分段/"
                    f"{evidence.expected_slopes or evidence.received_slopes} 条雪道数据已到齐，"
                    "按接收时绑定的策略整批计算后发榜。"
                ),
                coverage_ratio=coverage,
            )

        # 2) A previously published board is contradicted by newly arrived data -> supersede.
        if (
            evidence.prior_published_digest is not None
            and evidence.board_digest
            and evidence.board_digest != evidence.prior_published_digest
        ):
            return PublishVerdict(
                action="PUBLISH",
                reason_code="LATE_DATA_SUPERSEDE",
                rationale=(
                    "先发榜结果被后到数据改变（榜单摘要不一致），发布新版本推翻旧榜，"
                    "旧决策与依据保留在发布决策链中。"
                ),
                coverage_ratio=coverage,
                supersedes_decision_id=evidence.prior_decision_id,
            )

        # 3) Scheduling deadline reached: publish a quorum/partial board rather than miss dispatch.
        if deadline_due:
            if coverage >= self._rules.min_coverage:
                return PublishVerdict(
                    action="PUBLISH",
                    reason_code="DEADLINE_QUORUM",
                    rationale=(
                        f"到达调度截止 {evidence.deadline_ts}，数据覆盖率 {coverage:.2f} "
                        f">= 法定阈值 {self._rules.min_coverage:.2f}，按现有数据先发榜并留存依据，"
                        "后续到齐数据以新版本覆盖。"
                    ),
                    coverage_ratio=coverage,
                )
            if evidence.received_parts > 0 and self._rules.allow_partial_at_deadline:
                return PublishVerdict(
                    action="PUBLISH",
                    reason_code="DEADLINE_PARTIAL",
                    rationale=(
                        f"到达调度截止 {evidence.deadline_ts} 但覆盖率仅 {coverage:.2f} "
                        f"< 阈值 {self._rules.min_coverage:.2f}；为不错过调度先发布已收分段的临时榜，"
                        "并在依据中标记 PARTIAL，后续数据到达后发布替代版本。"
                    ),
                    coverage_ratio=coverage,
                )
            return PublishVerdict(
                action="HOLD",
                reason_code="INSUFFICIENT_COVERAGE",
                rationale=(
                    f"到达调度截止 {evidence.deadline_ts} 但尚无有效分段（覆盖率 {coverage:.2f}），"
                    "继续等待数据，本次不发榜并记录等待依据。"
                ),
                coverage_ratio=coverage,
            )

        # 4) Not complete and deadline not reached -> keep waiting.
        if evidence.deadline_ts is not None:
            return PublishVerdict(
                action="HOLD",
                reason_code="WAITING_FOR_DEADLINE",
                rationale=(
                    f"数据未齐（{evidence.received_parts}/{evidence.expected_parts or '?'} 分段，"
                    f"覆盖率 {coverage:.2f}）且未到调度截止 {evidence.deadline_ts}，继续等待。"
                ),
                coverage_ratio=coverage,
            )
        return PublishVerdict(
            action="HOLD",
            reason_code="WAITING_FOR_PARTS",
            rationale=(
                f"数据未齐（{evidence.received_parts}/{evidence.expected_parts or '?'} 分段，"
                f"覆盖率 {coverage:.2f}）且未提供调度截止时间，系统暂不发榜。"
            ),
            coverage_ratio=coverage,
        )
