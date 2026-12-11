"""Top-level snowgun optimization orchestration connecting store, intake, scaling, reduction, guard.

Concurrency model
-----------------
Every policy generation owns a ``_PolicyRuntime`` with its own gradient accumulator and a
re-entrant lock. A rank request pins the generation that was active (or explicitly named)
at receipt time; the whole compute-and-commit critical section runs under that runtime's
lock, so concurrent slope submissions on the same generation serialize into a linearizable
epoch sequence while different generations never touch each other's weights or rankings.

Segmented delivery
------------------
A logical batch may arrive as ordered segments. Each segment is persisted idempotently in
SQLite before any computation; a process restart therefore loses no received progress.
Finalization reassembles the persisted segments in index order and runs the same batch
pipeline once under the pinned generation, which is bit-identical to a single whole-batch
run under the same policy (the five-mode associativity invariant). Finalization commits the
snapshot, batch state, and publish decision in one SQLite transaction and is itself
idempotent via a deterministic finalization idem key.
"""

from __future__ import annotations

import hashlib
import json
import threading
import time
import uuid
from dataclasses import asdict
from pathlib import Path
from typing import Any, Sequence

from snowgun_opt.config_reconcile import ConfigReconciler
from snowgun_opt.ice_guard import IceGuardScreen
from snowgun_opt.nozzle_reduce import FixedPointNozzleReducer
from snowgun_opt.publish_gate import PublishDecider, PublishEvidence, PublishRules
from snowgun_opt.resort_store import (
    DeliveryConflict,
    OptimisticVersionMismatch,
    PolicyGeneration,
    PublishDecisionRecord,
    ReplayReceipt,
    ResortStateStore,
)
from snowgun_opt.slope_intake import SlopeTelemetryIntake
from snowgun_opt.spray_accum import SprayGradientAccumulator
from snowgun_opt.wetbulb_scale import WetbulbFeatureScaler


def _assets_root() -> Path:
    return Path(__file__).resolve().parents[2] / "data"


def _board_digest(entries: Sequence[dict[str, Any]]) -> str:
    """Stable digest of an ordered board using integer ticks when available."""
    payload = [
        [
            e.get("rank") or e.get("final_rank"),
            e.get("gun_tag"),
            e.get("piste_zone"),
            e.get("effective_ticks", e.get("raw_score_ticks", e.get("effective_score"))),
            e.get("tag_status"),
        ]
        for e in entries
    ]
    encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def decision_to_dict(decision: PublishDecisionRecord) -> dict[str, Any]:
    return {
        "decision_id": decision.decision_id,
        "board_key": decision.board_key,
        "policy_gen": decision.policy_gen,
        "revision": decision.revision,
        "board_revision": decision.board_revision,
        "action": decision.action,
        "reason_code": decision.reason_code,
        "rationale": decision.rationale,
        "basis": decision.basis,
        "created_ts": decision.created_ts,
        "supersedes_decision_id": decision.supersedes_decision_id,
    }


class _PolicyRuntime:
    """Per-generation accumulator plus the lock that guards its read-compute-commit section."""

    __slots__ = ("policy_gen", "accum", "lock")

    def __init__(self, policy_gen: str, accum: SprayGradientAccumulator) -> None:
        self.policy_gen = policy_gen
        self.accum = accum
        self.lock = threading.RLock()


class SnowgunOptimizationEngine:
    """Orchestrates versioned fixed-point snowgun ranking, gradient steps, and rollback recovery."""

    def __init__(
        self,
        store_path: str | Path = ":memory:",
        policy_file: str | Path | None = None,
    ) -> None:
        self._store = ResortStateStore(store_path)
        self._policy_file = Path(policy_file) if policy_file else _assets_root() / "snowgun_policy.json"
        self._active_gen: PolicyGeneration = self._seed_generations()
        self._runtimes: dict[str, _PolicyRuntime] = {}
        self._runtimes_guard = threading.Lock()
        # Hydrate every catalog generation from its latest committed snapshot. After a
        # restart this restores epoch/weights instead of reverting to policy-file defaults.
        for gen in self._store.list_policies():
            self._runtime_for(gen)
        self._accum = self._runtime_for(self._active_gen).accum

    def _seed_generations(self) -> PolicyGeneration:
        cfg = json.loads(self._policy_file.read_text(encoding="utf-8"))
        default_name = str(cfg["default_gen"])
        selected: PolicyGeneration | None = None
        for gen_name, spec in sorted(cfg["generations"].items()):
            found = self._store.load_policy(gen_name)
            if found is None:
                found = self._store.upsert_policy(
                    policy_gen=gen_name,
                    window_end_ts=int(spec["window_end_ts"]),
                    coeffs_map=dict(spec["initial_coeffs"]),
                    settings_map=dict(spec),
                    make_active=(gen_name == default_name),
                )
            if gen_name == default_name:
                selected = found
        if selected is None:
            raise RuntimeError(f"Missing default policy generation '{default_name}'")
        return selected

    @property
    def store(self) -> ResortStateStore:
        return self._store

    @property
    def active_generation(self) -> PolicyGeneration:
        return self._active_gen

    @property
    def accumulator(self) -> SprayGradientAccumulator:
        """Accumulator of the currently active generation (kept for diagnostics/CLI replay)."""
        return self._accum

    def shutdown(self) -> None:
        self._store.shutdown()

    def load_fixture_telemetry(self, fixture_path: str | Path | None = None) -> list[dict[str, Any]]:
        src = Path(fixture_path) if fixture_path else _assets_root() / "snowgun_batches.json"
        doc = json.loads(src.read_text(encoding="utf-8"))
        return list(doc.get("telemetry", []))

    # ------------------------------------------------------------------
    # Generation pinning and per-generation runtime registry
    # ------------------------------------------------------------------

    def _resolve_generation(self, policy_gen: str | None) -> PolicyGeneration:
        """Resolve the policy pinned at request receipt; None means current active gen."""
        if policy_gen is None:
            return self._active_gen
        name = str(policy_gen)
        found = self._store.load_policy(name)
        if found is None:
            raise KeyError(f"Policy generation not found: {name}")
        return found

    def _runtime_for(self, gen: PolicyGeneration) -> _PolicyRuntime:
        with self._runtimes_guard:
            runtime = self._runtimes.get(gen.policy_gen)
            if runtime is None:
                snap = self._store.current_snapshot(gen.policy_gen)
                if snap is not None:
                    accum = SprayGradientAccumulator.from_generation(gen, epoch_seq=snap.epoch_seq)
                    accum.load_snapshot(snap)
                else:
                    accum = SprayGradientAccumulator.from_generation(gen)
                runtime = _PolicyRuntime(gen.policy_gen, accum)
                self._runtimes[gen.policy_gen] = runtime
            return runtime

    def activate_generation(self, policy_gen: str) -> dict[str, Any]:
        """Switch active policy generation and bind the active accumulator to its durable state."""
        target = self._store.load_policy(policy_gen)
        if target is None:
            raise KeyError(f"Policy generation not found: {policy_gen}")
        runtime = self._runtime_for(target)
        with runtime.lock:
            latest_snap = self._store.current_snapshot(target.policy_gen)
            if latest_snap is not None:
                runtime.accum.load_snapshot(latest_snap)
            else:
                runtime.accum.transition_generation(
                    next_gen=target.policy_gen,
                    next_coeffs=target.coeffs_map,
                    learn_step=float(target.settings_map.get("learn_step", 0.05)),
                    decay_lambda=float(target.settings_map.get("decay_lambda", 0.01)),
                    epoch_seq=0,
                )
        # Switching the global pointer never mutates another generation's runtime, so
        # in-flight or already-received batches pinned to the old gen stay isolated.
        self._active_gen = target
        self._accum = runtime.accum
        return {
            "policy_gen": target.policy_gen,
            "epoch_seq": self._accum.epoch_seq,
            "coeffs": self._accum.state_view().to_float_dict(),
        }

    # ------------------------------------------------------------------
    # Shared batch pipeline
    # ------------------------------------------------------------------

    def _prepare_optimization(
        self,
        gen: PolicyGeneration,
        accum: SprayGradientAccumulator,
        telemetry_items: Sequence[dict[str, Any]],
        batch_span: int,
        idem_key: str | None,
    ) -> dict[str, Any]:
        """Run M1..M7 for one logical batch and advance the pinned accumulator one epoch."""
        intake = SlopeTelemetryIntake.from_generation(gen)
        scaler = WetbulbFeatureScaler.from_generation(gen)
        reducer = FixedPointNozzleReducer.from_ticks(gen.policy_gen, accum.state_view().coeff_ticks)
        guard = IceGuardScreen.from_generation(gen)
        reconciler = ConfigReconciler(gen)

        chunks = intake.split_chunks(telemetry_items, batch_span=batch_span, tag_prefix="opt")
        whole = intake.normalize_stream(telemetry_items, chunk_label="hash-view")
        stream_hash = intake.stream_digest(whole)
        key = idem_key or f"{gen.policy_gen}:{stream_hash[:16]}"

        moments = scaler.fit_stream_moments(chunks)
        scaled_batches = [scaler.scale_chunk(ch, moments) for ch in chunks]
        reduced = reducer.reduce_stream(scaled_batches)
        guarded = guard.screen_reduction(reduced, accum.state_view())

        accum.reset_buffer()
        accum.ingest_batches(scaled_batches, zone_scales=guarded.zone_scales)
        step = accum.apply_decay_step()
        # Unique suffix prevents PK collisions when the same canonical stream is replayed
        # after a restart/rewind while the deterministic epoch/hash prefix stays readable.
        snap_key = f"snap-{gen.policy_gen}-ep{step.new_epoch}-{stream_hash[:8]}-{uuid.uuid4().hex[:8]}"
        snap = accum.export_snapshot(snap_key, sample_total=reduced.active_total)

        return {
            "key": key,
            "stream_hash": stream_hash,
            "snap_key": snap_key,
            "snap": snap,
            "reduced": reduced,
            "guarded": guarded,
            "reconciler": reconciler,
            "reconciliation": reconciler.reconcile_guard_step(reduced, guarded),
            "step": step,
        }

    @staticmethod
    def _rank_payload(
        gen: PolicyGeneration,
        receipt: ReplayReceipt,
        prepared: dict[str, Any],
        committed_floats: dict[str, float],
    ) -> dict[str, Any]:
        guarded = prepared["guarded"]
        return {
            "policy_gen": gen.policy_gen,
            "idem_key": receipt.idem_key,
            "snap_key": receipt.snap_key,
            "was_cached": receipt.was_cached,
            "active_guns": prepared["reduced"].active_total,
            "idle_skipped": prepared["reduced"].idle_skipped,
            "mean_score": round(prepared["reduced"].mean_score_float, 8),
            "marginal_shielded": guarded.marginal_shielded_total,
            "updated_coeffs": {k: round(v, 8) for k, v in committed_floats.items()},
            "reconciliation": asdict(prepared["reconciliation"]),
            "top_configs": [
                {
                    "rank": item.final_rank,
                    "gun_tag": item.gun_tag,
                    "piste_zone": item.piste_zone,
                    "effective_score": round(item.effective_score, 8),
                    "effective_ticks": item.effective_ticks,
                    "raw_score_ticks": item.raw_score_ticks,
                    "scale_used": item.scale_used,
                    "tag_status": item.tag_status,
                    "wetbulb_c": item.raw_wetbulb_c,
                }
                for item in guarded.ranked_configs
            ],
        }

    def optimize_stream(
        self,
        telemetry_items: Sequence[dict[str, Any]],
        batch_span: int = 3,
        idem_key: str | None = None,
        expected_epoch: int | None = None,
        policy_gen: str | None = None,
    ) -> dict[str, Any]:
        """Run full M1..M7 fixed-point nozzle optimization and commit idempotent snapshot.

        ``policy_gen`` pins the generation for this request at receipt time; when omitted
        the engine's current active generation is used. Concurrent callers on the same
        generation are serialized by the per-runtime lock without sharing mutable buffers.
        """
        gen = self._resolve_generation(policy_gen)
        runtime = self._runtime_for(gen)
        with runtime.lock:
            prior_snap = self._store.current_snapshot(gen.policy_gen)
            if prior_snap is not None and runtime.accum.epoch_seq != prior_snap.epoch_seq:
                runtime.accum.load_snapshot(prior_snap)

            prepared = self._prepare_optimization(
                gen, runtime.accum, telemetry_items, batch_span, idem_key
            )
            try:
                receipt = self._store.save_snapshot(
                    idem_key=prepared["key"],
                    snap=prepared["snap"],
                    stream_hash=prepared["stream_hash"],
                    expected_epoch=expected_epoch,
                )
            except OptimisticVersionMismatch:
                # Roll back in-memory accumulator to last committed snapshot so dirty weights never leak
                if prior_snap is not None:
                    runtime.accum.load_snapshot(prior_snap)
                else:
                    runtime.accum.transition_generation(
                        gen.policy_gen,
                        gen.coeffs_map,
                        learn_step=float(gen.settings_map.get("learn_step", 0.05)),
                        decay_lambda=float(gen.settings_map.get("decay_lambda", 0.01)),
                        epoch_seq=0,
                    )
                raise

            if receipt.was_cached and prior_snap is not None:
                runtime.accum.load_snapshot(prior_snap)
                committed_floats = prior_snap.coeff_floats
            else:
                for alert in prepared["guarded"].alerts:
                    self._store.record_frozen_zone(alert)
                committed_floats = prepared["step"].updated_floats

            return self._rank_payload(gen, receipt, prepared, committed_floats)

    def rollback_epoch(self, target_epoch: int, reason_note: str = "operator_rewind") -> dict[str, Any]:
        """Rewind committed snapshots to target_epoch and cleanly synchronize memory state."""
        gen = self._active_gen
        runtime = self._runtime_for(gen)
        with runtime.lock:
            restored, rb_rec = self._store.rewind_epoch(gen.policy_gen, target_epoch, reason_note)
            if restored is not None:
                runtime.accum.load_snapshot(restored)
            else:
                runtime.accum.transition_generation(
                    gen.policy_gen,
                    gen.coeffs_map,
                    learn_step=float(gen.settings_map.get("learn_step", 0.05)),
                    decay_lambda=float(gen.settings_map.get("decay_lambda", 0.01)),
                    epoch_seq=0,
                )
        return {
            "rollback_id": rb_rec.rollback_id,
            "from_epoch": rb_rec.from_epoch,
            "to_epoch": rb_rec.to_epoch,
            "active_epoch": runtime.accum.epoch_seq,
            "buffered_guns": runtime.accum.buffered_guns,
            "coeffs": runtime.accum.state_view().to_float_dict(),
        }

    # ------------------------------------------------------------------
    # Durable segmented delivery: receive -> (restart) -> resume/finalize
    # ------------------------------------------------------------------

    def submit_delivery_segment(
        self,
        *,
        batch_id: str | None = None,
        segment_index: int = 0,
        telemetry: Sequence[dict[str, Any]] | None = None,
        segment_total: int | None = None,
        batch_span: int = 3,
        policy_gen: str | None = None,
        idem_key: str | None = None,
        note: str | None = None,
        expected_slopes: int | None = None,
        deadline_ts: int | None = None,
        auto_finalize: bool = True,
    ) -> dict[str, Any]:
        """Persist one ordered segment of a logical delivery batch.

        The batch policy is pinned on the first segment and every later segment (even after
        an active-policy switch or process restart) is computed under that pin. When the
        declared total is reached and ``auto_finalize`` is set, the whole batch is finalized
        immediately and the full ranking/weight result plus publish decision are returned.
        """
        if telemetry is None:
            telemetry = self.load_fixture_telemetry()
        if not isinstance(telemetry, (list, tuple)):
            raise ValueError("telemetry field must be a list")
        items = list(telemetry)
        idx = int(segment_index)
        if idx < 0:
            raise ValueError("segment_index must be >= 0")
        span = int(batch_span)
        if span < 1:
            raise ValueError("batch_span must be >= 1")

        requested_gen = self._resolve_generation(policy_gen)
        now = int(time.time())

        if batch_id:
            batch = self._store.get_delivery_batch(str(batch_id))
            if batch is None:
                meta: dict[str, Any] = {}
                if note:
                    meta["note"] = note
                if expected_slopes is not None:
                    meta["expected_slopes"] = int(expected_slopes)
                if deadline_ts is not None:
                    meta["deadline_ts"] = int(deadline_ts)
                self._store.upsert_delivery_batch(
                    str(batch_id), requested_gen.policy_gen, span,
                    segment_total=segment_total or 0, now_ts=now, meta=meta or None,
                )
                batch = self._store.get_delivery_batch(str(batch_id))
            elif policy_gen is not None and policy_gen != batch.policy_gen:
                raise DeliveryConflict(
                    f"Segment policy '{policy_gen}' violates batch '{batch.batch_id}' pin "
                    f"'{batch.policy_gen}'"
                )
            pinned_gen = self._resolve_generation(batch.policy_gen)
            if expected_slopes is not None or deadline_ts is not None or note:
                meta = dict(batch.meta or {})
                if expected_slopes is not None:
                    meta["expected_slopes"] = int(expected_slopes)
                if deadline_ts is not None:
                    meta["deadline_ts"] = int(deadline_ts)
                if note:
                    meta["note"] = note
                self._store.upsert_delivery_batch(
                    batch.batch_id, batch.policy_gen, batch.batch_span,
                    segment_total=batch.segment_total, now_ts=now, meta=meta,
                )
        else:
            batch_id = f"dlv-{requested_gen.policy_gen}-{uuid.uuid4().hex[:12]}"
            meta = {}
            if note:
                meta["note"] = note
            if expected_slopes is not None:
                meta["expected_slopes"] = int(expected_slopes)
            if deadline_ts is not None:
                meta["deadline_ts"] = int(deadline_ts)
            self._store.upsert_delivery_batch(
                batch_id, requested_gen.policy_gen, span,
                segment_total=segment_total or 0, now_ts=now, meta=meta or None,
            )
            batch = self._store.get_delivery_batch(batch_id)
            pinned_gen = requested_gen

        assert batch is not None
        _seg, created, batch = self._store.put_delivery_segment(
            batch.batch_id,
            idx,
            pinned_gen.policy_gen,
            items,
            segment_total=segment_total,
            idem_key=idem_key,
            now_ts=now,
        )

        receipt = {
            "mode": "segment",
            "accepted": True,
            "segment_created": created,
            "batch_id": batch.batch_id,
            "segment_key": f"{batch.batch_id}#{idx}",
            "segment_index": idx,
            "policy_gen": batch.policy_gen,
            "batch_span": batch.batch_span,
            "status": batch.status,
            "received_segments": batch.received_segments,
            "segment_total": batch.segment_total,
            "received_items": batch.received_items,
            "complete": batch.status == "COMPLETE",
        }

        if batch.status == "COMPLETE" and auto_finalize:
            final = self.finalize_delivery_batch(batch.batch_id)
            final["segment_receipt"] = receipt
            return final
        return receipt

    def _assemble_batch_items(self, batch_id: str) -> tuple[Any, list[dict[str, Any]]]:
        batch = self._store.get_delivery_batch(batch_id)
        if batch is None:
            raise KeyError(f"Delivery batch not found: {batch_id}")
        segments = self._store.list_delivery_segments(batch_id)
        items: list[dict[str, Any]] = []
        for seg in segments:
            items.extend(seg.items)
        return batch, items

    def finalize_delivery_batch(self, batch_id: str, force: bool = False) -> dict[str, Any]:
        """Reassemble all persisted segments and produce the same result as one whole batch.

        Safe to call after a restart: segment rows and the committed final envelope are in
        SQLite. The deterministic finalization idem key makes a repeated resume a no-op
        replay that returns the stored ranking/weights instead of taking another epoch step.
        """
        batch = self._store.get_delivery_batch(str(batch_id))
        if batch is None:
            raise KeyError(f"Delivery batch not found: {batch_id}")
        if batch.result_blob:
            payload = json.loads(batch.result_blob)
            payload["resumed"] = True
            return payload

        segments = self._store.list_delivery_segments(batch.batch_id)
        if not segments:
            raise ValueError(f"Delivery batch '{batch_id}' has no received segments")
        if not force and batch.status != "COMPLETE":
            raise ValueError(
                f"Batch '{batch_id}' is not complete (status={batch.status}); "
                "pass force=True or declare segment_total reached"
            )

        items: list[dict[str, Any]] = []
        for seg in segments:
            items.extend(seg.items)

        gen = self._resolve_generation(batch.policy_gen)
        runtime = self._runtime_for(gen)
        final_idem = f"delivery-finalize:{batch.batch_id}"
        with runtime.lock:
            fresh = self._store.get_delivery_batch(batch.batch_id)
            if fresh is not None and fresh.result_blob:
                payload = json.loads(fresh.result_blob)
                payload["resumed"] = True
                return payload

            prior_snap = self._store.current_snapshot(gen.policy_gen)
            if prior_snap is not None and runtime.accum.epoch_seq != prior_snap.epoch_seq:
                runtime.accum.load_snapshot(prior_snap)

            prepared = self._prepare_optimization(
                gen, runtime.accum, items, batch.batch_span, final_idem
            )

            board_entries = [
                {
                    "rank": entry.final_rank,
                    "gun_tag": entry.gun_tag,
                    "piste_zone": entry.piste_zone,
                    "effective_score": round(entry.effective_score, 8),
                    "effective_ticks": entry.effective_ticks,
                    "raw_score_ticks": entry.raw_score_ticks,
                    "scale_used": entry.scale_used,
                    "tag_status": entry.tag_status,
                    "wetbulb_c": entry.raw_wetbulb_c,
                }
                for entry in prepared["guarded"].ranked_configs
            ]
            board_digest = _board_digest(board_entries)
            prior_published = self._store.latest_published_decision(batch.batch_id)
            received_slopes = len({
                str(it.get("piste_zone") or "").strip()
                for it in items
                if str(it.get("piste_zone") or "").strip()
            })
            evidence = PublishEvidence(
                board_key=batch.batch_id,
                policy_gen=gen.policy_gen,
                now_ts=int(time.time()),
                expected_parts=batch.segment_total or batch.received_segments,
                received_parts=batch.received_segments,
                expected_slopes=int((batch.meta or {}).get("expected_slopes", 0) or 0),
                received_slopes=received_slopes,
                complete=True,
                deadline_ts=(batch.meta or {}).get("deadline_ts"),
                board_digest=board_digest,
                leader_tags=[e["gun_tag"] for e in board_entries],
                top_configs=board_entries,
                prior_published_digest=(prior_published.basis.get("board_digest") if prior_published else None),
                prior_decision_id=prior_published.decision_id if prior_published else None,
                batch_id=batch.batch_id,
            )
            verdict = PublishDecider.from_generation(gen).decide(evidence)
            basis = evidence.to_basis()

            tentative_receipt = ReplayReceipt(
                final_idem, prepared["snap"].snap_key, gen.policy_gen,
                prepared["stream_hash"], was_cached=False,
            )
            payload = self._rank_payload(
                gen, tentative_receipt, prepared, prepared["step"].updated_floats
            )
            delivery_block = {
                "batch_id": batch.batch_id,
                "status": "FINALIZED",
                "policy_gen": gen.policy_gen,
                "batch_span": batch.batch_span,
                "segment_total": batch.segment_total,
                "received_segments": batch.received_segments,
                "received_items": batch.received_items,
                "segment_count": len(segments),
                "assembled_items": len(items),
                "resumed": False,
            }
            payload["delivery"] = delivery_block
            payload["publish"] = {
                "action": verdict.action,
                "reason_code": verdict.reason_code,
                "rationale": verdict.rationale,
                "coverage_ratio": verdict.coverage_ratio,
                "basis": basis,
                "decision_id": None,
            }
            envelope_blob = json.dumps(payload, ensure_ascii=False)

            decision_spec = {
                "board_key": batch.batch_id,
                "policy_gen": gen.policy_gen,
                "action": verdict.action,
                "reason_code": verdict.reason_code,
                "rationale": verdict.rationale,
                "basis": basis,
                "batch_id": batch.batch_id,
                "supersedes_decision_id": verdict.supersedes_decision_id,
            }
            try:
                receipt, committed_batch, decision, committed = self._store.commit_delivery_finalization(
                    batch_id=batch.batch_id,
                    snap=prepared["snap"],
                    idem_key=final_idem,
                    stream_hash=prepared["stream_hash"],
                    result_blob=envelope_blob,
                    decision=decision_spec,
                )
            except OptimisticVersionMismatch:
                if prior_snap is not None:
                    runtime.accum.load_snapshot(prior_snap)
                else:
                    runtime.accum.transition_generation(
                        gen.policy_gen, gen.coeffs_map,
                        learn_step=float(gen.settings_map.get("learn_step", 0.05)),
                        decay_lambda=float(gen.settings_map.get("decay_lambda", 0.01)),
                        epoch_seq=0,
                    )
                raise

            if not committed:
                stored = self._store.get_delivery_batch(batch.batch_id)
                if stored is not None and stored.result_blob:
                    resumed_payload = json.loads(stored.result_blob)
                    resumed_payload["resumed"] = True
                    return resumed_payload

            for alert in prepared["guarded"].alerts:
                self._store.record_frozen_zone(alert)

            if decision is not None:
                payload["publish"] = decision_to_dict(decision)
            if committed_batch is not None:
                payload["delivery"]["status"] = committed_batch.status
            payload["idem_key"] = receipt.idem_key
            payload["snap_key"] = receipt.snap_key
            payload["was_cached"] = receipt.was_cached
            self._store.update_delivery_result_blob(
                batch.batch_id, json.dumps(payload, ensure_ascii=False)
            )
            return payload

    def resume_delivery_batch(self, batch_id: str) -> dict[str, Any]:
        """Restart entry point: recover a persisted batch and finalize it with all segments."""
        return self.finalize_delivery_batch(batch_id, force=True)

    def get_delivery_batch(self, batch_id: str, include_items: bool = False) -> dict[str, Any]:
        batch = self._store.get_delivery_batch(str(batch_id))
        if batch is None:
            raise KeyError(f"Delivery batch not found: {batch_id}")
        segments = self._store.list_delivery_segments(batch.batch_id)
        data = asdict(batch)
        data.pop("result_blob", None)
        data["segments"] = [
            {
                "segment_key": s.segment_key,
                "segment_index": s.segment_index,
                "segment_total": s.segment_total,
                "policy_gen": s.policy_gen,
                "segment_hash": s.segment_hash,
                "item_count": s.item_count,
                "received_ts": s.received_ts,
                "idem_key": s.idem_key,
                "items": s.items if include_items else None,
            }
            for s in segments
        ]
        if batch.result_blob:
            data["result"] = json.loads(batch.result_blob)
        data["decisions"] = [
            decision_to_dict(d) for d in self._store.list_publish_decisions(batch_id=batch.batch_id)
        ]
        return data

    def list_resumable_batches(self) -> list[dict[str, Any]]:
        return [
            {
                "batch_id": b.batch_id,
                "policy_gen": b.policy_gen,
                "status": b.status,
                "received_segments": b.received_segments,
                "segment_total": b.segment_total,
                "received_items": b.received_items,
                "updated_ts": b.updated_ts,
            }
            for b in self._store.list_delivery_batches()
            if b.status != "FINALIZED" and b.received_segments > 0
        ]

    # Concise aliases for the segmented-delivery / publish surface.
    submit_batch_segment = submit_delivery_segment
    add_batch_segment = submit_delivery_segment
    receive_segment = submit_delivery_segment

    def finalize_batch(self, batch_id: str, force: bool = True) -> dict[str, Any]:
        """Alias for :meth:`finalize_delivery_batch` with explicit completion declared."""
        return self.finalize_delivery_batch(batch_id, force=force)

    resume_batch = resume_delivery_batch

    def publish_leaderboard(self, **kwargs: Any) -> dict[str, Any]:
        """Alias for :meth:`decide_publish` (system-driven publish timing decision)."""
        return self.decide_publish(**kwargs)

    def get_publish_decisions(
        self, board_key: str | None = None, batch_id: str | None = None
    ) -> list[dict[str, Any]]:
        return self.list_publish_decisions(board_key=board_key, batch_id=batch_id)

    # ------------------------------------------------------------------
    # Publish timing gate and audit trail
    # ------------------------------------------------------------------

    def _score_board_readonly(
        self,
        gen: PolicyGeneration,
        coeff_ticks: dict[str, int],
        items: Sequence[dict[str, Any]],
        batch_span: int,
    ) -> tuple[list[dict[str, Any]], str]:
        """Compute a provisional board without advancing or mutating weight state."""
        intake = SlopeTelemetryIntake.from_generation(gen)
        scaler = WetbulbFeatureScaler.from_generation(gen)
        reducer = FixedPointNozzleReducer.from_ticks(gen.policy_gen, coeff_ticks)
        guard = IceGuardScreen.from_generation(gen)
        chunks = intake.split_chunks(items, batch_span=batch_span, tag_prefix="publish-board")
        moments = scaler.fit_stream_moments(chunks)
        scaled_batches = [scaler.scale_chunk(ch, moments) for ch in chunks]
        reduced = reducer.reduce_stream(scaled_batches)
        guarded = guard.screen_reduction(reduced)
        entries = [
            {
                "rank": e.final_rank,
                "gun_tag": e.gun_tag,
                "piste_zone": e.piste_zone,
                "effective_score": round(e.effective_score, 8),
                "effective_ticks": e.effective_ticks,
                "raw_score_ticks": e.raw_score_ticks,
                "scale_used": e.scale_used,
                "tag_status": e.tag_status,
                "wetbulb_c": e.raw_wetbulb_c,
            }
            for e in guarded.ranked_configs
        ]
        return entries, _board_digest(entries)

    def decide_publish(
        self,
        *,
        batch_id: str | None = None,
        board_key: str | None = None,
        telemetry: Sequence[dict[str, Any]] | None = None,
        deadline_ts: int | None = None,
        min_coverage: float | None = None,
        expected_parts: int | None = None,
        expected_slopes: int | None = None,
        now_ts: int | None = None,
        policy_gen: str | None = None,
        persist: bool = True,
    ) -> dict[str, Any]:
        """Evaluate the publish gate for a batch or an ad-hoc board and persist the basis."""
        now = int(time.time()) if now_ts is None else int(now_ts)
        batch = self._store.get_delivery_batch(batch_id) if batch_id else None

        if batch is not None:
            board_key = board_key or batch.batch_id
            gen = self._resolve_generation(batch.policy_gen)
            span = batch.batch_span
            if telemetry is None:
                _b, items = self._assemble_batch_items(batch.batch_id)
            else:
                items = list(telemetry)
            exp_parts = batch.segment_total if batch.segment_total > 0 else (expected_parts or batch.received_segments)
            recv_parts = batch.received_segments
            exp_slopes = int((batch.meta or {}).get("expected_slopes", 0) or 0) or (expected_slopes or 0)
            deadline = deadline_ts if deadline_ts is not None else (batch.meta or {}).get("deadline_ts")
            complete = batch.status == "COMPLETE" or batch.status == "FINALIZED"
            if batch.result_blob:
                stored = json.loads(batch.result_blob)
                board_entries = stored.get("top_configs", [])
                board_digest = _board_digest(board_entries)
            else:
                runtime = self._runtime_for(gen)
                board_entries, board_digest = self._score_board_readonly(
                    gen, runtime.accum.state_view().coeff_ticks, items, span
                )
        else:
            board_key = board_key or f"adhoc:{policy_gen or self._active_gen.policy_gen}:{uuid.uuid4().hex[:10]}"
            gen = self._resolve_generation(policy_gen)
            items = list(telemetry) if telemetry is not None else self.load_fixture_telemetry()
            runtime = self._runtime_for(gen)
            board_entries, board_digest = self._score_board_readonly(
                gen, runtime.accum.state_view().coeff_ticks, items, max(1, len(items))
            )
            exp_parts = int(expected_parts or 0)
            recv_parts = 1 if items else 0
            exp_slopes = int(expected_slopes or 0)
            deadline = deadline_ts
            complete = bool(expected_parts is None and expected_slopes is None) or (
                exp_parts > 0 and recv_parts >= exp_parts
            )

        received_slopes = len({
            str(it.get("piste_zone") or "").strip()
            for it in items
            if isinstance(it, dict) and str(it.get("piste_zone") or "").strip()
        }) if items else len({e["piste_zone"] for e in board_entries})

        prior_published = self._store.latest_published_decision(board_key)
        rules = PublishRules(min_coverage=float(min_coverage)) if min_coverage is not None else PublishRules.from_settings(gen.settings_map)
        decider = PublishDecider(rules)
        evidence = PublishEvidence(
            board_key=board_key,
            policy_gen=gen.policy_gen,
            now_ts=now,
            expected_parts=exp_parts,
            received_parts=recv_parts,
            expected_slopes=exp_slopes,
            received_slopes=received_slopes,
            complete=complete,
            deadline_ts=int(deadline) if deadline is not None else None,
            board_digest=board_digest,
            leader_tags=[e["gun_tag"] for e in board_entries],
            top_configs=board_entries,
            prior_published_digest=prior_published.basis.get("board_digest") if prior_published else None,
            prior_decision_id=prior_published.decision_id if prior_published else None,
            batch_id=batch.batch_id if batch is not None else None,
        )
        verdict = decider.decide(evidence)
        basis = evidence.to_basis()
        result: dict[str, Any] = {
            "board_key": board_key,
            "policy_gen": gen.policy_gen,
            "action": verdict.action,
            "reason_code": verdict.reason_code,
            "rationale": verdict.rationale,
            "coverage_ratio": verdict.coverage_ratio,
            "complete": complete,
            "deadline_ts": evidence.deadline_ts,
            "now_ts": now,
            "board_digest": board_digest,
            "leaderboard": board_entries,
            "basis": basis,
            "decision": None,
        }
        if persist:
            record = self._store.record_publish_decision(
                board_key=board_key,
                policy_gen=gen.policy_gen,
                action=verdict.action,
                reason_code=verdict.reason_code,
                rationale=verdict.rationale,
                basis=basis,
                batch_id=batch.batch_id if batch is not None else None,
                supersedes_decision_id=verdict.supersedes_decision_id,
                now_ts=now,
            )
            result["decision"] = decision_to_dict(record)
        return result

    def list_publish_decisions(
        self, board_key: str | None = None, batch_id: str | None = None
    ) -> list[dict[str, Any]]:
        return [
            decision_to_dict(d)
            for d in self._store.list_publish_decisions(board_key=board_key, batch_id=batch_id)
        ]

    def latest_leaderboard(
        self, board_key: str | None = None, batch_id: str | None = None
    ) -> dict[str, Any]:
        if batch_id is not None:
            batch = self._store.get_delivery_batch(str(batch_id))
            if batch is None:
                raise KeyError(f"Delivery batch not found: {batch_id}")
            board_key = board_key or batch.batch_id
        if not board_key:
            raise ValueError("board_key or batch_id is required")
        decision = self._store.latest_published_decision(board_key)
        if decision is None:
            return {
                "published": False,
                "board_key": board_key,
                "leaderboard": [],
                "decisions": self.list_publish_decisions(board_key=board_key),
            }
        return {
            "published": True,
            "board_key": board_key,
            "board_revision": decision.board_revision,
            "decision": decision_to_dict(decision),
            "leaderboard": decision.basis.get("top_configs", []),
            "basis": decision.basis,
        }

    def run_fault_replay(self, telemetry_items: Sequence[dict[str, Any]] | None = None) -> dict[str, Any]:
        """Replay five-mode invariance, extreme scales, optimistic lock rejection, and dirty rollback."""
        items = list(telemetry_items) if telemetry_items is not None else self.load_fixture_telemetry()
        reconciler = ConfigReconciler(self._active_gen)
        parity = reconciler.verify_five_modes(items, batch_span=3)
        extreme = reconciler.probe_extreme_numerics()

        base = self.optimize_stream(items, batch_span=3, idem_key="replay-ep1")
        ep1 = self._accum.epoch_seq
        ep1_coeffs = self._accum.state_view().coeff_ticks

        # Attempt conflicting optimistic write -> must fail AND leave memory untouched
        lock_rejected = False
        try:
            self.optimize_stream(items, batch_span=3, idem_key="replay-conflict", expected_epoch=999)
        except OptimisticVersionMismatch:
            lock_rejected = True
        no_dirty_bleed = self._accum.epoch_seq == ep1 and self._accum.state_view().coeff_ticks == ep1_coeffs

        # Advance to epoch 2, dirty pending buffer, then rewind to epoch 1
        self.optimize_stream(items, batch_span=2, idem_key="replay-ep2")
        rb = self.rollback_epoch(ep1, reason_note="fault_replay_rewind")
        rewind_clean = (
            rb["active_epoch"] == ep1
            and rb["buffered_guns"] == 0
            and self._accum.state_view().coeff_ticks == ep1_coeffs
        )

        return {
            "policy_gen": self._active_gen.policy_gen,
            "five_mode_parity": {
                "exact_match": parity.exact_match,
                "ranking_match": parity.ranking_match,
                "max_tick_delta": parity.max_tick_delta,
                "max_coeff_tick_delta": parity.max_coeff_tick_delta,
            },
            "extreme_numerics": extreme,
            "optimistic_lock_rejected": lock_rejected,
            "conflict_no_dirty_bleed": no_dirty_bleed,
            "rewind_clean": rewind_clean,
            "baseline_snap": base["snap_key"],
        }

    def state_overview(self) -> dict[str, Any]:
        gen = self._active_gen
        runtime = self._runtime_for(gen)
        with runtime.lock:
            active_epoch = runtime.accum.epoch_seq
        snap = self._store.current_snapshot(gen.policy_gen)
        return {
            "policy_gen": gen.policy_gen,
            "journal_mode": self._store.active_journal_mode(),
            "active_epoch": active_epoch,
            "snapshot": asdict(snap) if snap else None,
            "frozen_zone_alerts": len(self._store.fetch_frozen_zones(gen.policy_gen)),
            "rollback_count": len(self._store.fetch_rollbacks(gen.policy_gen)),
            "event_count": self._store.count_events(gen.policy_gen),
            "delivery_batches": self._store.count_delivery_batches(),
            "publish_decisions": self._store.count_publish_decisions(gen.policy_gen),
        }
