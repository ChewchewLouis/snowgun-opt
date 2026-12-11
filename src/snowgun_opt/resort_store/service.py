"""SQLite WAL state store handling policy epochs, idempotent replays, and snapshot rollbacks."""

from __future__ import annotations

import hashlib
import json
import sqlite3
import threading
import time
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator

from .contracts import (
    DeliveryBatchRecord,
    DeliverySegmentRecord,
    DeliveryConflict,
    FrozenZoneAlert,
    OptimisticVersionMismatch,
    PolicyGeneration,
    PublishDecisionRecord,
    ReplayReceipt,
    RollbackRecord,
    WeightSnapshot,
)

DDL_SCRIPT = """
CREATE TABLE IF NOT EXISTS opt_policy_catalog (
    policy_gen TEXT PRIMARY KEY,
    gen_seq INTEGER NOT NULL,
    window_end_ts INTEGER NOT NULL,
    coeffs_blob TEXT NOT NULL,
    settings_blob TEXT NOT NULL,
    active_flag INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS opt_weight_snapshots (
    snap_key TEXT PRIMARY KEY,
    policy_gen TEXT NOT NULL,
    epoch_seq INTEGER NOT NULL,
    sample_total INTEGER NOT NULL,
    ticks_blob TEXT NOT NULL,
    floats_blob TEXT NOT NULL,
    state_label TEXT NOT NULL,
    FOREIGN KEY (policy_gen) REFERENCES opt_policy_catalog(policy_gen)
);
CREATE TABLE IF NOT EXISTS opt_replay_keys (
    idem_key TEXT PRIMARY KEY,
    snap_key TEXT NOT NULL,
    policy_gen TEXT NOT NULL,
    stream_hash TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS opt_frozen_zones (
    row_id INTEGER PRIMARY KEY AUTOINCREMENT,
    piste_zone TEXT NOT NULL,
    policy_gen TEXT NOT NULL,
    alert_tag TEXT NOT NULL,
    avg_freeze_risk REAL NOT NULL,
    gun_total INTEGER NOT NULL,
    shielded_blob TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS opt_rollback_journal (
    rollback_id TEXT PRIMARY KEY,
    policy_gen TEXT NOT NULL,
    from_epoch INTEGER NOT NULL,
    to_epoch INTEGER NOT NULL,
    reason_note TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS opt_event_log (
    seq_no INTEGER PRIMARY KEY AUTOINCREMENT,
    policy_gen TEXT NOT NULL,
    event_kind TEXT NOT NULL,
    payload_blob TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS opt_delivery_batches (
    batch_id TEXT PRIMARY KEY,
    policy_gen TEXT NOT NULL,
    batch_span INTEGER NOT NULL,
    segment_total INTEGER NOT NULL DEFAULT 0,
    received_segments INTEGER NOT NULL DEFAULT 0,
    received_items INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL,
    stream_hash TEXT,
    final_snap_key TEXT,
    epoch_seq INTEGER,
    publish_decision_id TEXT,
    result_blob TEXT,
    meta_blob TEXT NOT NULL DEFAULT '{}',
    created_ts INTEGER NOT NULL,
    updated_ts INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS opt_delivery_segments (
    segment_key TEXT PRIMARY KEY,
    batch_id TEXT NOT NULL,
    segment_index INTEGER NOT NULL,
    segment_total INTEGER,
    policy_gen TEXT NOT NULL,
    idem_key TEXT,
    segment_hash TEXT NOT NULL,
    item_count INTEGER NOT NULL,
    rows_blob TEXT NOT NULL,
    received_ts INTEGER NOT NULL,
    UNIQUE(batch_id, segment_index)
);
CREATE INDEX IF NOT EXISTS idx_delivery_segments_batch
    ON opt_delivery_segments(batch_id, segment_index);
CREATE TABLE IF NOT EXISTS opt_publish_decisions (
    decision_id TEXT PRIMARY KEY,
    board_key TEXT NOT NULL,
    policy_gen TEXT NOT NULL,
    revision INTEGER NOT NULL,
    board_revision INTEGER NOT NULL DEFAULT 0,
    action TEXT NOT NULL,
    reason_code TEXT NOT NULL,
    rationale TEXT NOT NULL,
    basis_blob TEXT NOT NULL,
    batch_id TEXT,
    supersedes_decision_id TEXT,
    created_ts INTEGER NOT NULL,
    UNIQUE(board_key, revision)
);
CREATE INDEX IF NOT EXISTS idx_publish_decisions_board
    ON opt_publish_decisions(board_key, revision);
CREATE INDEX IF NOT EXISTS idx_publish_decisions_batch
    ON opt_publish_decisions(batch_id);
"""


class ResortStateStore:
    """Persistent SQLite WAL repository for snowgun optimization state and rollback journals."""

    def __init__(self, location: str | Path = ":memory:") -> None:
        self._location = str(location)
        if self._location != ":memory:":
            Path(self._location).parent.mkdir(parents=True, exist_ok=True)
        # One shared connection (check_same_thread=False) is guarded by _lock so that
        # concurrent HTTP worker threads can never interleave BEGIN/COMMIT on it.
        self._lock = threading.RLock()
        self._db = sqlite3.connect(
            self._location,
            timeout=30.0,
            isolation_level=None,
            check_same_thread=False,
        )
        self._db.row_factory = sqlite3.Row
        self._db.execute("PRAGMA busy_timeout=30000")
        if self._location != ":memory:":
            self._db.execute("PRAGMA journal_mode=WAL")
        self._db.execute("PRAGMA synchronous=NORMAL")
        self._db.execute("PRAGMA foreign_keys=ON")
        self._db.executescript(DDL_SCRIPT)

    @staticmethod
    def _begin_immediate(cur: sqlite3.Cursor) -> None:
        """Acquire a write transaction, waiting on SQLite-level lock contention."""
        for attempt in range(60):
            try:
                cur.execute("BEGIN IMMEDIATE")
                return
            except sqlite3.OperationalError as exc:  # pragma: no cover - contention path
                if "locked" not in str(exc).lower() and "busy" not in str(exc).lower():
                    raise
                time.sleep(min(0.02 * (attempt + 1), 0.5))
        cur.execute("BEGIN IMMEDIATE")

    @contextmanager
    def _write_tx(self) -> Iterator[sqlite3.Cursor]:
        cur = self._db.cursor()
        self._lock.acquire()
        try:
            self._begin_immediate(cur)
            try:
                yield cur
            except Exception:
                try:
                    cur.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise
            else:
                cur.execute("COMMIT")
        finally:
            cur.close()
            self._lock.release()

    def shutdown(self) -> None:
        with self._lock:
            self._db.close()

    def active_journal_mode(self) -> str:
        with self._lock:
            res = self._db.execute("PRAGMA journal_mode").fetchone()
        return str(res[0]).lower() if res else "unknown"

    def list_policies(self) -> list[PolicyGeneration]:
        with self._lock:
            rows = self._db.execute(
                "SELECT * FROM opt_policy_catalog ORDER BY gen_seq ASC, policy_gen ASC"
            ).fetchall()
        return [self._row_to_policy(r) for r in rows]

    @staticmethod
    def _row_to_policy(row: sqlite3.Row) -> PolicyGeneration:
        return PolicyGeneration(
            policy_gen=row["policy_gen"],
            gen_seq=int(row["gen_seq"]),
            window_end_ts=int(row["window_end_ts"]),
            coeffs_map=json.loads(row["coeffs_blob"]),
            settings_map=json.loads(row["settings_blob"]),
            active_flag=bool(row["active_flag"]),
        )

    def upsert_policy(
        self,
        policy_gen: str,
        window_end_ts: int,
        coeffs_map: dict[str, float],
        settings_map: dict[str, Any],
        expected_seq: int | None = None,
        make_active: bool = True,
    ) -> PolicyGeneration:
        """Register or bump a policy generation with optimistic sequence enforcement."""
        with self._write_tx() as cur:
            row = cur.execute(
                "SELECT gen_seq FROM opt_policy_catalog WHERE policy_gen = ?", (policy_gen,)
            ).fetchone()
            prior = int(row["gen_seq"]) if row else 0
            if expected_seq is not None and prior != expected_seq:
                raise OptimisticVersionMismatch(
                    f"Policy {policy_gen} conflict: expected_seq={expected_seq}, actual={prior}"
                )
            nxt = prior + 1
            if make_active:
                cur.execute("UPDATE opt_policy_catalog SET active_flag = 0")
            cur.execute(
                "INSERT INTO opt_policy_catalog (policy_gen, gen_seq, window_end_ts, coeffs_blob, settings_blob, active_flag) "
                "VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT(policy_gen) DO UPDATE SET "
                "gen_seq=excluded.gen_seq, window_end_ts=excluded.window_end_ts, "
                "coeffs_blob=excluded.coeffs_blob, settings_blob=excluded.settings_blob, active_flag=excluded.active_flag",
                (
                    policy_gen,
                    nxt,
                    window_end_ts,
                    json.dumps(coeffs_map, sort_keys=True),
                    json.dumps(settings_map, sort_keys=True),
                    1 if make_active else 0,
                ),
            )
            cur.execute(
                "INSERT INTO opt_event_log (policy_gen, event_kind, payload_blob) VALUES (?, ?, ?)",
                (policy_gen, "POLICY_UPSERT", json.dumps({"gen_seq": nxt, "active": make_active})),
            )
        return PolicyGeneration(policy_gen, nxt, window_end_ts, dict(coeffs_map), dict(settings_map), make_active)

    def load_policy(self, policy_gen: str | None = None) -> PolicyGeneration | None:
        with self._lock:
            if policy_gen:
                row = self._db.execute(
                    "SELECT * FROM opt_policy_catalog WHERE policy_gen = ?", (policy_gen,)
                ).fetchone()
            else:
                row = self._db.execute(
                    "SELECT * FROM opt_policy_catalog WHERE active_flag = 1 LIMIT 1"
                ).fetchone()
        if row is None:
            return None
        return self._row_to_policy(row)

    def save_snapshot(
        self,
        idem_key: str,
        snap: WeightSnapshot,
        stream_hash: str,
        expected_epoch: int | None = None,
    ) -> ReplayReceipt:
        """Persist a weight snapshot idempotently with optimistic epoch locking."""
        with self._write_tx() as cur:
            hit = cur.execute(
                "SELECT * FROM opt_replay_keys WHERE idem_key = ?", (idem_key,)
            ).fetchone()
            if hit is not None:
                return ReplayReceipt(
                    hit["idem_key"], hit["snap_key"], hit["policy_gen"], hit["stream_hash"], was_cached=True
                )

            cur_top = cur.execute(
                "SELECT COALESCE(MAX(epoch_seq), 0) AS top_ep FROM opt_weight_snapshots "
                "WHERE policy_gen = ? AND state_label = 'ACTIVE'",
                (snap.policy_gen,),
            ).fetchone()
            top_epoch = int(cur_top["top_ep"]) if cur_top else 0
            if expected_epoch is not None and top_epoch != expected_epoch:
                raise OptimisticVersionMismatch(
                    f"Snapshot epoch mismatch for {snap.policy_gen}: expected={expected_epoch}, active={top_epoch}"
                )

            cur.execute(
                "INSERT INTO opt_weight_snapshots "
                "(snap_key, policy_gen, epoch_seq, sample_total, ticks_blob, floats_blob, state_label) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (
                    snap.snap_key,
                    snap.policy_gen,
                    snap.epoch_seq,
                    snap.sample_total,
                    json.dumps(snap.coeff_ticks, sort_keys=True),
                    json.dumps(snap.coeff_floats, sort_keys=True),
                    snap.state_label,
                ),
            )
            cur.execute(
                "INSERT INTO opt_replay_keys (idem_key, snap_key, policy_gen, stream_hash) VALUES (?, ?, ?, ?)",
                (idem_key, snap.snap_key, snap.policy_gen, stream_hash),
            )
            cur.execute(
                "INSERT INTO opt_event_log (policy_gen, event_kind, payload_blob) VALUES (?, ?, ?)",
                (
                    snap.policy_gen,
                    "SNAPSHOT_SAVED",
                    json.dumps({"snap_key": snap.snap_key, "epoch": snap.epoch_seq, "idem_key": idem_key}),
                ),
            )
        return ReplayReceipt(idem_key, snap.snap_key, snap.policy_gen, stream_hash, was_cached=False)

    def current_snapshot(self, policy_gen: str) -> WeightSnapshot | None:
        with self._lock:
            row = self._db.execute(
                "SELECT * FROM opt_weight_snapshots WHERE policy_gen = ? AND state_label = 'ACTIVE' "
                "ORDER BY epoch_seq DESC, snap_key DESC LIMIT 1",
                (policy_gen,),
            ).fetchone()
        if row is None:
            return None
        return WeightSnapshot(
            snap_key=row["snap_key"],
            policy_gen=row["policy_gen"],
            epoch_seq=int(row["epoch_seq"]),
            sample_total=int(row["sample_total"]),
            coeff_ticks={k: int(v) for k, v in json.loads(row["ticks_blob"]).items()},
            coeff_floats={k: float(v) for k, v in json.loads(row["floats_blob"]).items()},
            state_label=row["state_label"],
        )

    def rewind_epoch(self, policy_gen: str, target_epoch: int, reason_note: str) -> tuple[WeightSnapshot | None, RollbackRecord]:
        """Rewind active snapshots above target_epoch into REWOUND status and record audit."""
        with self._write_tx() as cur:
            top_row = cur.execute(
                "SELECT COALESCE(MAX(epoch_seq), 0) AS top_ep FROM opt_weight_snapshots "
                "WHERE policy_gen = ? AND state_label = 'ACTIVE'",
                (policy_gen,),
            ).fetchone()
            prior_epoch = int(top_row["top_ep"]) if top_row else 0
            cur.execute(
                "UPDATE opt_weight_snapshots SET state_label = 'REWOUND' "
                "WHERE policy_gen = ? AND epoch_seq > ? AND state_label = 'ACTIVE'",
                (policy_gen, target_epoch),
            )
            rb_id = f"rb-{policy_gen}-{prior_epoch}-to-{target_epoch}"
            cur.execute(
                "INSERT OR REPLACE INTO opt_rollback_journal "
                "(rollback_id, policy_gen, from_epoch, to_epoch, reason_note) VALUES (?, ?, ?, ?, ?)",
                (rb_id, policy_gen, prior_epoch, target_epoch, reason_note),
            )
            cur.execute(
                "INSERT INTO opt_event_log (policy_gen, event_kind, payload_blob) VALUES (?, ?, ?)",
                (policy_gen, "EPOCH_REWIND", json.dumps({"from": prior_epoch, "to": target_epoch})),
            )
        return self.current_snapshot(policy_gen), RollbackRecord(rb_id, policy_gen, prior_epoch, target_epoch, reason_note)

    def record_frozen_zone(self, alert: FrozenZoneAlert) -> None:
        with self._write_tx() as cur:
            cur.execute(
                "INSERT INTO opt_frozen_zones "
                "(piste_zone, policy_gen, alert_tag, avg_freeze_risk, gun_total, shielded_blob) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (
                    alert.piste_zone,
                    alert.policy_gen,
                    alert.alert_tag,
                    alert.avg_freeze_risk,
                    alert.gun_total,
                    json.dumps(alert.shielded_guns),
                ),
            )
            cur.execute(
                "INSERT INTO opt_event_log (policy_gen, event_kind, payload_blob) VALUES (?, ?, ?)",
                (alert.policy_gen, "FROZEN_ZONE", json.dumps({"zone": alert.piste_zone, "tag": alert.alert_tag})),
            )

    def fetch_frozen_zones(self, policy_gen: str) -> list[FrozenZoneAlert]:
        with self._lock:
            rows = self._db.execute(
                "SELECT * FROM opt_frozen_zones WHERE policy_gen = ? ORDER BY row_id ASC", (policy_gen,)
            ).fetchall()
        return [
            FrozenZoneAlert(
                r["piste_zone"], r["policy_gen"], r["alert_tag"],
                float(r["avg_freeze_risk"]), int(r["gun_total"]), list(json.loads(r["shielded_blob"])),
            )
            for r in rows
        ]

    def fetch_rollbacks(self, policy_gen: str) -> list[RollbackRecord]:
        with self._lock:
            rows = self._db.execute(
                "SELECT * FROM opt_rollback_journal WHERE policy_gen = ? ORDER BY rollback_id ASC", (policy_gen,)
            ).fetchall()
        return [
            RollbackRecord(r["rollback_id"], r["policy_gen"], int(r["from_epoch"]), int(r["to_epoch"]), r["reason_note"])
            for r in rows
        ]

    def count_events(self, policy_gen: str) -> int:
        with self._lock:
            row = self._db.execute(
                "SELECT COUNT(*) AS cnt FROM opt_event_log WHERE policy_gen = ?", (policy_gen,)
            ).fetchone()
        return int(row["cnt"]) if row else 0

    # ------------------------------------------------------------------
    # Durable segmented delivery batches (restart-safe progress ledger)
    # ------------------------------------------------------------------

    @staticmethod
    def segment_payload_hash(items: list[dict[str, Any]]) -> str:
        """Stable hash of a segment payload independent of JSON key ordering."""
        encoded = json.dumps(items, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
        return hashlib.sha256(encoded).hexdigest()

    @staticmethod
    def _row_to_batch(row: sqlite3.Row) -> DeliveryBatchRecord:
        return DeliveryBatchRecord(
            batch_id=row["batch_id"],
            policy_gen=row["policy_gen"],
            batch_span=int(row["batch_span"]),
            segment_total=int(row["segment_total"]),
            received_segments=int(row["received_segments"]),
            received_items=int(row["received_items"]),
            status=row["status"],
            created_ts=int(row["created_ts"]),
            updated_ts=int(row["updated_ts"]),
            stream_hash=row["stream_hash"],
            final_snap_key=row["final_snap_key"],
            epoch_seq=int(row["epoch_seq"]) if row["epoch_seq"] is not None else None,
            publish_decision_id=row["publish_decision_id"],
            result_blob=row["result_blob"],
            meta=json.loads(row["meta_blob"] or "{}"),
        )

    @staticmethod
    def _row_to_segment(row: sqlite3.Row, *, with_items: bool = True) -> DeliverySegmentRecord:
        return DeliverySegmentRecord(
            segment_key=row["segment_key"],
            batch_id=row["batch_id"],
            segment_index=int(row["segment_index"]),
            policy_gen=row["policy_gen"],
            segment_hash=row["segment_hash"],
            item_count=int(row["item_count"]),
            received_ts=int(row["received_ts"]),
            items=list(json.loads(row["rows_blob"])) if with_items else [],
            segment_total=int(row["segment_total"]) if row["segment_total"] is not None else None,
            idem_key=row["idem_key"],
        )

    def upsert_delivery_batch(
        self,
        batch_id: str,
        policy_gen: str,
        batch_span: int,
        segment_total: int = 0,
        now_ts: int | None = None,
        meta: dict[str, Any] | None = None,
    ) -> DeliveryBatchRecord:
        """Create a delivery batch pinned to its first-receipt policy; return existing."""
        now_ts = int(time.time()) if now_ts is None else int(now_ts)
        with self._write_tx() as cur:
            row = cur.execute(
                "SELECT * FROM opt_delivery_batches WHERE batch_id = ?", (batch_id,)
            ).fetchone()
            if row is None:
                cur.execute(
                    "INSERT INTO opt_delivery_batches "
                    "(batch_id, policy_gen, batch_span, segment_total, received_segments, received_items, "
                    " status, meta_blob, created_ts, updated_ts) VALUES (?, ?, ?, ?, 0, 0, 'RECEIVING', ?, ?, ?)",
                    (
                        batch_id, policy_gen, max(1, int(batch_span)), max(0, int(segment_total)),
                        json.dumps(meta or {}, ensure_ascii=False, sort_keys=True), now_ts, now_ts,
                    ),
                )
                cur.execute(
                    "INSERT INTO opt_event_log (policy_gen, event_kind, payload_blob) VALUES (?, ?, ?)",
                    (policy_gen, "DELIVERY_BATCH_CREATED", json.dumps({"batch_id": batch_id, "segment_total": int(segment_total)})),
                )
            else:
                # Policy pin and batch span are frozen at first receipt; only the declared
                # total may grow and the meta bag (deadline/expected slopes/note) is refreshed.
                new_total = max(int(row["segment_total"]), max(0, int(segment_total)))
                if meta is not None:
                    cur.execute(
                        "UPDATE opt_delivery_batches SET segment_total = ?, meta_blob = ?, updated_ts = ? "
                        "WHERE batch_id = ?",
                        (new_total, json.dumps(meta, ensure_ascii=False, sort_keys=True), now_ts, batch_id),
                    )
                else:
                    cur.execute(
                        "UPDATE opt_delivery_batches SET segment_total = ?, updated_ts = ? WHERE batch_id = ?",
                        (new_total, now_ts, batch_id),
                    )
            row = cur.execute(
                "SELECT * FROM opt_delivery_batches WHERE batch_id = ?", (batch_id,)
            ).fetchone()
            return self._row_to_batch(row)

    def put_delivery_segment(
        self,
        batch_id: str,
        segment_index: int,
        policy_gen: str,
        items: list[dict[str, Any]],
        *,
        segment_total: int | None = None,
        idem_key: str | None = None,
        now_ts: int | None = None,
    ) -> tuple[DeliverySegmentRecord, bool, DeliveryBatchRecord]:
        """Durably store one segment idempotently; same index/hash replays are no-ops."""
        now_ts = int(time.time()) if now_ts is None else int(now_ts)
        segment_index = int(segment_index)
        segment_key = f"{batch_id}#{segment_index}"
        seg_hash = self.segment_payload_hash(items)
        with self._write_tx() as cur:
            batch_row = cur.execute(
                "SELECT * FROM opt_delivery_batches WHERE batch_id = ?", (batch_id,)
            ).fetchone()
            if batch_row is None:
                raise KeyError(f"Delivery batch not found: {batch_id}")
            pinned_gen = batch_row["policy_gen"]
            if policy_gen != pinned_gen:
                raise DeliveryConflict(
                    f"Segment policy '{policy_gen}' violates batch '{batch_id}' pin '{pinned_gen}'"
                )

            existing = cur.execute(
                "SELECT * FROM opt_delivery_segments WHERE segment_key = ?", (segment_key,)
            ).fetchone()
            created = False
            if existing is not None:
                if existing["segment_hash"] != seg_hash:
                    raise DeliveryConflict(
                        f"Segment {segment_index} of batch '{batch_id}' already received with different payload"
                    )
                seg_record = self._row_to_segment(existing)
            else:
                cur.execute(
                    "INSERT INTO opt_delivery_segments "
                    "(segment_key, batch_id, segment_index, segment_total, policy_gen, idem_key, "
                    " segment_hash, item_count, rows_blob, received_ts) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        segment_key, batch_id, segment_index,
                        int(segment_total) if segment_total is not None else None,
                        pinned_gen, idem_key, seg_hash, len(items),
                        json.dumps(items, ensure_ascii=False), now_ts,
                    ),
                )
                created = True
                seg_row = cur.execute(
                    "SELECT * FROM opt_delivery_segments WHERE segment_key = ?", (segment_key,)
                ).fetchone()
                seg_record = self._row_to_segment(seg_row)
                cur.execute(
                    "INSERT INTO opt_event_log (policy_gen, event_kind, payload_blob) VALUES (?, ?, ?)",
                    (
                        pinned_gen, "DELIVERY_SEGMENT_RECEIVED",
                        json.dumps({"batch_id": batch_id, "segment_index": segment_index, "items": len(items)}, ensure_ascii=False),
                    ),
                )

            count_row = cur.execute(
                "SELECT COUNT(*) AS cnt, COALESCE(SUM(item_count), 0) AS items_sum "
                "FROM opt_delivery_segments WHERE batch_id = ?",
                (batch_id,),
            ).fetchone()
            received_segments = int(count_row["cnt"])
            received_items = int(count_row["items_sum"])
            total = int(batch_row["segment_total"])
            if segment_total:
                total = max(total, int(segment_total))
            status = "COMPLETE" if total > 0 and received_segments >= total else "RECEIVING"
            cur.execute(
                "UPDATE opt_delivery_batches SET received_segments = ?, received_items = ?, "
                "segment_total = ?, status = ?, updated_ts = ? WHERE batch_id = ?",
                (received_segments, received_items, total, status, now_ts, batch_id),
            )
            batch_row = cur.execute(
                "SELECT * FROM opt_delivery_batches WHERE batch_id = ?", (batch_id,)
            ).fetchone()
            return seg_record, created, self._row_to_batch(batch_row)

    def list_delivery_segments(self, batch_id: str) -> list[DeliverySegmentRecord]:
        with self._lock:
            rows = self._db.execute(
                "SELECT * FROM opt_delivery_segments WHERE batch_id = ? ORDER BY segment_index ASC",
                (batch_id,),
            ).fetchall()
        return [self._row_to_segment(r) for r in rows]

    def get_delivery_batch(self, batch_id: str) -> DeliveryBatchRecord | None:
        with self._lock:
            row = self._db.execute(
                "SELECT * FROM opt_delivery_batches WHERE batch_id = ?", (batch_id,)
            ).fetchone()
        return self._row_to_batch(row) if row is not None else None

    def list_delivery_batches(self, status: str | None = None) -> list[DeliveryBatchRecord]:
        with self._lock:
            if status:
                rows = self._db.execute(
                    "SELECT * FROM opt_delivery_batches WHERE status = ? ORDER BY created_ts ASC, batch_id ASC",
                    (status,),
                ).fetchall()
            else:
                rows = self._db.execute(
                    "SELECT * FROM opt_delivery_batches ORDER BY created_ts ASC, batch_id ASC"
                ).fetchall()
        return [self._row_to_batch(r) for r in rows]

    def update_delivery_result_blob(self, batch_id: str, result_blob: str) -> None:
        with self._write_tx() as cur:
            cur.execute(
                "UPDATE opt_delivery_batches SET result_blob = ?, updated_ts = ? WHERE batch_id = ?",
                (result_blob, int(time.time()), batch_id),
            )

    def commit_delivery_finalization(
        self,
        *,
        batch_id: str,
        snap: WeightSnapshot,
        idem_key: str,
        stream_hash: str,
        result_blob: str,
        decision: dict[str, Any] | None = None,
        expected_epoch: int | None = None,
        now_ts: int | None = None,
    ) -> tuple[ReplayReceipt, DeliveryBatchRecord, PublishDecisionRecord | None, bool]:
        """Atomically commit final snapshot + batch finalization + publish decision.

        Returns ``(receipt, batch, decision, committed)``; ``committed=False`` means the
        deterministic finalization idem key was already committed (crash-resume replay).
        """
        now_ts = int(time.time()) if now_ts is None else int(now_ts)
        with self._write_tx() as cur:
            hit = cur.execute(
                "SELECT * FROM opt_replay_keys WHERE idem_key = ?", (idem_key,)
            ).fetchone()
            if hit is not None:
                batch_row = cur.execute(
                    "SELECT * FROM opt_delivery_batches WHERE batch_id = ?", (batch_id,)
                ).fetchone()
                decision_row = cur.execute(
                    "SELECT * FROM opt_publish_decisions WHERE batch_id = ? "
                    "ORDER BY revision DESC LIMIT 1",
                    (batch_id,),
                ).fetchone()
                return (
                    ReplayReceipt(hit["idem_key"], hit["snap_key"], hit["policy_gen"], hit["stream_hash"], True),
                    self._row_to_batch(batch_row) if batch_row is not None else None,
                    self._row_to_decision(decision_row) if decision_row is not None else None,
                    False,
                )

            cur_top = cur.execute(
                "SELECT COALESCE(MAX(epoch_seq), 0) AS top_ep FROM opt_weight_snapshots "
                "WHERE policy_gen = ? AND state_label = 'ACTIVE'",
                (snap.policy_gen,),
            ).fetchone()
            top_epoch = int(cur_top["top_ep"]) if cur_top else 0
            if expected_epoch is not None and top_epoch != expected_epoch:
                raise OptimisticVersionMismatch(
                    f"Snapshot epoch mismatch for {snap.policy_gen}: expected={expected_epoch}, active={top_epoch}"
                )

            cur.execute(
                "INSERT INTO opt_weight_snapshots "
                "(snap_key, policy_gen, epoch_seq, sample_total, ticks_blob, floats_blob, state_label) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (
                    snap.snap_key, snap.policy_gen, snap.epoch_seq, snap.sample_total,
                    json.dumps(snap.coeff_ticks, sort_keys=True),
                    json.dumps(snap.coeff_floats, sort_keys=True),
                    snap.state_label,
                ),
            )
            cur.execute(
                "INSERT INTO opt_replay_keys (idem_key, snap_key, policy_gen, stream_hash) VALUES (?, ?, ?, ?)",
                (idem_key, snap.snap_key, snap.policy_gen, stream_hash),
            )
            cur.execute(
                "INSERT INTO opt_event_log (policy_gen, event_kind, payload_blob) VALUES (?, ?, ?)",
                (snap.policy_gen, "SNAPSHOT_SAVED",
                 json.dumps({"snap_key": snap.snap_key, "epoch": snap.epoch_seq, "idem_key": idem_key, "batch_id": batch_id})),
            )
            cur.execute(
                "UPDATE opt_delivery_batches SET status = 'FINALIZED', stream_hash = ?, "
                "final_snap_key = ?, epoch_seq = ?, result_blob = ?, updated_ts = ? WHERE batch_id = ?",
                (stream_hash, snap.snap_key, snap.epoch_seq, result_blob, now_ts, batch_id),
            )
            cur.execute(
                "INSERT INTO opt_event_log (policy_gen, event_kind, payload_blob) VALUES (?, ?, ?)",
                (snap.policy_gen, "DELIVERY_FINALIZED",
                 json.dumps({"batch_id": batch_id, "snap_key": snap.snap_key, "epoch": snap.epoch_seq})),
            )

            decision_record: PublishDecisionRecord | None = None
            if decision is not None:
                decision_record = self._insert_publish_decision(cur, now_ts=now_ts, **decision)
                cur.execute(
                    "UPDATE opt_delivery_batches SET publish_decision_id = ?, updated_ts = ? WHERE batch_id = ?",
                    (decision_record.decision_id, now_ts, batch_id),
                )
                cur.execute(
                    "INSERT INTO opt_event_log (policy_gen, event_kind, payload_blob) VALUES (?, ?, ?)",
                    (snap.policy_gen, "PUBLISH_DECIDED",
                     json.dumps({"batch_id": batch_id, "decision_id": decision_record.decision_id,
                                 "action": decision_record.action, "reason": decision_record.reason_code})),
                )

            batch_row = cur.execute(
                "SELECT * FROM opt_delivery_batches WHERE batch_id = ?", (batch_id,)
            ).fetchone()
            return (
                ReplayReceipt(idem_key, snap.snap_key, snap.policy_gen, stream_hash, False),
                self._row_to_batch(batch_row),
                decision_record,
                True,
            )

    # ------------------------------------------------------------------
    # Publish timing decisions and audit basis
    # ------------------------------------------------------------------

    @staticmethod
    def _row_to_decision(row: sqlite3.Row) -> PublishDecisionRecord:
        return PublishDecisionRecord(
            decision_id=row["decision_id"],
            board_key=row["board_key"],
            policy_gen=row["policy_gen"],
            revision=int(row["revision"]),
            board_revision=int(row["board_revision"]),
            action=row["action"],
            reason_code=row["reason_code"],
            rationale=row["rationale"],
            basis=json.loads(row["basis_blob"] or "{}"),
            created_ts=int(row["created_ts"]),
            supersedes_decision_id=row["supersedes_decision_id"],
        )

    def _insert_publish_decision(
        self,
        cur: sqlite3.Cursor,
        *,
        board_key: str,
        policy_gen: str,
        action: str,
        reason_code: str,
        rationale: str,
        basis: dict[str, Any],
        batch_id: str | None = None,
        supersedes_decision_id: str | None = None,
        now_ts: int | None = None,
    ) -> PublishDecisionRecord:
        now_ts = int(time.time()) if now_ts is None else int(now_ts)
        rev_row = cur.execute(
            "SELECT COALESCE(MAX(revision), 0) AS max_rev FROM opt_publish_decisions WHERE board_key = ?",
            (board_key,),
        ).fetchone()
        revision = int(rev_row["max_rev"]) + 1
        pub_row = cur.execute(
            "SELECT COUNT(*) AS cnt FROM opt_publish_decisions WHERE board_key = ? AND action = 'PUBLISH'",
            (board_key,),
        ).fetchone()
        prior_published = int(pub_row["cnt"])
        board_revision = prior_published + (1 if action == "PUBLISH" else 0)
        decision_id = f"pd-{board_key}-r{revision}-{uuid.uuid4().hex[:8]}"
        cur.execute(
            "INSERT INTO opt_publish_decisions "
            "(decision_id, board_key, policy_gen, revision, board_revision, action, reason_code, "
            " rationale, basis_blob, batch_id, supersedes_decision_id, created_ts) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                decision_id, board_key, policy_gen, revision, board_revision, action, reason_code,
                rationale, json.dumps(basis, ensure_ascii=False, sort_keys=True),
                batch_id, supersedes_decision_id, now_ts,
            ),
        )
        return PublishDecisionRecord(
            decision_id=decision_id, board_key=board_key, policy_gen=policy_gen, revision=revision,
            board_revision=board_revision, action=action, reason_code=reason_code, rationale=rationale,
            basis=dict(basis), created_ts=now_ts, supersedes_decision_id=supersedes_decision_id,
        )

    def record_publish_decision(
        self,
        *,
        board_key: str,
        policy_gen: str,
        action: str,
        reason_code: str,
        rationale: str,
        basis: dict[str, Any],
        batch_id: str | None = None,
        supersedes_decision_id: str | None = None,
        now_ts: int | None = None,
    ) -> PublishDecisionRecord:
        with self._write_tx() as cur:
            record = self._insert_publish_decision(
                cur, board_key=board_key, policy_gen=policy_gen, action=action, reason_code=reason_code,
                rationale=rationale, basis=basis, batch_id=batch_id,
                supersedes_decision_id=supersedes_decision_id, now_ts=now_ts,
            )
            if batch_id is not None:
                cur.execute(
                    "UPDATE opt_delivery_batches SET publish_decision_id = ?, updated_ts = ? WHERE batch_id = ?",
                    (record.decision_id, int(time.time()), batch_id),
                )
            cur.execute(
                "INSERT INTO opt_event_log (policy_gen, event_kind, payload_blob) VALUES (?, ?, ?)",
                (policy_gen, "PUBLISH_DECIDED",
                 json.dumps({"board_key": board_key, "decision_id": record.decision_id,
                             "action": action, "reason": reason_code}, ensure_ascii=False)),
            )
        return record

    def list_publish_decisions(
        self, board_key: str | None = None, batch_id: str | None = None
    ) -> list[PublishDecisionRecord]:
        sql = "SELECT * FROM opt_publish_decisions WHERE 1=1"
        params: list[Any] = []
        if board_key is not None:
            sql += " AND board_key = ?"
            params.append(board_key)
        if batch_id is not None:
            sql += " AND batch_id = ?"
            params.append(batch_id)
        sql += " ORDER BY revision ASC, rowid ASC"
        with self._lock:
            rows = self._db.execute(sql, params).fetchall()
        return [self._row_to_decision(r) for r in rows]

    def latest_publish_decision(self, board_key: str) -> PublishDecisionRecord | None:
        with self._lock:
            row = self._db.execute(
                "SELECT * FROM opt_publish_decisions WHERE board_key = ? ORDER BY revision DESC LIMIT 1",
                (board_key,),
            ).fetchone()
        return self._row_to_decision(row) if row is not None else None

    def latest_published_decision(self, board_key: str) -> PublishDecisionRecord | None:
        with self._lock:
            row = self._db.execute(
                "SELECT * FROM opt_publish_decisions WHERE board_key = ? AND action = 'PUBLISH' "
                "ORDER BY board_revision DESC, revision DESC LIMIT 1",
                (board_key,),
            ).fetchone()
        return self._row_to_decision(row) if row is not None else None

    def count_delivery_batches(self) -> int:
        with self._lock:
            row = self._db.execute("SELECT COUNT(*) AS cnt FROM opt_delivery_batches").fetchone()
        return int(row["cnt"]) if row else 0

    def count_publish_decisions(self, policy_gen: str | None = None) -> int:
        with self._lock:
            if policy_gen:
                row = self._db.execute(
                    "SELECT COUNT(*) AS cnt FROM opt_publish_decisions WHERE policy_gen = ?", (policy_gen,)
                ).fetchone()
            else:
                row = self._db.execute("SELECT COUNT(*) AS cnt FROM opt_publish_decisions").fetchone()
        return int(row["cnt"]) if row else 0
