"""Regression tests for concurrent slope submissions, policy pinning, restart-safe segmented
delivery with batch-invariant ranking/weights, and the publish-timing decision audit chain.

These tests exercise the same public surface as the shipped HTTP API and engine:
``SnowgunRouter.dispatch``, a real ephemeral ``ThreadingHTTPServer`` socket, and
file-backed ``SnowgunOptimizationEngine`` instances that simulate process restart.
"""

from __future__ import annotations

import json
import tempfile
import threading
import time
import tracemalloc
import unittest
import urllib.request
from pathlib import Path

from snowgun_opt.http_api import SnowgunRouter, make_snowgun_server
from snowgun_opt.pipeline import SnowgunOptimizationEngine
from snowgun_opt.resort_store import DeliveryConflict

ROOT = Path(__file__).resolve().parents[1]
FIXTURE = json.loads((ROOT / "data" / "snowgun_batches.json").read_text(encoding="utf-8"))["telemetry"]
ZONES = sorted({str(r["piste_zone"]) for r in FIXTURE})
OPERATIONAL_TAGS = [
    r["gun_tag"]
    for r in FIXTURE
    if r.get("gun_tag") and not r.get("idle_gun_slot", False) and int(r["sample_ts"]) <= 1765300000
]


def split_contiguous(rows: list[dict], parts: int) -> list[list[dict]]:
    n = len(rows)
    return [rows[i * n // parts:(i + 1) * n // parts] for i in range(parts)]


def post_json(router: SnowgunRouter, path: str, body: dict) -> tuple[int, dict]:
    return router.dispatch("POST", path, json.dumps(body).encode("utf-8"))


class TestConcurrentSlopeSubmissions(unittest.TestCase):
    def setUp(self) -> None:
        self.engine = SnowgunOptimizationEngine(store_path=":memory:")
        self.router = SnowgunRouter(self.engine)

    def tearDown(self) -> None:
        self.engine.shutdown()

    def test_concurrent_router_rank_all_succeed_with_unique_epochs(self) -> None:
        workers = 8
        barrier = threading.Barrier(workers)
        outcomes: list[tuple[int, dict]] = []
        errors: list[BaseException] = []

        def worker(i: int) -> None:
            zone = ZONES[i % len(ZONES)]
            payload = {
                "telemetry": [r for r in FIXTURE if r["piste_zone"] == zone],
                "batch_span": 2,
                "idem_key": f"conc-router-{i}",
            }
            barrier.wait()
            try:
                code, obj = post_json(self.router, "/api/nozzle/rank", payload)
                outcomes.append((code, obj))
            except BaseException as exc:  # noqa: BLE001 - record every failure
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(workers)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=30)

        self.assertFalse(errors, [repr(e) for e in errors])
        self.assertEqual(len(outcomes), workers)
        self.assertTrue(all(code == 200 for code, _ in outcomes), outcomes)
        snap_keys = [obj["snap_key"] for _, obj in outcomes]
        self.assertEqual(len(set(snap_keys)), workers)
        # Every distinct submission advanced the shared per-policy epoch exactly once.
        self.assertEqual(self.engine.state_overview()["active_epoch"], workers)
        stored = self.engine.store.list_policies()
        self.assertEqual(len(stored), 2)
        top = self.engine.store.current_snapshot("alpine-gen1")
        self.assertIsNotNone(top)
        assert top is not None
        self.assertEqual(top.epoch_seq, workers)

    def test_concurrent_file_db_ranks_over_real_http_socket(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "concurrent.sqlite3"
            engine = SnowgunOptimizationEngine(store_path=db)
            httpd = make_snowgun_server(engine, bind_host="127.0.0.1", bind_port=0)
            port = httpd.server_address[1]
            server_thread = threading.Thread(
                target=httpd.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True
            )
            server_thread.start()
            opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
            base = f"http://127.0.0.1:{port}"
            results: list[int] = []
            errors: list[str] = []
            barrier = threading.Barrier(len(ZONES))

            def worker(zone: str) -> None:
                body = json.dumps(
                    {
                        "telemetry": [r for r in FIXTURE if r["piste_zone"] == zone],
                        "batch_span": 2,
                        "idem_key": f"http-conc-{zone}",
                    }
                ).encode("utf-8")
                req = urllib.request.Request(
                    base + "/api/nozzle/rank", data=body,
                    headers={"Content-Type": "application/json"}, method="POST",
                )
                barrier.wait()
                try:
                    with opener.open(req, timeout=20) as resp:
                        obj = json.loads(resp.read().decode("utf-8"))
                        results.append(resp.status)
                        self.assertIn("top_configs", obj)
                except BaseException as exc:  # noqa: BLE001
                    errors.append(f"{zone}: {type(exc).__name__}: {exc}")

            threads = [threading.Thread(target=worker, args=(z,)) for z in ZONES]
            try:
                for t in threads:
                    t.start()
                for t in threads:
                    t.join(timeout=40)
                self.assertFalse(errors, errors)
                self.assertEqual(sorted(results), [200] * len(ZONES))
                with opener.open(base + "/api/nozzle/state", timeout=10) as resp:
                    state = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(state["active_epoch"], len(ZONES))
            finally:
                httpd.shutdown()
                httpd.server_close()
                server_thread.join(timeout=5)
                engine.shutdown()

    def test_policy_switch_race_never_crosses_generations(self) -> None:
        router = self.router
        engine = self.engine
        errors: list[str] = []
        stop = threading.Event()

        def switcher() -> None:
            gens = ["alpine-gen2", "alpine-gen1"]
            i = 0
            while not stop.is_set():
                try:
                    post_json(router, "/api/nozzle/policy", {"policy_gen": gens[i % 2]})
                except BaseException as exc:  # noqa: BLE001
                    errors.append(f"switch: {type(exc).__name__}: {exc}")
                i += 1
                time.sleep(0.0005)

        switch_thread = threading.Thread(target=switcher, daemon=True)
        switch_thread.start()
        gen_requests = {"alpine-gen1": 0, "alpine-gen2": 0}
        try:
            for i in range(24):
                gen = "alpine-gen1" if i % 2 == 0 else "alpine-gen2"
                gen_requests[gen] += 1
                code, obj = post_json(
                    router,
                    "/api/nozzle/rank",
                    {
                        "telemetry": FIXTURE[:8],
                        "batch_span": 2,
                        "idem_key": f"race-pin-{gen}-{i}",
                        "policy_gen": gen,
                    },
                )
                self.assertEqual(code, 200, obj)
                self.assertEqual(obj["policy_gen"], gen)
        finally:
            stop.set()
            switch_thread.join(timeout=5)
        self.assertFalse(errors, errors[:5])
        # Each generation keeps its own contiguous epoch chain and matching runtime weights.
        for gen, count in gen_requests.items():
            snap = engine.store.current_snapshot(gen)
            self.assertIsNotNone(snap, gen)
            assert snap is not None
            self.assertEqual(snap.epoch_seq, count, gen)
            runtime_accum = engine._runtimes[gen].accum  # noqa: SLF001 - white-box chain check
            self.assertEqual(runtime_accum.epoch_seq, count)
            self.assertEqual(runtime_accum.state_view().coeff_ticks, snap.coeff_ticks)


class TestRestartSegmentedEquivalence(unittest.TestCase):
    def test_segmented_delivery_with_two_restarts_matches_whole_batch_exactly(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "segmented.sqlite3"
            ref_db = Path(tmp) / "whole-ref.sqlite3"
            parts = split_contiguous(FIXTURE, 3)

            engine1 = SnowgunOptimizationEngine(store_path=db)
            first = engine1.submit_delivery_segment(
                batch_id="B-RESUME", segment_index=0, telemetry=parts[0],
                segment_total=3, batch_span=3, expected_slopes=len(ZONES),
                deadline_ts=1765300100,
            )
            self.assertFalse(first["complete"])
            engine1.shutdown()

            engine2 = SnowgunOptimizationEngine(store_path=db)
            self.assertEqual(engine2.state_overview()["active_epoch"], 0)
            second = engine2.submit_delivery_segment(
                batch_id="B-RESUME", segment_index=1, telemetry=parts[1], segment_total=3
            )
            self.assertFalse(second["complete"])
            engine2.shutdown()

            engine3 = SnowgunOptimizationEngine(store_path=db)
            # Re-delivering an already received segment is a no-op replay.
            dup = engine3.submit_delivery_segment(
                batch_id="B-RESUME", segment_index=1, telemetry=parts[1], segment_total=3
            )
            self.assertFalse(dup["segment_created"])
            self.assertEqual(dup["received_segments"], 2)
            # Same index with different payload is rejected as a conflict.
            with self.assertRaises(DeliveryConflict):
                engine3.submit_delivery_segment(
                    batch_id="B-RESUME", segment_index=1, telemetry=parts[0], segment_total=3
                )

            final = engine3.submit_delivery_segment(
                batch_id="B-RESUME", segment_index=2, telemetry=parts[2], segment_total=3
            )
            self.assertEqual(final["delivery"]["status"], "FINALIZED")
            self.assertEqual(final["publish"]["action"], "PUBLISH")
            self.assertEqual(final["publish"]["reason_code"], "ALL_PARTS_RECEIVED")

            reference = SnowgunOptimizationEngine(store_path=ref_db)
            whole = reference.optimize_stream(FIXTURE, batch_span=3, idem_key="whole-reference")
            ref_snap = reference.store.current_snapshot("alpine-gen1")

            seg_snap = engine3.store.current_snapshot("alpine-gen1")
            self.assertIsNotNone(seg_snap)
            self.assertIsNotNone(ref_snap)
            assert seg_snap is not None and ref_snap is not None

            # Ranking sequence (tags + positions) and rounded weight payload identical...
            self.assertEqual(
                [(c["rank"], c["gun_tag"]) for c in final["top_configs"]],
                [(c["rank"], c["gun_tag"]) for c in whole["top_configs"]],
            )
            self.assertEqual(
                [c["gun_tag"] for c in final["top_configs"]],
                [c["gun_tag"] for c in whole["top_configs"]],
            )
            self.assertEqual(final["updated_coeffs"], whole["updated_coeffs"])
            # ...and exact 10^12 tick weights/epoch from the durable snapshots.
            self.assertEqual(seg_snap.coeff_ticks, ref_snap.coeff_ticks)
            self.assertEqual(seg_snap.epoch_seq, ref_snap.epoch_seq, 1)

            # Repeated resume after finalization returns the stored envelope without a new step.
            resumed = engine3.resume_delivery_batch("B-RESUME")
            self.assertTrue(resumed["resumed"])
            self.assertEqual(resumed["updated_coeffs"], whole["updated_coeffs"])
            self.assertEqual(
                engine3.store.current_snapshot("alpine-gen1").epoch_seq, 1  # type: ignore[union-attr]
            )

            decisions = engine3.list_publish_decisions(batch_id="B-RESUME")
            self.assertEqual(len(decisions), 1)
            self.assertEqual(decisions[0]["action"], "PUBLISH")
            self.assertIn("coverage_ratio", decisions[0]["basis"])
            board = engine3.latest_leaderboard(batch_id="B-RESUME")
            self.assertTrue(board["published"])
            self.assertEqual(
                [c["gun_tag"] for c in board["leaderboard"]],
                [c["gun_tag"] for c in whole["top_configs"]],
            )
            engine3.shutdown()
            reference.shutdown()

    def test_restart_recovers_plain_rank_epoch_and_avoids_snap_key_collision(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "plain.sqlite3"
            engine1 = SnowgunOptimizationEngine(store_path=db)
            first = engine1.optimize_stream(FIXTURE, batch_span=3, idem_key="rank-1")
            self.assertEqual(engine1.state_overview()["active_epoch"], 1)
            engine1.shutdown()

            engine2 = SnowgunOptimizationEngine(store_path=db)
            # Progress (epoch + weights) is recovered from the committed snapshot.
            self.assertEqual(engine2.state_overview()["active_epoch"], 1)
            snap = engine2.store.current_snapshot("alpine-gen1")
            self.assertIsNotNone(snap)
            # Same canonical stream with a new idem key after restart must not collide on snap_key.
            second = engine2.optimize_stream(FIXTURE, batch_span=3, idem_key="rank-2")
            self.assertEqual(second["policy_gen"], "alpine-gen1")
            self.assertEqual(engine2.state_overview()["active_epoch"], 2)
            # Replaying the original idem key returns the cached receipt.
            replay = engine2.optimize_stream(FIXTURE, batch_span=3, idem_key="rank-1")
            self.assertTrue(replay["was_cached"])
            engine2.shutdown()

    def test_batch_policy_pin_survives_switch_and_restart(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "pin.sqlite3"
            ref_db = Path(tmp) / "pin-ref.sqlite3"
            parts = split_contiguous(FIXTURE, 2)

            engine1 = SnowgunOptimizationEngine(store_path=db)
            engine1.submit_delivery_segment(
                batch_id="B-PIN", segment_index=0, telemetry=parts[0],
                segment_total=2, policy_gen="alpine-gen1",
            )
            engine1.shutdown()

            engine2 = SnowgunOptimizationEngine(store_path=db)
            switched = engine2.activate_generation("alpine-gen2")
            self.assertEqual(switched["policy_gen"], "alpine-gen2")
            # The second segment carries no explicit policy: the batch pin (gen1) wins.
            out = engine2.submit_delivery_segment(
                batch_id="B-PIN", segment_index=1, telemetry=parts[1], segment_total=2
            )
            self.assertEqual(out["policy_gen"], "alpine-gen1")
            self.assertEqual(out["publish"]["policy_gen"], "alpine-gen1")
            self.assertIsNone(engine2.store.current_snapshot("alpine-gen2"))
            with self.assertRaises(DeliveryConflict):
                engine2.submit_delivery_segment(
                    batch_id="B-PIN", segment_index=9, telemetry=parts[0], policy_gen="alpine-gen2"
                )

            reference = SnowgunOptimizationEngine(store_path=ref_db)
            whole = reference.optimize_stream(FIXTURE, batch_span=3, idem_key="pin-ref",
                                               policy_gen="alpine-gen1")
            self.assertEqual(out["updated_coeffs"], whole["updated_coeffs"])
            self.assertEqual(
                [c["gun_tag"] for c in out["top_configs"]],
                [c["gun_tag"] for c in whole["top_configs"]],
            )
            engine2.shutdown()
            reference.shutdown()


class TestPublishGateDecisionChain(unittest.TestCase):
    def test_hold_quorum_supersede_and_complete_chain_is_audited(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            engine = SnowgunOptimizationEngine(store_path=Path(tmp) / "publish.sqlite3")
            ref_db = Path(tmp) / "publish-ref.sqlite3"
            parts = split_contiguous(FIXTURE, 4)
            bid = "B-PUBLISH"
            for i in range(2):
                engine.submit_delivery_segment(
                    batch_id=bid, segment_index=i, telemetry=parts[i],
                    segment_total=4, auto_finalize=False,
                )

            hold = engine.decide_publish(batch_id=bid, now_ts=1000, deadline_ts=2000)
            self.assertEqual(hold["action"], "HOLD")
            self.assertEqual(hold["reason_code"], "WAITING_FOR_DEADLINE")

            partial = engine.decide_publish(batch_id=bid, now_ts=2000, deadline_ts=2000)
            self.assertEqual(partial["action"], "PUBLISH")
            self.assertEqual(partial["reason_code"], "DEADLINE_PARTIAL")
            self.assertEqual(partial["decision"]["board_revision"], 1)

            engine.submit_delivery_segment(
                batch_id=bid, segment_index=2, telemetry=parts[2],
                segment_total=4, auto_finalize=False,
            )
            supersede = engine.decide_publish(batch_id=bid, now_ts=3000, deadline_ts=9999)
            self.assertEqual(supersede["action"], "PUBLISH")
            self.assertEqual(supersede["reason_code"], "LATE_DATA_SUPERSEDE")
            self.assertIsNotNone(supersede["decision"]["supersedes_decision_id"])

            final = engine.submit_delivery_segment(
                batch_id=bid, segment_index=3, telemetry=parts[3], segment_total=4
            )
            self.assertEqual(final["publish"]["reason_code"], "ALL_PARTS_RECEIVED")

            chain = engine.list_publish_decisions(batch_id=bid)
            self.assertEqual([d["revision"] for d in chain], [1, 2, 3, 4])
            self.assertEqual(
                [(d["action"], d["reason_code"], d["board_revision"]) for d in chain],
                [
                    ("HOLD", "WAITING_FOR_DEADLINE", 0),
                    ("PUBLISH", "DEADLINE_PARTIAL", 1),
                    ("PUBLISH", "LATE_DATA_SUPERSEDE", 2),
                    ("PUBLISH", "ALL_PARTS_RECEIVED", 3),
                ],
            )
            self.assertTrue(all(d["basis"].get("board_digest") for d in chain))
            self.assertTrue(all("top_configs" in d["basis"] for d in chain if d["action"] == "PUBLISH"))

            reference = SnowgunOptimizationEngine(store_path=ref_db)
            whole = reference.optimize_stream(FIXTURE, batch_span=3, idem_key="pub-ref")
            board = engine.latest_leaderboard(batch_id=bid)
            self.assertEqual(
                [c["gun_tag"] for c in board["leaderboard"]],
                [c["gun_tag"] for c in whole["top_configs"]],
            )
            engine.shutdown()
            reference.shutdown()

    def test_publish_decisions_survive_restart(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "pub-restart.sqlite3"
            engine1 = SnowgunOptimizationEngine(store_path=db)
            engine1.decide_publish(
                board_key="BOARD-RESTORE", policy_gen="alpine-gen1",
                telemetry=FIXTURE, now_ts=100, persist=True,
            )
            engine1.shutdown()
            engine2 = SnowgunOptimizationEngine(store_path=db)
            decisions = engine2.list_publish_decisions(board_key="BOARD-RESTORE")
            self.assertEqual(len(decisions), 1)
            self.assertEqual(decisions[0]["action"], "PUBLISH")
            board = engine2.latest_leaderboard(board_key="BOARD-RESTORE")
            self.assertTrue(board["published"])
            self.assertEqual(len(board["leaderboard"]), len(OPERATIONAL_TAGS))
            engine2.shutdown()


class TestDeliveryHttpContract(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.engine = SnowgunOptimizationEngine(store_path=Path(self.tmp.name) / "api.sqlite3")
        self.router = SnowgunRouter(self.engine)

    def tearDown(self) -> None:
        self.engine.shutdown()
        self.tmp.cleanup()

    def test_delivery_endpoints_aliases_query_and_rank_extension(self) -> None:
        parts = split_contiguous(FIXTURE, 2)
        code1, body1 = post_json(
            self.router, "/api/nozzle/delivery/segment",
            {"batch_id": "B-HTTP", "segment_index": 0, "segment_total": 2,
             "telemetry": parts[0], "batch_span": 3},
        )
        self.assertEqual(code1, 200)
        self.assertFalse(body1["complete"])

        # Alias route + chunk_index field naming.
        code_alias, alias_body = self.router.dispatch(
            "POST", "/api/nozzle/batch/segment",
            json.dumps({"batch_id": "B-HTTP", "chunk_index": 1, "chunk_total": 2,
                         "telemetry": parts[1], "batch_span": 3}).encode("utf-8"),
        )
        self.assertEqual(code_alias, 200)
        self.assertEqual(alias_body["delivery"]["status"], "FINALIZED")
        self.assertEqual(len(alias_body["top_configs"]), len(OPERATIONAL_TAGS))

        code_get, batch = self.router.dispatch(
            "GET", "/api/nozzle/delivery/batch?batch_id=B-HTTP&include_items=true"
        )
        self.assertEqual(code_get, 200)
        self.assertEqual(len(batch["segments"]), 2)
        self.assertIsNotNone(batch["result"])

        code_lb, lb = self.router.dispatch("GET", "/api/nozzle/leaderboard?batch_id=B-HTTP")
        self.assertEqual(code_lb, 200)
        self.assertTrue(lb["published"])

        code_hist, hist = self.router.dispatch(
            "GET", "/api/nozzle/publish/decisions?batch_id=B-HTTP"
        )
        self.assertEqual(code_hist, 200)
        self.assertGreaterEqual(len(hist["decisions"]), 1)

        # The existing /api/nozzle/rank accepts segmented fields and routes to delivery.
        code_rank, rank_body = post_json(
            self.router, "/api/nozzle/rank",
            {"batch_id": "B-RANK-EXT", "segment_index": 0, "segment_total": 1,
             "telemetry": FIXTURE, "batch_span": 3},
        )
        self.assertEqual(code_rank, 200)
        self.assertEqual(rank_body["delivery"]["batch_id"], "B-RANK-EXT")
        self.assertEqual(rank_body["delivery"]["status"], "FINALIZED")

        _code_routes, routes = self.router.dispatch("GET", "/routes")
        paths = {ep["path"] for ep in routes["endpoints"]}
        for path in (
            "/api/nozzle/delivery/segment",
            "/api/nozzle/delivery/finalize",
            "/api/nozzle/delivery/resume",
            "/api/nozzle/publish/decide",
            "/api/nozzle/publish/decisions",
            "/api/nozzle/leaderboard",
        ):
            self.assertIn(path, paths)

    def test_publish_decide_endpoint_persists_decision(self) -> None:
        code, body = post_json(
            self.router, "/api/nozzle/publish/decide",
            {"board_key": "B-ADHOC", "telemetry": FIXTURE, "now_ts": 1000,
             "deadline_ts": 1000, "min_coverage": 0.0},
        )
        self.assertEqual(code, 200)
        self.assertEqual(body["action"], "PUBLISH")
        self.assertIsNotNone(body["decision"]["decision_id"])
        code2, hist = self.router.dispatch(
            "GET", "/api/nozzle/publish/decisions?board_key=B-ADHOC"
        )
        self.assertEqual(code2, 200)
        self.assertEqual(len(hist["decisions"]), 1)


class TestConcurrencyPerformanceGuard(unittest.TestCase):
    def test_many_concurrent_ranks_finish_fast_with_bounded_traced_memory(self) -> None:
        synth = [
            {
                "gun_tag": f"SG-B-{i:05d}", "piste_zone": f"ZONE-{i % 5}",
                "nozzle_ring": "ring-4x12",
                "sample_ts": 1765300000 - (i % 1000) - 1,
                "wetbulb_c": -8.0 + (i % 13) * 0.45,
                "water_air_ratio": 0.50 + (i % 9) * 0.03,
                "nucleator_mm": 1.10 + (i % 7) * 0.08,
                "plume_throw_m": 24.0 + (i % 11) * 1.1,
                "freeze_risk": 0.05 + (i % 4) * 0.04,
                "snow_yield_label": 0.70 + (i % 6) * 0.04,
                "idle_gun_slot": False,
            }
            for i in range(120)
        ]
        engine = SnowgunOptimizationEngine(store_path=":memory:")
        router = SnowgunRouter(engine)
        workers = 12
        barrier = threading.Barrier(workers)
        codes: list[int] = []
        errors: list[str] = []

        def worker(i: int) -> None:
            body = {"telemetry": synth, "batch_span": 8, "idem_key": f"perf-guard-{i}"}
            barrier.wait()
            try:
                code, obj = post_json(router, "/api/nozzle/rank", body)
                codes.append(code)
                if code != 200:
                    errors.append(str(obj))
            except BaseException as exc:  # noqa: BLE001
                errors.append(repr(exc))

        tracemalloc.start()
        started = time.perf_counter()
        threads = [threading.Thread(target=worker, args=(i,)) for i in range(workers)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=30)
        elapsed = time.perf_counter() - started
        _current, peak_bytes = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        engine.shutdown()

        self.assertFalse(errors, errors[:3])
        self.assertEqual(len(codes), workers)
        self.assertTrue(all(c == 200 for c in codes))
        # Generous budgets that still catch serialization stalls or memory leaks.
        self.assertLess(elapsed, 20.0, f"concurrent elapsed {elapsed:.2f}s")
        self.assertLess(peak_bytes, 64 * 1024 * 1024, f"peak traced {peak_bytes / 1024 / 1024:.1f} MiB")


if __name__ == "__main__":
    unittest.main()
