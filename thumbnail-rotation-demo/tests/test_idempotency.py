#!/usr/bin/env python3
"""Fast in-process checks for ingestion idempotency, pause staging and
Prometheus rendering. Runs against a throwaway SQLite database.

Run: .venv/bin/python tests/test_idempotency.py
"""
from __future__ import annotations

import os
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from fastapi.testclient import TestClient

_tmp = Path(tempfile.mkdtemp(prefix="thumb-unit-"))
os.environ["DATA_DIR"] = str(_tmp / "data")
os.environ["THUMB_DIR"] = str(_tmp / "thumbnails")
os.environ["DB_PATH"] = str(_tmp / "data" / "test.db")

from app import db  # noqa: E402
from app.collector import app  # noqa: E402


def main() -> int:
    db.init_db()
    failures: list[str] = []

    def check(name: str, cond: bool, detail: str = "") -> None:
        print(("  ✓ " if cond else "  ✗ ") + name + (f"  [{detail}]" if detail else ""))
        if not cond:
            failures.append(name)

    with TestClient(app) as client:
        def report(event_id: str, gen: str = "g1", task: str = "t1", seq: int = 1):
            return client.post("/api/reports", json={
                "event_id": event_id, "generation": gen, "task_id": task, "seq": seq,
                "worker_name": "thumb-worker", "kind": "normal",
                "thumb_url": f"/thumbnails/{task}.jpg", "ts": 1.0,
            })

        r = report("g1:t1:success")
        check("首条上报 accepted 且入账", r.json()["result"] == "accepted" and r.json()["counted"] is True)

        r = report("g1:t1:success")
        check("完全相同的补发返回 duplicate", r.json()["result"] == "duplicate")

        metrics = client.get("/metrics").text
        check("metrics 总量=1", 'thumbnail_success_total{worker="thumb-worker"} 1' in metrics)
        check("重复计数指标>=1", "thumbnail_report_duplicate_hits_total 1" in metrics)

        r = client.post("/api/control/pause", json={"paused": True}).json()
        check("暂停生效", r["paused"] is True)

        r = report("g1:t2:success", task="t2", seq=2)
        check("暂停期间新上报 accepted 但 staged",
              r.json()["result"] == "accepted" and r.json()["staged"] is True
              and r.json()["counted"] is False)

        metrics = client.get("/metrics").text
        check("暂停期间 metrics 总量仍为 1（冻结）",
              'thumbnail_success_total{worker="thumb-worker"} 1' in metrics)
        check("metrics 暂停 gauge=1", "thumbnail_collection_paused 1" in metrics)
        check("metrics 暂存 gauge=1", "thumbnail_reports_staged 1" in metrics)

        # Duplicate of a staged event must stay a duplicate and not create rows.
        r = report("g1:t2:success", task="t2", seq=2)
        check("暂存事件重发仍为 duplicate", r.json()["result"] == "duplicate"
              and r.json()["staged"] is True)
        check("暂存重复不改变暂存条数", client.get("/api/state").json()["staged_total"] == 1)

        # Old generation exits and declares its final count (2 events so far).
        client.post("/api/generations/register", json={
            "generation": "g1", "worker_name": "thumb-worker", "pid": 1234})
        client.post("/api/generations/finalize", json={
            "generation": "g1", "declared_success": 2, "exit_code": 0})
        snap = client.get("/api/state").json()
        g1 = next(g for g in snap["generations"] if g["id"] == "g1")
        check("退出时未恢复：g1 未补齐（booked=1 staged=1）",
              g1["state"] == "exited" and g1["caught_up"] is False
              and g1["booked"] == 1 and g1["staged_count"] == 1)

        r = client.post("/api/control/pause", json={"paused": False}).json()
        check("恢复时一次性补齐 1 条", r["applied_on_resume"] == 1)

        snap = client.get("/api/state").json()
        g1 = next(g for g in snap["generations"] if g["id"] == "g1")
        check("恢复后 g1 计数补齐", g1["caught_up"] is True and g1["booked"] == 2)
        check("恢复后全局总量=2", snap["total_success"] == 2)
        metrics = client.get("/metrics").text
        check("恢复后 metrics 总量=2 且暂停 gauge=0",
              'thumbnail_success_total{worker="thumb-worker"} 2' in metrics
              and "thumbnail_collection_paused 0" in metrics)

        # A genuinely late FIRST-TIME event for an exited generation is still
        # accepted exactly once (additive), and a retry stays idempotent.
        r = report("g1:t3-late:success", task="t3-late", seq=3)
        check("旧代退出后的迟到新事件仍可入账", r.json()["result"] == "accepted"
              and r.json()["counted"] is True)
        r = report("g1:t3-late:success", task="t3-late", seq=3)
        check("迟到事件重发 duplicate", r.json()["result"] == "duplicate")
        check("总量=3 且重复命中累计=3（t1/t2/t3 各重发一次）",
              client.get("/api/state").json()["total_success"] == 3
              and client.get("/api/state").json()["duplicate_hits"] == 3)

        # Task queue atomic claim + completion through the API.
        d = client.post("/api/tasks/dispatch",
                        json={"kind": "delayed", "count": 1, "work_seconds": 0}).json()
        tid = d["tasks"][0]["id"]
        claim = client.post("/api/tasks/claim", json={"generation": "g2"}).json()["task"]
        check("claim 领到刚派发的任务", claim is not None and claim["id"] == tid)
        claim2 = client.post("/api/tasks/claim", json={"generation": "g2"}).json()["task"]
        check("队列空后再领返回 null", claim2 is None)
        client.post("/api/tasks/complete", json={
            "task_id": tid, "generation": "g2", "thumb_url": f"/thumbnails/{tid}.jpg"})
        t = client.get("/api/tasks/recent").json()["tasks"][0]
        check("任务完成状态落库", t["status"] == "done" and t["claimed_by"] == "g2")

        # ---------------------------------------------------------- liveness
        print("\n-- 存活指标（只认监管器观测，不信心跳/计数） --")
        # g2 has claimed tasks above but was never registered; register it so
        # it appears in the generations table, then drive observations here.
        client.post("/api/generations/register", json={
            "generation": "g2", "worker_name": "thumb-worker", "pid": 1002})
        now = time.time()
        db.record_supervisor_observation({
            "boot_id": "unit-boot",
            "current_id": "g2",
            "worker_name": "thumb-worker",
            "generations": [
                {"id": "g1", "pid": 1001, "alive": False, "exit_code": 0,
                 "stop_requested": True, "started_at": now - 10},
                {"id": "g2", "pid": 1002, "alive": True, "exit_code": None,
                 "stop_requested": False, "started_at": now},
            ],
        })
        metrics = client.get("/metrics").text
        check("确认退出代次存活指标=0",
              "thumbnail_generation_process_alive{generation=\"g1\"} 0" in metrics)
        check("监管器确认存活代次存活指标=1",
              "thumbnail_generation_process_alive{generation=\"g2\"} 1" in metrics)
        check("监管器可达 gauge=1", "thumbnail_supervisor_reachable 1" in metrics)

        g1 = next(g for g in client.get("/api/state").json()["generations"]
                  if g["id"] == "g1")
        check("退出后网页存活列为已退出并带退出码",
              g1["process_alive"] is False and g1["liveness"] == "exited"
              and g1["supervisor_exit_code"] == 0)

        # Age out the alive observation without touching the confirmed exit.
        with db.db() as conn:
            conn.execute(
                "UPDATE liveness SET observed_at=? WHERE generation='g2'",
                (now - 30,),
            )
        metrics = client.get("/metrics").text
        check("存活观测过期后代次行被省略（不是 0、也不是 1）",
              "thumbnail_generation_process_alive{generation=\"g2\"}" not in metrics)
        check("过期不影响已确认退出的 g1=0",
              "thumbnail_generation_process_alive{generation=\"g1\"} 0" in metrics)
        snap = client.get("/api/state").json()
        g2 = next(g for g in snap["generations"] if g["id"] == "g2")
        check("网页对过期未确认代次标为未知（process_alive=null）",
              g2["process_alive"] is None and g2["liveness"] == "unknown")

        # Supervisor restart: a new snapshot without old generations must not
        # resurrect or erase confirmed exits.
        for gid, pid in (("g3", 1003), ("g4", 1004)):
            client.post("/api/generations/register", json={
                "generation": gid, "worker_name": "thumb-worker", "pid": pid})
        db.record_supervisor_observation({
            "boot_id": "unit-boot-2", "current_id": "g3", "worker_name": "thumb-worker",
            "generations": [{"id": "g3", "pid": 1003, "alive": True}],
        })
        db.record_supervisor_observation({"boot_id": "unit-boot-2",
                                          "generations": [{"id": "g4", "alive": True}]})
        metrics = client.get("/metrics").text
        check("监管器重启后已确认退出的 g1 仍报 0",
              "thumbnail_generation_process_alive{generation=\"g1\"} 0" in metrics)
        check("监管器重启未观测的旧代仍省略（不臆造存活）",
              "thumbnail_generation_process_alive{generation=\"g2\"}" not in metrics)
        check("新代 g3 存活=1",
              "thumbnail_generation_process_alive{generation=\"g3\"} 1" in metrics)

        # Unreachable supervisor only ages rows; it never flips a confirmed
        # exit or touches success counters.
        db.record_supervisor_observation(None, "connection refused")
        with db.db() as conn:
            conn.execute(
                "UPDATE liveness SET observed_at=? WHERE generation='g3'", (now - 30,)
            )
        metrics = client.get("/metrics").text
        check("监管器失联时 g1 仍报 0", "thumbnail_generation_process_alive{generation=\"g1\"} 0" in metrics)
        check("监管器失联时存活行省略、可达 gauge=0",
              "thumbnail_generation_process_alive{generation=\"g3\"}" not in metrics
              and "thumbnail_supervisor_reachable 0" in metrics)
        check("监管器失联时成功件数照常提供（仍为 3）",
              'thumbnail_success_total{worker="thumb-worker"} 3' in metrics)

        # Heartbeats alone must not make a generation "alive".
        db.register_generation("g9", "thumb-worker", 1999)
        client.post("/api/generations/heartbeat", json={
            "generation": "g9", "pid": 1999, "state": "running",
            "in_flight": 1, "completed": 4})
        db.record_supervisor_observation(None, "connection refused")
        metrics = client.get("/metrics").text
        check("只有心跳、无监管器观测的代次不报存活（行省略）",
              "thumbnail_generation_process_alive{generation=\"g9\"}" not in metrics)

    # Durability: a fresh snapshot through the same file-backed DB reads totals.
    check("SQLite 持久化：重新读取总量仍为 3", db.snapshot()["total_success"] == 3)

    print("\n" + ("全部单元检查通过 ✅" if not failures else f"失败 {len(failures)} 项: {failures} ❌"))
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
