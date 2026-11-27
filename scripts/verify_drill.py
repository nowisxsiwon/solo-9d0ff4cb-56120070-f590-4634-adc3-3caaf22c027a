#!/usr/bin/env python3
"""End-to-end drill check: slow block and simulated write failure.

Runs both scenarios through the Flask routes with an in-process test client
(no server needed) and prints what happened.  Exit code 0 only if every check
passes.

    python scripts/verify_drill.py
"""

from __future__ import annotations

import gzip
import hashlib
import json
import sys
import tempfile
import time
import zlib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import app as app_module  # noqa: E402
from compressor import (  # noqa: E402
    BLOCK_COUNT,
    MAX_STAGED,
    SAMPLE,
)

SAMPLE_SHA = hashlib.sha256(SAMPLE).hexdigest()
failures: list[str] = []


def check(label: str, ok: bool, detail: str = "") -> None:
    mark = "PASS" if ok else "FAIL"
    print(f"  [{mark}] {label}" + (f" — {detail}" if detail else ""))
    if not ok:
        failures.append(label)


def wait(client, job_id: str, timeout: float = 60.0) -> tuple[dict, int]:
    deadline = time.monotonic() + timeout
    observed_peak = 0
    samples = 0
    while time.monotonic() < deadline:
        snapshot = client.get(f"/api/jobs/{job_id}").get_json()
        observed_peak = max(observed_peak, snapshot["staging_now"])
        samples += 1
        if snapshot["state"] != "running":
            return snapshot, observed_peak
        time.sleep(0.02)
    raise RuntimeError("job did not finish in time")


def scenario_slow_block(client) -> dict:
    print("\n== 场景 A：块 3 拖慢 700ms（后块先压好，写入仍按原序） ==")
    created = client.post(
        "/api/jobs",
        json={
            "level": 6,
            "base_delay_ms": 80,
            "slow_blocks": {"3": 700},
        },
    )
    if created.status_code != 201:
        check("作业创建", False, json.dumps(created.get_json(), ensure_ascii=False))
        return {}
    snap, observed_peak = wait(client, created.get_json()["job_id"])
    print("  compressed_order:", snap["compressed_order"])
    print("  written_order   :", snap["written_order"])
    print(
        "  staging_peak(server):",
        snap["staging_peak"],
        "| staging_now peak(polled):",
        observed_peak,
    )

    check("作业完成", snap["state"] == "complete", str(snap.get("error")))
    check(
        "写入严格按原块序 0–15",
        snap["written_order"] == list(range(BLOCK_COUNT)),
        f"written_count={snap['written_count']}",
    )
    rank3 = snap["compressed_rank"].get("3")
    rank4 = snap["compressed_rank"].get("4")
    check(
        "后块 4 先于慢块 3 压好",
        rank4 < rank3,
        f"压完排名：块4=#{rank4} 块3=#{rank3}",
    )
    check(
        "慢块 3 虽然后压好，但仍先于块 4 写出",
        snap["written_order"].index(3) < snap["written_order"].index(4),
        f"写序排名：块3=#{snap['written_rank']['3']} 块4=#{snap['written_rank']['4']}",
    )
    check(
        "暂存峰值 ≤ 2（含线程内未交出的块）",
        snap["staging_peak"] <= MAX_STAGED and observed_peak <= MAX_STAGED,
        f"server={snap['staging_peak']} polled={observed_peak}",
    )
    check(
        "每次写入时的暂存数 ≤ 2",
        all(e["staged_at_write"] <= MAX_STAGED for e in snap["write_events"]),
    )

    download = client.get(f"/api/jobs/{snap['job_id']}/download")
    check("下载返回 200", download.status_code == 200, f"HTTP {download.status_code}")
    data = gzip.decompress(download.data)
    sha = hashlib.sha256(data).hexdigest()
    check("解压后与内置样例逐字节一致", data == SAMPLE, f"sha256={sha[:16]}…")
    check("解压后 sha256 与样例一致", sha == SAMPLE_SHA)
    check(
        "gzip 尾部 ISIZE 等于原样例长度",
        int.from_bytes(download.data[-4:], "little") == len(SAMPLE),
    )
    check(
        "gzip 尾部 CRC32 等于原样例 CRC32",
        int.from_bytes(download.data[-8:-4], "little")
        == zlib.crc32(SAMPLE) & 0xFFFFFFFF,
    )
    check("下载响应带 Content-Length", "Content-Length" in download.headers)
    return snap


def scenario_write_failure(client) -> dict:
    print("\n== 场景 B：第 5 次块写入时模拟写盘失败 ==")
    created = client.post(
        "/api/jobs",
        json={
            "level": 6,
            "base_delay_ms": 60,
            "slow_blocks": {"2": 400},
            "fail_write_at": 5,
        },
    )
    if created.status_code != 201:
        check("作业创建", False, json.dumps(created.get_json(), ensure_ascii=False))
        return {}
    job_id = created.get_json()["job_id"]
    snap, observed_peak = wait(client, job_id)
    print("  state:", snap["state"])
    print("  error:", snap["error"])
    print("  written_order:", snap["written_order"])

    check("作业状态为 failed", snap["state"] == "failed")
    check("错误信息包含写盘失败原因", "写盘失败" in (snap["error"] or ""), snap.get("error") or "")
    check("只写出了失败点之前的块", snap["written_order"] == [0, 1, 2, 3])
    check("页面不可下载", snap["download_ready"] is False and snap["download_url"] is None)
    check("暂存已释放", snap["staging_now"] == 0, f"staging_now={snap['staging_now']}")

    download = client.get(f"/api/jobs/{job_id}/download")
    check("下载接口拒绝残包", download.status_code == 409, f"HTTP {download.status_code}")

    job_dir = app_module.manager.get(job_id).job_dir
    leftovers = sorted(p.name for p in job_dir.iterdir()) if job_dir.exists() else []
    check("产物目录无残留文件", leftovers == [], str(leftovers))
    check("暂存峰值未超限", snap["staging_peak"] <= MAX_STAGED,
          f"peak={snap['staging_peak']} polled={observed_peak}")
    return snap


def scenario_slow_compression(client) -> dict:
    print("\n== 场景 C：块 0 拖慢 700ms（两个压缩位一起空等，只算一份） ==")
    created = client.post(
        "/api/jobs",
        json={"level": 1, "slow_blocks": {"0": 700}},
    )
    if created.status_code != 201:
        check("作业创建", False, json.dumps(created.get_json(), ensure_ascii=False))
        return {}
    snap, observed_peak = wait(client, created.get_json()["job_id"])
    wait_stats = snap["slot_wait"]
    print("  state:", snap["state"])
    print("  by_reason:", wait_stats["by_reason"])
    print("  by_block :", wait_stats["by_block"])

    compressing = wait_stats["by_reason"]["compressing"]
    check("作业完成", snap["state"] == "complete", str(snap.get("error")))
    check(
        "空等归因到「块 0 · 还在压缩」",
        {"block": 0, "reason": "compressing"}
        in [{"block": r["block"], "reason": r["reason"]} for r in wait_stats["by_block"]],
        str(wait_stats["by_block"]),
    )
    check(
        "压缩位空等 ≈ 慢块时长（约 0.7s）",
        0.5 <= compressing <= 1.0,
        f"compressing={compressing:.3f}s",
    )
    check(
        "两位同时空等只计一份（总时长 < 2 × 0.7s）",
        wait_stats["total"] < 1.4,
        f"total={wait_stats['total']:.3f}s",
    )
    check("暂存峰值 ≤ 2", snap["staging_peak"] <= MAX_STAGED, f"peak={snap['staging_peak']}")
    download = client.get(f"/api/jobs/{snap['job_id']}/download")
    check(
        "产物解压后与样例一致",
        download.status_code == 200 and gzip.decompress(download.data) == SAMPLE,
    )
    return snap


def scenario_slow_write(client) -> dict:
    print("\n== 场景 D：块 0 写入拖慢 800ms（两个压缩位等写入器） ==")
    created = client.post(
        "/api/jobs",
        json={"level": 1, "slow_write_blocks": {"0": 800}},
    )
    if created.status_code != 201:
        check("作业创建", False, json.dumps(created.get_json(), ensure_ascii=False))
        return {}
    job_id = created.get_json()["job_id"]
    snap, observed_peak = wait(client, job_id)
    wait_stats = snap["slot_wait"]
    print("  state:", snap["state"])
    print("  written_order:", snap["written_order"])
    print("  by_reason:", wait_stats["by_reason"])
    print("  by_block :", wait_stats["by_block"])

    rows = [{"block": r["block"], "reason": r["reason"]} for r in wait_stats["by_block"]]
    check("作业完成", snap["state"] == "complete", str(snap.get("error")))
    check(
        "空等归因到「块 0 · 正在写盘」",
        {"block": 0, "reason": "writing"} in rows,
        str(rows),
    )
    check(
        "写盘空等 ≈ 0.8s",
        wait_stats["by_reason"]["writing"] >= 0.6,
        f"writing={wait_stats['by_reason']['writing']:.3f}s",
    )
    check(
        "慢写盘期间仍有在途块占满名额",
        snap["inflight_peak"] == MAX_STAGED,
        f"inflight_peak={snap['inflight_peak']}",
    )
    check(
        "写入仍按原块序",
        snap["written_order"] == list(range(BLOCK_COUNT)),
    )
    download = client.get(f"/api/jobs/{job_id}/download")
    check(
        "产物解压后与样例一致",
        download.status_code == 200 and gzip.decompress(download.data) == SAMPLE,
    )
    return snap


def scenario_cancel_mid_write(client) -> dict:
    print("\n== 场景 E：慢写盘途中取消（统计截在结束那一刻） ==")
    created = client.post(
        "/api/jobs",
        json={"level": 1, "slow_write_blocks": {"0": 3000}},
    )
    if created.status_code != 201:
        check("作业创建", False, json.dumps(created.get_json(), ensure_ascii=False))
        return {}
    job_id = created.get_json()["job_id"]

    saw_writing_wait = False
    for _ in range(200):
        snap = client.get(f"/api/jobs/{job_id}").get_json()
        active = snap["slot_wait"]["active"]
        if active and active["reason"] == "writing":
            saw_writing_wait = True
            break
        time.sleep(0.02)
    check("取消前观察到「正在写盘」空等", saw_writing_wait, str(active))

    cancelled = client.post(f"/api/jobs/{job_id}/cancel")
    check("取消请求成功", cancelled.status_code == 200, f"HTTP {cancelled.status_code}")
    snap = cancelled.get_json()
    frozen = snap["slot_wait"]
    check("作业状态为 cancelled", snap["state"] == "cancelled")
    check("结束后不再有活动空等段", frozen["active"] is None, str(frozen["active"]))
    check("结束后不再累积", frozen["by_reason"]["writing"] > 0, str(frozen["by_reason"]))

    time.sleep(0.3)
    later = client.get(f"/api/jobs/{job_id}").get_json()["slot_wait"]
    check(
        "取消后统计定格（0.3s 后数值不变）",
        later == frozen,
        f"before={frozen['total']} after={later['total']}",
    )
    check("取消后暂存已释放", snap["staging_now"] == 0)
    check("取消后不可下载", snap["download_ready"] is False)
    check(
        "取消后下载接口 409",
        client.get(f"/api/jobs/{job_id}/download").status_code == 409,
    )
    job_dir = app_module.manager.get(job_id).job_dir
    leftovers = sorted(p.name for p in job_dir.iterdir()) if job_dir.exists() else []
    check("产物目录无残留文件", leftovers == [], str(leftovers))
    return snap


def main() -> int:
    tmp = Path(tempfile.mkdtemp(prefix="drill-verify-"))
    app_module.manager = app_module._prepare_data_dir(tmp)
    app_module.app.config.update(TESTING=True)

    with app_module.app.test_client() as client:
        meta = client.get("/api/meta").get_json()
        print("== 元信息 ==")
        print(
            f"  {meta['block_count']} 块 × {meta['block_size']} B = "
            f"{meta['total_size']} B，压缩位 {meta['compress_slots']}，"
            f"暂存上限 {meta['max_staged']}"
        )
        print("  样例 sha256:", meta["sample_sha256"])
        check("样例 sha256 与内置样例一致", meta["sample_sha256"] == SAMPLE_SHA)

        scenario_slow_block(client)
        scenario_write_failure(client)
        scenario_slow_compression(client)
        scenario_slow_write(client)
        scenario_cancel_mid_write(client)

    print("\n== 结果 ==")
    if failures:
        print(f"FAIL：{len(failures)} 项未通过：")
        for item in failures:
            print("  -", item)
        return 1
    print("全部检查通过。")
    print("临时数据目录：", tmp)
    return 0


if __name__ == "__main__":
    sys.exit(main())
