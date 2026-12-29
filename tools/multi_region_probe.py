#!/usr/bin/env python3
"""多地区代理端口并发连通性与倍率成本探针。

面向多区域策略组（港/日/新/美/英/台）并发抽检场景：
1. 使用 ThreadPoolExecutor 对多个区域映射的本地 HTTP 代理端口并发测活；
2. 支持按地区标签汇总成功次数、中位 RTT 与失败原因；
3. 内置 --self-test 离线并发回环验证，无需外网即可校验 6 区域并发探测链路。
"""

from __future__ import annotations

import argparse
import concurrent.futures
import csv
import http.server
import json
import socket
import statistics
import sys
import threading
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import List, Optional, Tuple
from urllib.parse import urlparse


@dataclass
class RegionProbeOutcome:
    region: str
    endpoint: str
    attempts: int
    ok_count: int
    avg_ms: Optional[float]
    p50_ms: Optional[float]
    healthy: bool
    note: str = ""


def parse_region_endpoint(spec: str) -> Tuple[str, str, int]:
    if "=" in spec:
        region, raw_url = spec.split("=", 1)
    else:
        region, raw_url = "DEFAULT", spec
    parsed = urlparse(raw_url.strip())
    if parsed.scheme.lower() != "http" or not parsed.hostname or not parsed.port:
        raise ValueError(f"当前仅支持 http://host:port 格式端点: {spec}")
    return region.strip().upper(), parsed.hostname, parsed.port


def _http_proxy_roundtrip(host: str, port: int, target_url: str, timeout: float) -> float:
    parsed = urlparse(target_url)
    t_host = parsed.hostname or "example.com"
    t_port = parsed.port or (443 if parsed.scheme == "https" else 80)
    t_path = parsed.path or "/"
    req = (
        f"HEAD http://{t_host}:{t_port}{t_path} HTTP/1.1\r\n"
        f"Host: {t_host}:{t_port}\r\n"
        "User-Agent: saiboyun-multi-region-bench/1.0\r\n"
        "Connection: close\r\n\r\n"
    ).encode("ascii")
    t0 = time.perf_counter()
    with socket.create_connection((host, port), timeout=timeout) as s:
        s.settimeout(timeout)
        s.sendall(req)
        buf = s.recv(256)
        if not buf.startswith(b"HTTP/"):
            raise RuntimeError("非 HTTP 代理响应")
        status_line = buf.split(b"\r\n", 1)[0].decode("latin1", errors="replace")
        parts = status_line.split()
        if len(parts) < 2 or not parts[1].isdigit():
            raise RuntimeError(f"异常状态行: {status_line}")
        if int(parts[1]) >= 500:
            raise RuntimeError(f"代理上游错误: {parts[1]}")
    return (time.perf_counter() - t0) * 1000.0


def probe_region(spec: str, target_url: str, attempts: int, timeout: float) -> RegionProbeOutcome:
    region, host, port = parse_region_endpoint(spec)
    latencies: List[float] = []
    last_err = ""
    for _ in range(max(1, attempts)):
        try:
            latencies.append(round(_http_proxy_roundtrip(host, port, target_url, timeout), 2))
        except Exception as exc:
            last_err = str(exc)
    if not latencies:
        return RegionProbeOutcome(
            region=region,
            endpoint=f"http://{host}:{port}",
            attempts=attempts,
            ok_count=0,
            avg_ms=None,
            p50_ms=None,
            healthy=False,
            note=last_err,
        )
    return RegionProbeOutcome(
        region=region,
        endpoint=f"http://{host}:{port}",
        attempts=attempts,
        ok_count=len(latencies),
        avg_ms=round(statistics.mean(latencies), 2),
        p50_ms=round(statistics.median(latencies), 2),
        healthy=(len(latencies) == attempts),
        note=last_err if len(latencies) < attempts else "ok",
    )


def probe_many(specs: List[str], target_url: str, attempts: int = 3, timeout: float = 4.0, workers: int = 6) -> List[RegionProbeOutcome]:
    max_w = max(1, min(workers, len(specs)))
    with concurrent.futures.ThreadPoolExecutor(max_workers=max_w) as pool:
        futs = [pool.submit(probe_region, s, target_url, attempts, timeout) for s in specs]
        outcomes = [f.result() for f in futs]
    return sorted(outcomes, key=lambda x: (not x.healthy, x.p50_ms if x.p50_ms is not None else 999999.0))


class _SilentProxyHandler(http.server.BaseHTTPRequestHandler):
    delay_sec: float = 0.0

    def do_HEAD(self) -> None:
        if self.delay_sec > 0:
            time.sleep(self.delay_sec)
        self.send_response(204)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def log_message(self, format: str, *args: object) -> None:
        return


def _spawn_mock_region(delay_sec: float) -> Tuple[http.server.ThreadingHTTPServer, threading.Thread]:
    handler = type("MockRegionHandler", (_SilentProxyHandler,), {"delay_sec": delay_sec})
    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()
    return srv, th


def run_self_test() -> int:
    regions = [
        ("HK", 0.002),
        ("TW", 0.003),
        ("JP", 0.004),
        ("SG", 0.005),
        ("US", 0.008),
        ("UK", 0.010),
    ]
    servers: List[Tuple[http.server.ThreadingHTTPServer, threading.Thread]] = []
    specs: List[str] = []
    try:
        for tag, delay in regions:
            srv, th = _spawn_mock_region(delay)
            servers.append((srv, th))
            port = srv.server_address[1]
            specs.append(f"{tag}=http://127.0.0.1:{port}")
        outcomes = probe_many(specs, "http://example.com/generate_204", attempts=2, timeout=2.0, workers=6)
    finally:
        for srv, th in servers:
            srv.shutdown()
            srv.server_close()
            th.join(timeout=1.5)

    passed = len(outcomes) == 6 and all(o.healthy and o.ok_count == 2 for o in outcomes)
    payload = {
        "mode": "self-test",
        "regions_checked": len(outcomes),
        "passed": passed,
        "outcomes": [asdict(o) for o in outcomes],
    }
    print(json.dumps(payload, ensure_ascii=False, indent=2))
    return 0 if passed else 1


def inspect_tiers_csv(csv_path: Path) -> int:
    with csv_path.open("r", encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        rows = list(reader)
    print(f"赛博云套餐表核验：{len(rows)} 条记录（{csv_path.name}）")
    for row in rows:
        cat = row["category"]
        name = row["plan_name"]
        quota = row["quota_gb"]
        spd = row["speed_limit_mbps"]
        price = row["month_cny"] or row["onetime_cny"] or row["quarter_cny"]
        unit = "月" if row["month_cny"] else ("次" if row["onetime_cny"] else "季")
        print(f"  [{cat:<14}] {name} | {quota}GB | 限速 {spd}Mbps | ¥{price}/{unit}")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="多地区本地 HTTP 代理端口并发连通性探针（支持港/日/新/美/英/台分组）。"
    )
    parser.add_argument(
        "--region-proxy",
        action="append",
        default=[],
        help="区域与本地代理映射，格式 REGION=http://127.0.0.1:PORT（可重复传入）",
    )
    parser.add_argument(
        "--target",
        default="http://www.gstatic.com/generate_204",
        help="探测目标 URL（默认 http://www.gstatic.com/generate_204）",
    )
    parser.add_argument("--attempts", type=int, default=3, help="每个区域端口探测次数（默认 3）")
    parser.add_argument("--timeout", type=float, default=4.0, help="单次超时秒数（默认 4.0）")
    parser.add_argument("--workers", type=int, default=6, help="并发线程数（默认 6）")
    parser.add_argument("--json", action="store_true", help="输出 JSON 格式结果")
    parser.add_argument("--tiers-csv", type=Path, help="可选：读取并核对 data/saiboyun_tiers.csv")
    parser.add_argument("--self-test", action="store_true", help="离线 6 区域并发回环自检")
    return parser


def main(argv: Optional[List[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    if args.self_test:
        return run_self_test()
    if args.tiers_csv:
        return inspect_tiers_csv(args.tiers_csv)
    if not args.region_proxy:
        print("请传入至少一个 --region-proxy（如 HK=http://127.0.0.1:7890），或执行 --self-test。", file=sys.stderr)
        return 2
    outcomes = probe_many(args.region_proxy, args.target, attempts=args.attempts, timeout=args.timeout, workers=args.workers)
    if args.json:
        print(json.dumps([asdict(o) for o in outcomes], ensure_ascii=False, indent=2))
    else:
        for o in outcomes:
            p50 = "-" if o.p50_ms is None else f"{o.p50_ms:.2f}ms"
            avg = "-" if o.avg_ms is None else f"{o.avg_ms:.2f}ms"
            state = "HEALTHY" if o.healthy else "DEGRADED"
            print(f"[{o.region:<4}] {o.endpoint:<24} | {o.ok_count}/{o.attempts} | p50={p50:<9} | avg={avg:<9} | {state} ({o.note})")
    return 0 if any(o.healthy for o in outcomes) else 1


if __name__ == "__main__":
    sys.exit(main())
