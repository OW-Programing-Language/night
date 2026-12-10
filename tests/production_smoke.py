#!/usr/bin/env python3
"""Boot real Night + OW extension JAR, exercise security, JDBC and Actuator."""
from __future__ import annotations

import hashlib
import http.client
from concurrent.futures import ThreadPoolExecutor
import statistics
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
OW = ROOT / "ow-lang" / "target" / "OwIDE.jar"
PLATFORM = ROOT / "platform" / "target" / "night-platform-0.2.0-SNAPSHOT.jar"
APP = ROOT / "examples" / "production" / "main.ow"
BASE = "http://127.0.0.1:8080"

def request(path, method="GET", token=None, payload=None):
    headers = {}
    if token:
        headers["Authorization"] = "Bearer " + token
    data = payload.encode("utf-8") if payload is not None else None
    req = urllib.request.Request(BASE + path, method=method, headers=headers, data=data)
    try:
        with urllib.request.urlopen(req, timeout=5) as r:
            return r.status, r.read().decode(), dict(r.headers)
    except urllib.error.HTTPError as ex:
        return ex.code, ex.read().decode(), dict(ex.headers)

def expect(path, status, *, token=None, method="GET", payload=None):
    code, raw, headers = request(path, method, token, payload)
    assert code == status, (path, code, status, raw)
    if not raw:
        return {}
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        # OW deliberately sends plaintext for transport-level 413/500.
        return {"raw": raw}

def main():
    assert OW.exists(), "Missing OW build"
    assert PLATFORM.exists(), "Missing Night platform build"
    tokens = {role: secrets.token_urlsafe(48) for role in ("ADMIN", "READER", "WRITER")}
    hashes = ";".join(
        role + ":" + hashlib.sha256(secret.encode()).hexdigest()
        for role, secret in tokens.items()
    )
    with tempfile.TemporaryDirectory(prefix="night-platform-") as dirname:
        env = dict(os.environ)
        env["OW_NO_BROWSER"] = "1"
        env["NIGHT_BEARER_KEYS"] = hashes
        env["NIGHT_JDBC_URL"] = (
            "jdbc:h2:file:" + str(Path(dirname) / "purchases") +
            ";DATABASE_TO_UPPER=false"
        )
        env["NIGHT_JDBC_USER"] = "sa"
        env["NIGHT_JDBC_PASSWORD"] = ""
        log_path = Path(dirname) / "platform-server.log"
        with log_path.open("w", encoding="utf-8") as output:
            proc = subprocess.Popen(
                ["java", "-cp", os.pathsep.join((str(OW), str(PLATFORM))),
                 "dev.oreo.Main", "run", str(APP)],
                cwd=ROOT, env=env, stdout=output, stderr=subprocess.STDOUT,
            )
            try:
                for _ in range(100):
                    if proc.poll() is not None:
                        raise AssertionError("Night failed to start:\n" + log_path.read_text())
                    try:
                        code, _, _ = request("/_night/health")
                        if code == 200: break
                    except Exception:
                        time.sleep(0.20)
                else:
                    raise AssertionError("Night platform startup timed out:\n" +
                                         log_path.read_text())
                assert expect("/_night/health", 200)["framework"] == "Night"
                expect("/api/purchases", 401)
                expect("/api/purchases", 401, token="invalid-token")
                expect("/api/purchases", 200, token=tokens["READER"])
                expect("/_night/openapi", 401)
                expect("/_night/openapi", 403, token=tokens["READER"])
                spec = expect("/_night/openapi", 200, token=tokens["ADMIN"])
                assert spec["openapi"] == "3.0.3", spec
                assert "/api/purchases/{id}" in spec["paths"], spec
                expect("/_night/metrics", 401)
                expect("/_night/prometheus", 401)
                expect("/_night/prometheus", 403, token=tokens["READER"])
                expect("/_night/metrics", 403, token=tokens["READER"])
                expect("/api/purchases/1", 404, token=tokens["READER"])
                expect("/api/purchases/1", 403, token=tokens["READER"], method="POST", payload="2")
                expect("/api/purchases/1", 400, token=tokens["WRITER"], method="POST", payload="0")
                expect("/api/purchases/1", 400, token=tokens["WRITER"], method="POST", payload="oops")
                expect("/api/purchases/not-an-id", 400, token=tokens["WRITER"], method="POST", payload="2")
                expect("/api/purchases/99", 404, token=tokens["WRITER"], method="POST", payload="2")
                created = expect("/api/purchases/1", 201, token=tokens["WRITER"],
                                 method="POST", payload="2")
                assert created["item"] == 1 and created["quantity"] == 2, created
                rows = expect("/api/purchases", 200, token=tokens["READER"])
                assert len(rows) == 1 and rows[0]["total"] == 24, rows
                assert expect("/api/purchases/1", 200, token=tokens["READER"])["total"] == 24
                assert expect("/_night/ready", 200, token=tokens["ADMIN"])["database"] == "UP"
                code, prom, _ = request("/_night/prometheus", token=tokens["ADMIN"])
                assert code == 200, (code, prom)
                assert "night_http_requests_total" in prom, prom
                samples = dict(line.rsplit(" ", 1) for line in prom.splitlines()
                               if line and not line.startswith("#"))
                latency = "night_http_request_duration_seconds"
                assert f"# TYPE {latency} histogram" in prom, prom
                assert int(samples[f'{latency}_bucket{{le="+Inf"}}']) == int(samples[latency + "_count"])
                assert int(samples[latency + "_count"]) == int(samples["night_http_requests_total"]) >= 12
                assert float(samples[latency + "_sum"]) >= 0
                finite_counts = [int(value) for key, value in samples.items()
                                 if key.startswith(latency + "_bucket") and '"+Inf"' not in key]
                assert len(finite_counts) == 11 and finite_counts == sorted(finite_counts), prom
                metrics = expect("/_night/metrics", 200, token=tokens["ADMIN"])
                assert metrics["requests"] >= 12, metrics
                assert metrics["access_denied"] >= 4, metrics
                code, _, headers = request("/api/purchases", token=tokens["READER"])
                assert {key.lower(): value for key, value in headers.items()}.get("x-content-type-options") == "nosniff", headers
                # This path rejects the declared length before reading the body.
                # Sending the full body can race with the server closing the socket.
                with_headers = http.client.HTTPConnection("127.0.0.1", 8080, timeout=5)
                try:
                    with_headers.request("POST", "/api/purchases/1", headers={
                        "Authorization": "Bearer " + tokens["WRITER"],
                        "Content-Length": str(1024 * 1024 + 1),
                    })
                    response = with_headers.getresponse()
                    assert response.status == 413, (response.status, response.read())
                finally:
                    with_headers.close()
                # Bounded concurrency regression (not a production soak test).
                def health_probe(_):
                    started = time.monotonic()
                    status, _, _ = request("/_night/health")
                    return status, (time.monotonic() - started) * 1000.0

                with ThreadPoolExecutor(max_workers=8) as pool:
                    measures = list(pool.map(health_probe, range(160)))
                assert len(measures) == 160
                assert all(status == 200 for status, _ in measures), measures
                latencies = sorted(duration for _, duration in measures)
                p95_ms = latencies[int(len(latencies) * 0.95) - 1]
                print(f"Night 8-client/160-request smoke: p50={statistics.median(latencies):.1f}ms p95={p95_ms:.1f}ms failures=0")

            finally:
                proc.terminate()
                try: proc.wait(timeout=8)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=4)
        log = log_path.read_text()
        assert "Night: booted 2 module(s)" in log, log[-3000:]
        assert "Night platform ready" in log, log[-3000:]
        assert tokens["ADMIN"] not in log
    print("PASS Night platform: bearer RBAC, SQL migrations/prepared queries, health, metrics, 413")

if __name__ == "__main__":
    main()
