"""Exercise hosted admission across one and two local POSIX service processes."""

import argparse
import asyncio
import json
import os
import socket
import subprocess
import sys
import threading
import time
from contextlib import ExitStack
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from uuid import uuid4

import httpx

from sync_sdk import SQLiteStore, SyncClient
from sync_sdk.diagnostics import Investigator, RemoteDiagnosticClient, capture_incident

TOKEN = "mock_diagnostic_service_token_" + "a" * 16
DRAFT = {
    "summary": "The observed lock wait warrants a contention review.",
    "root_cause_hypotheses": [
        {
            "hypothesis": "Lock waits may explain lower throughput.",
            "evidence_ids": ["fact.tool.get_partition_metrics"],
            "certainty": "possible",
        }
    ],
}


class Stub(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        assert self.path == "/v1/chat/completions"
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        assert "tools" in body
        observations = [m for m in body["messages"] if m["role"] == "tool"]
        if not observations:
            name, args = "get_partition_metrics", {}
        else:
            assert "lock_wait_ms=81" in str(observations)
            name, args = "DiagnosticDraft", DRAFT
        time.sleep(0.08)
        encoded = json.dumps(
            {
                "choices": [
                    {
                        "message": {
                            "content": None,
                            "tool_calls": [
                                {
                                    "type": "function",
                                    "id": "final" if observations else "metrics",
                                    "function": {
                                        "name": name,
                                        "arguments": json.dumps(args),
                                    },
                                }
                            ],
                        }
                    }
                ]
            }
        ).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)


def replica(stack, model_port, docker_image):
    listener = stack.enter_context(socket.socket())
    listener.bind(("127.0.0.1", 0))
    listener.listen()
    port = listener.getsockname()[1]
    env = {
        "SYNC_DIAGNOSTICS_TOKEN": TOKEN,
        "SYNC_DIAGNOSTICS_MODEL": "scripted-model",
        "SYNC_DIAGNOSTICS_MODEL_URL": f"http://127.0.0.1:{model_port}/v1",
        "SYNC_DIAGNOSTICS_MODEL_ALLOW_LOOPBACK": "1",
        "SYNC_DIAGNOSTICS_MODEL_KEY_ENV": "",
    }
    uvicorn = [
        "-m",
        "uvicorn",
        "sync_diagnostics_service.app:from_env",
        "--factory",
        "--log-level",
        "warning",
    ]
    if docker_image:
        listener.close()
        name = f"sync-diagnostics-test-{uuid4().hex}"
        command = [
            "docker",
            "run",
            "--rm",
            "--name",
            name,
            "--network",
            "host",
            *(flag for key in env for flag in ("--env", key)),
            docker_image,
            "/opt/diagnostics/bin/python",
            *uvicorn,
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
        ]
        process_options = {}
    else:
        command = [sys.executable, "-I", *uvicorn, "--fd", str(listener.fileno())]
        process_options = {"pass_fds": (listener.fileno(),)}
    proc = subprocess.Popen(command, env={**os.environ, **env}, **process_options)

    def stop():
        if proc.poll() is None:
            if docker_image:
                subprocess.run(
                    ["docker", "stop", "--time", "3", name],
                    timeout=10,
                    check=False,
                    capture_output=True,
                )
            else:
                proc.terminate()
            proc.wait(timeout=10)

    stack.callback(stop)
    endpoint = f"http://127.0.0.1:{port}"
    with httpx.Client(timeout=0.5) as http:
        for _ in range(100):
            if proc.poll() is not None:
                raise RuntimeError(f"Diagnostics process returned {proc.returncode}")
            try:
                if http.get(f"{endpoint}/healthz").status_code == 200:
                    return endpoint
            except httpx.TransportError:
                pass
            time.sleep(0.1)
    raise RuntimeError("Diagnostics process did not become healthy")


async def burst(endpoints, deployment):
    incident = capture_incident(
        RuntimeError("Throughput below baseline"),
        stage="gateway.apply",
        facts={"lock_wait_ms": 81, "throughput_per_second": 3},
    )
    clients = [
        httpx.AsyncClient(base_url=url, headers={"Authorization": f"Bearer {TOKEN}"})
        for url in endpoints
    ]
    try:
        agents = [
            Investigator(remote=RemoteDiagnosticClient(http, allow_http_loopback=True))
            for http in clients
        ]
        start = time.perf_counter()
        burst = asyncio.gather(
            *(agents[i % len(agents)].investigate(incident) for i in range(6))
        )
        try:
            with SQLiteStore(":memory:", client_id="benchmark") as store:
                local = SyncClient(store, transport=object())
                await asyncio.sleep(0.03)
                queued = time.perf_counter()
                await local.enqueue_async(
                    entity="item", entity_id="1", operation="create"
                )
                enqueue_ms = round((time.perf_counter() - queued) * 1000, 2)
                assert store.pending_count() == 1
            reports = await burst
        finally:
            if not burst.done():
                burst.cancel()
                await asyncio.gather(burst, return_exceptions=True)
        elapsed = round((time.perf_counter() - start) * 1000)
        completed = sum(report.source == "model" for report in reports)
        overloaded = sum(
            "HTTP 429" in (report.unavailable_reason or "") for report in reports
        )
        assert (completed, overloaded) == (len(endpoints), 6 - len(endpoints)), [
            (report.source, report.unavailable_reason) for report in reports
        ]
        print(
            json.dumps(
                {
                    "deployment": deployment,
                    "replicas": len(endpoints),
                    "passed": True,
                    "requests": 6,
                    "agent_reports": completed,
                    "overload_fallbacks": overloaded,
                    "burst_wall_ms": elapsed,
                    "local_enqueue_ms": enqueue_ms,
                }
            )
        )
    finally:
        await asyncio.gather(*(http.aclose() for http in clients))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--docker-image",
        help="Validate a locally built add-on image on a Linux Docker runner",
    )
    args = parser.parse_args()
    deployment = "docker_image" if args.docker_image else "user_space_process"
    with ThreadingHTTPServer(("127.0.0.1", 0), Stub) as server, ExitStack() as stack:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        stack.callback(server.shutdown)
        first = replica(stack, server.server_port, args.docker_image)
        asyncio.run(burst([first], deployment))
        second = replica(stack, server.server_port, args.docker_image)
        asyncio.run(burst([first, second], deployment))
