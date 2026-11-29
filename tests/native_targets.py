"""Test signed AWS-shaped management with a real TLS endpoint and a durable process worker."""

import argparse
import contextlib
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import ssl
import subprocess
import sys
import tempfile
import threading
import urllib.error
import urllib.request

from recovery import ACCESS, ACCOUNT, REGION, ROLE, SECRET, Node, create, eventual, free_port, history, http, leader, origin, status_code

PREFIX = f"arn:weeny:scheduler:{REGION}:{ACCOUNT}"
TOKEN = "native-target-fixture-worker-token-01234567"
BEARER = "native-target-fixture-webhook-token"


class Webhook(BaseHTTPRequestHandler):
    def do_POST(self):
        data = self.rfile.read(int(self.headers["Content-Length"]))
        if self.path.startswith("/v1/runs/"):
            conn = HTTPConnection("127.0.0.1", self.server.worker_port, timeout=4)
            try:
                conn.request("POST", self.path, body=data, headers={
                    "Authorization": self.headers["Authorization"], "Content-Type": "application/json",
                })
                response = conn.getresponse()
                self.send_response(response.status)
                self.send_header("Content-Length", "0")
                self.end_headers()
            finally:
                conn.close()
            return
        occurrence = self.headers.get("X-Weeny-Occurrence-Id")
        self.server.received.append((self.path, occurrence, self.headers.get("Authorization"), data))
        if self.path == "/redirect":
            self.send_response(302)
            self.send_header("Location", "/must-not-follow")
        elif self.path == "/retry" and sum(item[0] == self.path for item in self.server.received) == 1:
            self.send_response(503)
        else:
            self.send_response(204)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def log_message(self, *_args):
        pass


def openssl(*args):
    subprocess.run(["openssl", *args], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def tls_server(directory, stack):
    ca, key, csr, cert, ext = (directory / name for name in ("ca.pem", "key.pem", "request.pem", "leaf.pem", "ext"))
    ca_key = directory / "ca-key.pem"
    openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", ca_key,
            "-out", ca, "-days", "2", "-subj", "/CN=Weeny test CA", "-addext", "basicConstraints=critical,CA:TRUE")
    openssl("req", "-new", "-newkey", "rsa:2048", "-nodes", "-keyout", key, "-out", csr,
            "-subj", "/CN=127.0.0.1")
    ext.write_text("subjectAltName=IP:127.0.0.1\nextendedKeyUsage=serverAuth\n")
    openssl("x509", "-req", "-in", csr, "-CA", ca, "-CAkey", ca_key, "-CAcreateserial",
            "-out", cert, "-days", "2", "-extfile", ext)
    server = ThreadingHTTPServer(("127.0.0.1", 0), Webhook)
    server.daemon_threads = True
    server.received = []
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(cert, key)
    server.socket = ctx.wrap_socket(server.socket, server_side=True)
    stack.callback(server.server_close)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    stack.callback(server.shutdown)
    return server, f"https://127.0.0.1:{server.server_port}", ca


def run_test(binary, directory, stack, cluster):
    webhook, https, ca = tls_server(directory, stack)
    worker_port = free_port()
    webhook.worker_port = worker_port
    scheduler_config = directory / "scheduler.json"
    worker_config = directory / "worker.json"
    process_name = PREFIX + ":process/echo"
    failed_name = PREFIX + ":process/fail"
    sleep_name = PREFIX + ":process/slow"
    recover_name = PREFIX + ":process/recover"
    https_name = PREFIX + ":https/report"
    redirect_name = PREFIX + ":https/redirect"
    marker = directory / "recovered-once"
    recovering = """
import os, pathlib, sys, time
marker = pathlib.Path(sys.argv[1])
if not marker.exists():
    parent = os.getppid()
    marker.write_text(os.environ["WEENY_OCCURRENCE_ID"])
    while os.getppid() == parent:
        time.sleep(.05)
else:
    print(os.environ["WEENY_OCCURRENCE_ID"])
"""
    worker_config.write_text(json.dumps({"jobs": {
        "echo": {"argv": [sys.executable, "-c", "import os,sys;print(os.environ['WEENY_OCCURRENCE_ID']);print(sys.stdin.read());assert 'WEENY_SCHEDULER_WORKER_TOKEN' not in os.environ"]},
        "fail": {"argv": [sys.executable, "-c", "import sys; print('failed', file=sys.stderr); sys.exit(7)"]},
        "slow": {"argv": [sys.executable, "-c", "import time; time.sleep(30)"], "timeout_seconds": 1},
        "recover": {"argv": [sys.executable, "-c", recovering, str(marker)]},
    }}))
    scheduler_config.write_text(json.dumps({
        "region": REGION, "account_id": ACCOUNT, "outbound_ca_file": str(ca),
        "principals": {ACCESS: {"secret_key": SECRET, "roles": [ROLE]}},
        "roles": {ROLE: {
            "https_targets": {
                https_name: {"url": f"{https}/retry", "bearer_token": BEARER},
                redirect_name: {"url": f"{https}/redirect"},
            },
            "process_targets": {
                arn: {"worker_url": https if job == "fail" else origin(worker_port), "job": job, "token": TOKEN}
                for arn, job in ((process_name, "echo"), (failed_name, "fail"), (sleep_name, "slow"), (recover_name, "recover"))
            },
        }},
    }))

    def start_worker():
        command = [binary, "worker", "--config", str(worker_config), "--data-dir", str(directory / "worker"),
                   "--listen", f"127.0.0.1:{worker_port}"]
        process = subprocess.Popen(command, env={**os.environ, "WEENY_SCHEDULER_WORKER_TOKEN": TOKEN})
        stack.callback(stop, process)
        eventual(lambda: http(f"{origin(worker_port)}/healthz"))
        return process

    def stop(process):
        if process.poll() is None:
            process.kill()
            process.wait(timeout=5)

    nodes = [Node(binary, directory, scheduler_config, f"scheduler-{i}", i) for i in (1, 2, 3)] if cluster else [
        Node(binary, directory, scheduler_config, "scheduler")]
    for node in nodes:
        stack.callback(node.kill)
        node.start()
    if cluster:
        nodes[0].admin("initialize", {node.node_id: origin(node.internal) for node in nodes})
    node = leader(nodes)

    assert status_code(lambda: create(node, "blocked", 3, destination=PREFIX + ":process/ungranted")) == 403
    create(node, "echo", 3, destination=process_name, body="echo <aws.scheduler.execution-id>")
    create(node, "https-retry", 3, destination=https_name, body='{"id":"<aws.scheduler.execution-id>"}')
    create(node, "redirect", 3, destination=redirect_name)

    def row(name, outcome=None):
        return next((r for r in history(node.public)
                     if r["schedule_arn"].endswith("/" + name) and (outcome is None or r["outcome"] == outcome)), None)

    def worker_history(id):
        return http(f"{origin(worker_port)}/v1/runs/{id}", token=TOKEN)

    def terminal(id, state):
        status = worker_history(id)
        return status if status["state"] == state else None

    eventual(lambda: bool(row("echo", "pending") and row("echo")["attempt_count"] > 0))
    worker = start_worker()
    echo = eventual(lambda: row("echo", "delivered"))
    assert echo["attempt_count"] >= 2
    echo_id = echo["id"]
    saved = eventual(lambda: terminal(echo_id, "succeeded"))
    assert saved["exit_code"] == 0 and saved["stdout"] == f"{echo_id}\necho {echo_id}\n", saved

    web = eventual(lambda: row("https-retry", "delivered"))
    observed = [r for r in webhook.received if r[0] == "/retry"]
    assert len(observed) == 2 and all(r[1:] == (web["id"], f"Bearer {BEARER}", json.dumps({"id": web["id"]}, separators=(",", ":")).encode())
                                     for r in observed), observed
    eventual(lambda: row("redirect", "failed"))
    assert not any(r[0] == "/must-not-follow" for r in webhook.received)

    stop(worker)
    worker = start_worker()
    http(f"{origin(worker_port)}/v1/runs/{echo_id}", {"job": "echo", "input": "different retry input"}, TOKEN)
    assert worker_history(echo_id)["executions"] == 1
    try:
        http(f"{origin(worker_port)}/v1/runs/{echo_id}")
    except urllib.error.HTTPError as e:
        assert e.code == 401, e
    else:
        raise AssertionError("worker history exposed without a token")

    create(node, "fails", 3, destination=failed_name)
    create(node, "times-out", 3, destination=sleep_name)
    create(node, "restart-worker", 3, destination=recover_name)
    eventual(marker.exists)
    recovering_id = eventual(lambda: row("restart-worker", "delivered"))["id"]
    assert marker.read_text() == recovering_id
    stop(worker)
    start_worker()
    recovered = eventual(lambda: terminal(recovering_id, "succeeded"))
    assert recovered["executions"] == 2 and recovered["stdout"].strip() == recovering_id
    failed_id = eventual(lambda: row("fails", "delivered"))["id"]
    failed = eventual(lambda: terminal(failed_id, "failed"))
    assert failed["exit_code"] == 7 and failed["stderr"] == "failed\n", failed
    timeout_id = eventual(lambda: row("times-out", "delivered"))["id"]
    timed_out = eventual(lambda: terminal(timeout_id, "failed"))
    assert timed_out["error"] == "Process timed out", timed_out
    print("Native targets passed: signed schedules, TLS and retry, durable worker acceptance, restart, exit code and logs", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True)
    parser.add_argument("--cluster", action="store_true")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="weeny-native-") as temp:
        directory = Path(temp)
        try:
            with contextlib.ExitStack() as stack:
                run_test(args.binary, directory, stack, args.cluster)
        except Exception:
            for log in directory.glob("scheduler*.log"):
                print(log.read_text()[-4000:], file=sys.stderr)
            raise


if __name__ == "__main__":
    main()
