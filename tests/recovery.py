"""Destructive tests against disposable Scheduler processes and durable Weeny Queue state."""

import argparse
import concurrent.futures
import contextlib
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import ipaddress
import json
import os
from pathlib import Path
import shlex
import signal
import socket
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.request

from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError
import boto3

from contract import one_time, run as contract

REGION = "us-east-1"
ACCOUNT = "000000000000"
ROLE = f"arn:aws:iam::{ACCOUNT}:role/scheduler-test"
TOKEN = "only-for-disposable-scheduler-recovery-tests"
ACCESS = "scheduler-key"
SECRET = "local-scheduler-test-secret"
QUEUE_ACCESS = "queue-key"
QUEUE_SECRET = "local-queue-test-secret"


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def origin(port):
    return port if isinstance(port, str) else f"http://127.0.0.1:{port}"


def eventual(fn, timeout=45):
    until = time.monotonic() + timeout
    while time.monotonic() < until:
        try:
            result = fn()
            if result:
                return result
        except (BotoCoreError, ClientError, OSError):
            pass
        time.sleep(.15)
    raise AssertionError(f"condition not met within {timeout} seconds")


def http(url, payload=None, token=None):
    headers = {}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    if payload is not None:
        headers["Content-Type"] = "application/json"
        payload = json.dumps(payload).encode()
    with urllib.request.urlopen(urllib.request.Request(url, payload, headers), timeout=25) as response:
        data = response.read()
        return json.loads(data) if data else True


def client(service, port, secret=SECRET):
    return boto3.client(service, endpoint_url=origin(port), region_name=REGION,
                        aws_access_key_id=ACCESS if service == "scheduler" else QUEUE_ACCESS,
                        aws_secret_access_key=secret if service == "scheduler" else QUEUE_SECRET,
                        config=Config(retries={"total_max_attempts": 1}, connect_timeout=1, read_timeout=7))


def status_code(fn):
    try:
        fn()
    except ClientError as exc:
        return exc.response["ResponseMetadata"]["HTTPStatusCode"]
    raise AssertionError("expected AWS error response")


def history(port):
    from botocore.auth import SigV4Auth
    from botocore.awsrequest import AWSRequest
    from botocore.credentials import Credentials

    url = f"{origin(port)}/runs?limit=100"
    request = AWSRequest(method="GET", url=url)
    SigV4Auth(Credentials(ACCESS, SECRET), "scheduler", REGION).add_auth(request)
    with urllib.request.urlopen(urllib.request.Request(url, headers=dict(request.headers)), timeout=5) as response:
        return json.load(response)["runs"]


class Node:
    def __init__(self, executable, directory, config, label, node_id=None):
        self.public = free_port()
        self.internal = free_port()
        self.directory = directory / label
        self.log = directory / f"{label}.log"
        self.process = None
        self.command = [executable, "serve", "--listen", f"127.0.0.1:{self.public}",
                        "--data-dir", str(self.directory), "--config", str(config),
                        "--delivery-concurrency", "16"]
        if node_id:
            self.command += ["--node-id", str(node_id), "--cluster-listen", f"127.0.0.1:{self.internal}",
                             "--snapshot-interval", "12"]
        self.node_id = node_id
        self.client = client("scheduler", self.public)

    def start(self):
        with self.log.open("ab") as log:
            self.process = subprocess.Popen(self.command, stdout=log, stderr=subprocess.STDOUT,
                                            env={**os.environ, "WEENY_SCHEDULER_CLUSTER_TOKEN": TOKEN}
                                            if self.node_id else os.environ)
        eventual(lambda: http(f"{origin(self.public)}/healthz"), 15)

    def kill(self):
        if self.process and self.process.poll() is None:
            self.process.kill()
            self.process.wait(timeout=5)

    def send_signal(self, sig):
        self.process.send_signal(sig)

    def backup(self, executable, output):
        subprocess.run([executable, "backup", "--data-dir", str(self.directory), "--output", str(output)], check=True)

    def admin(self, endpoint, args=None):
        return http(f"{origin(self.internal)}/cluster/{endpoint}", args, TOKEN)


class RemoteNode(Node):
    def __init__(self, executable, directory, config, label, node_id, host, ip):
        super().__init__(executable, directory, config, label, node_id)
        self.ssh = ["ssh", "-o", "BatchMode=yes", "--", host]
        self.scp = ["scp", "-q", "-o", "BatchMode=yes", "--"]
        self.host = host
        self.remote = self.remote_output(["mktemp", "-d", "/tmp/weeny-scheduler-proof.XXXXXXXX"]).strip()
        if not self.remote.startswith("/tmp/weeny-scheduler-proof.") or not self.remote.rsplit(".", 1)[-1].isalnum():
            raise RuntimeError("unexpected remote test directory")
        try:
            subprocess.run([*self.scp, executable, f"{host}:{self.remote}/scheduler"], check=True)
            subprocess.run([*self.scp, str(config), f"{host}:{self.remote}/config.json"], check=True)
            self.remote_output(["chmod", "700", f"{self.remote}/scheduler"])
        except BaseException:
            self.remove_files()
            raise
        self.public = f"http://{ip}:{self.public}"
        self.internal = f"http://{ip}:{self.internal}"
        self.client = client("scheduler", self.public)
        self.remote_command = [
            "env", f"WEENY_SCHEDULER_CLUSTER_TOKEN={TOKEN}", f"{self.remote}/scheduler",
            "serve", "--listen", self.public.removeprefix("http://"),
            "--cluster-listen", self.internal.removeprefix("http://"),
            "--config", f"{self.remote}/config.json", "--data-dir", f"{self.remote}/data",
            "--node-id", str(node_id), "--delivery-concurrency", "16", "--snapshot-interval", "12",
        ]

    def remote_output(self, command):
        return subprocess.check_output([*self.ssh, shlex.join(command)], text=True, timeout=30)

    def start(self):
        pid = shlex.quote(f"{self.remote}/pid")
        launch = f"umask 077; echo $$ > {pid}; exec {shlex.join(self.remote_command)}"
        with self.log.open("ab") as log:
            self.process = subprocess.Popen([*self.ssh, launch], stdout=log, stderr=subprocess.STDOUT)
        eventual(lambda: http(f"{origin(self.public)}/healthz"), 20)

    def send_signal(self, sig):
        pid_path = shlex.quote(f"{self.remote}/pid")
        binary = shlex.quote(f"{self.remote}/scheduler")
        command = f'pid=$(cat {pid_path}) && [ "$(readlink /proc/$pid/exe)" = {binary} ] && kill -{signal.Signals(sig).name[3:]} "$pid"'
        subprocess.run([*self.ssh, command], check=True, timeout=15, stdout=subprocess.DEVNULL)

    def kill(self):
        if self.process and self.process.poll() is None:
            self.send_signal(signal.SIGKILL)
            self.process.wait(timeout=15)

    def remove_files(self):
        self.remote_output(["rm", "-rf", "--", self.remote])

    def backup(self, executable, output):
        remote_backup = f"{self.remote}/backup.sqlite"
        self.remote_output([f"{self.remote}/scheduler", "backup", "--data-dir",
                            f"{self.remote}/data", "--output", remote_backup])
        subprocess.run([*self.scp, f"{self.host}:{remote_backup}", str(output)], check=True)


class SendBoundary(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, port, queue_port, bind_host):
        super().__init__((bind_host, port), ProxyRequest)
        self.queue_port = queue_port
        self.accepted = threading.Event()
        self.release = threading.Event()
        self.hold_case = None
        self.held = None
        self.seen = []
        self.mutex = threading.Lock()


class ProxyRequest(BaseHTTPRequestHandler):
    def log_message(self, *_args):
        pass

    def do_POST(self):
        body = self.rfile.read(int(self.headers["content-length"]))
        connection = HTTPConnection("127.0.0.1", self.server.queue_port, timeout=4)
        try:
            connection.request("POST", self.path, body, dict(self.headers))
            response = connection.getresponse()
            status, data = response.status, response.read()
        except OSError:
            status, data = 503, b"{}"
        finally:
            connection.close()
        if status == 200:
            request = json.loads(body)
            case = request.get("MessageBody", "")
            occurrence = request.get("MessageAttributes", {}).get("WeenyOccurrenceId", {}).get("StringValue")
            with self.server.mutex:
                self.server.seen.append((case, occurrence, time.time_ns() // 1_000_000))
                hold = case == self.server.hold_case and not self.server.accepted.is_set()
                if hold:
                    self.server.held = occurrence
                    self.server.accepted.set()
            if hold:
                # The real Queue has replied after committing. Keep that reply away from
                # Scheduler until the test has killed its leader.
                self.server.release.wait(10)
        try:
            self.send_response(status)
            self.send_header("Content-Type", "application/x-amz-json-1.0")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        except OSError:
            pass


def target(name, proxy_origin):
    return (f"arn:aws:sqs:{REGION}:{ACCOUNT}:{name}", f"{proxy_origin}/{ACCOUNT}/{name}")


def launch_queue(executable, directory, port, journal):
    log = directory / "queue.log"
    command = [executable, "serve", "--listen", f"127.0.0.1:{port}", "--region", REGION,
               "--data-dir", str(directory / "queue")]
    if journal:
        command.append("--journal")
    with log.open("ab") as output:
        process = subprocess.Popen(command,
                                   env={**os.environ, "WEENY_QUEUE_ACCESS_KEY": QUEUE_ACCESS,
                                        "WEENY_QUEUE_SECRET_KEY": QUEUE_SECRET},
                                   stdout=output, stderr=subprocess.STDOUT)
    return process


def leader(nodes, wait=15):
    def find():
        for node in nodes:
            if node.process and node.process.poll() is None:
                try:
                    if http(f"{origin(node.public)}/readyz"):
                        return node
                except OSError:
                    continue
        return None
    return eventual(find, wait)


def create(node, name, delay, *, destination, body=None, retries=30, age=3600, dlq=None, **params):
    sqs = {"Arn": destination, "RoleArn": ROLE, "Input": body or name,
           "RetryPolicy": {"MaximumEventAgeInSeconds": age, "MaximumRetryAttempts": retries}}
    if dlq:
        sqs["DeadLetterConfig"] = {"Arn": dlq}
    return node.client.create_schedule(Name=name, Target=sqs, ScheduleExpression=one_time(delay),
                                       FlexibleTimeWindow={"Mode": "OFF"}, **params)


def collect_queue(sqs, queue_url, expected, timeout=20):
    results = []
    deadline = time.monotonic() + timeout
    while len(results) < expected and time.monotonic() < deadline:
        result = sqs.receive_message(QueueUrl=queue_url, MaxNumberOfMessages=10, WaitTimeSeconds=1,
                                     VisibilityTimeout=5, MessageAttributeNames=["All"])
        for message in result.get("Messages", []):
            results.append((message["Body"], message["MessageAttributes"]["WeenyOccurrenceId"]["StringValue"]))
            sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=message["ReceiptHandle"])
    assert len(results) >= expected, results
    return results


def run(args, directory, stack):
    queue_port, proxy_port = free_port(), free_port()
    queue = launch_queue(args.queue_binary, directory, queue_port, args.fifo)
    stack.callback(lambda: queue.poll() is None and (queue.kill(), queue.wait(timeout=5)))
    sqs = client("sqs", queue_port)
    jobs_url = eventual(lambda: sqs.create_queue(QueueName="jobs")["QueueUrl"])
    dlq_url = sqs.create_queue(QueueName="dead-letter")["QueueUrl"]
    proxy_origin = f"http://{args.fixture_host}:{proxy_port}"
    arn, fake_url = target("jobs", proxy_origin)
    dlq_arn, dlq_proxy_url = target("dead-letter", proxy_origin)
    absent_arn, absent_url = target("no-such-queue", proxy_origin)

    fifo_arn, fifo_url = None, None
    if args.fifo:
        fifo_arn, fifo_proxy_url = target("jobs.fifo", proxy_origin)
        fifo_url = sqs.create_queue(QueueName="jobs.fifo",
                                    Attributes={"FifoQueue": "true", "ContentBasedDeduplication": "true"})["QueueUrl"]
    server = SendBoundary(proxy_port, queue_port, args.fixture_host)
    stack.callback(server.server_close)
    listener = threading.Thread(target=server.serve_forever, daemon=True)
    listener.start()
    stack.callback(server.shutdown)
    config = directory / "config.json"
    queues = {arn: {"url": fake_url}, dlq_arn: {"url": dlq_proxy_url}, absent_arn: {"url": absent_url}}
    if fifo_arn:
        queues[fifo_arn] = {"url": fifo_proxy_url, "content_based_deduplication": True}
    config.write_text(json.dumps({
        "region": REGION, "account_id": ACCOUNT, "principals": {ACCESS: {"secret_key": SECRET, "roles": [ROLE]}},
        "roles": {ROLE: {"credentials": {"access_key": QUEUE_ACCESS, "secret_key": QUEUE_SECRET},
                         "queues": queues}},
    }))
    def start_node(label, node_id, host_index):
        if args.remote_node:
            node = RemoteNode(args.binary, directory, config, label, node_id, *args.remote_node[host_index])
            stack.callback(node.remove_files)
        else:
            node = Node(args.binary, directory, config, label, node_id)
        stack.callback(node.kill)
        node.start()
        return node

    nodes = [start_node(f"node-{i}", i, i-1) for i in (1, 2, 3)]
    nodes[0].admin("initialize", {node.node_id: origin(node.internal) for node in nodes})
    current = leader(nodes)
    assert status_code(client("scheduler", current.public, "bad-key").list_schedules) == 403
    contract(current.client, sqs, ROLE, arn, jobs_url, fifo_arn, fifo_url, timer_delay=4, weeny=True)

    def rejected_target(target_config):
        return status_code(lambda: current.client.create_schedule(
            Name="invalid", Target=target_config, ScheduleExpression=one_time(4),
            FlexibleTimeWindow={"Mode": "OFF"}))
    assert rejected_target({"RoleArn": ROLE, "Arn": "arn:aws:scheduler:::aws-sdk:ec2:runInstances"}) == 400
    assert rejected_target({"RoleArn": ROLE, "Arn": "arn:aws:sqs:us-east-1:000000000000:not-granted"}) == 403

    if args.aws_cli:
        env = {**os.environ, "AWS_ACCESS_KEY_ID": ACCESS, "AWS_SECRET_ACCESS_KEY": SECRET,
               "AWS_DEFAULT_REGION": REGION, "AWS_SESSION_TOKEN": "", "AWS_PAGER": ""}
        output = subprocess.check_output([args.aws_cli, "scheduler", "list-schedule-groups", "--endpoint-url",
                                          origin(current.public), "--query", "ScheduleGroups[0].Name", "--output", "text"], env=env)
        assert output.strip() == b"default", output
        print("AWS CLI SigV4 list verified", flush=True)

    create(current, "dlq", 2, destination=absent_arn, retries=0, dlq=dlq_arn, ActionAfterCompletion="DELETE")
    dlq_jobs = collect_queue(sqs, dlq_url, 1)
    assert json.loads(dlq_jobs[0][0]) == {"MessageBody": "dlq", "QueueUrl": absent_url}
    eventual(lambda: any(row["id"] == dlq_jobs[0][1] and row["outcome"] == "dead_lettered" for row in history(current.public)))
    assert status_code(lambda: current.client.get_schedule(Name="dlq")) == 404
    print("Permanent SQS rejection went to DLQ and auto-deleted the one-shot schedule", flush=True)

    queue.kill()
    queue.wait(timeout=5)
    names = [f"outage-{n}" for n in range(8)]
    with concurrent.futures.ThreadPoolExecutor() as executor:
        list(executor.map(lambda name: create(current, name, 3, destination=arn), names))
    def attempted_outage():
        rows = [r for r in history(current.public) if r["schedule_arn"].rsplit("/", 1)[-1] in names]
        return rows if len(rows) == len(names) and all(r["attempt_count"] > 0 for r in rows) else None
    pending = {r["id"] for r in eventual(attempted_outage)}
    crash_at = time.monotonic()
    current.kill()
    survivor = leader(nodes)
    election_ms = round((time.monotonic() - crash_at) * 1000)
    queue = launch_queue(args.queue_binary, directory, queue_port, args.fifo)
    eventual(lambda: sqs.list_queues(), 10)
    outage_jobs = collect_queue(sqs, jobs_url, len(names))
    assert {name for name, _ in outage_jobs} == set(names), outage_jobs
    assert {occurrence for _, occurrence in outage_jobs} == pending, outage_jobs
    eventual(lambda: pending <= {r["id"] for r in history(survivor.public) if r["outcome"] == "delivered"})
    print(f"Queue offline + leader SIGKILL: {len(pending)} durable jobs reconciled; ready leader in {election_ms} ms", flush=True)

    current.start()
    two = leader(nodes)
    server.hold_case = "accepted-before-crash"
    create(two, "accepted-before-crash", 3, destination=arn)
    assert server.accepted.wait(15), "Queue did not accept the intercepted send"
    two.kill()
    server.release.set()
    survivor = leader(nodes)
    accepted = collect_queue(sqs, jobs_url, 2, timeout=35)
    assert {case for case, _ in accepted} == {server.hold_case}, accepted
    assert {occurrence for _, occurrence in accepted} == {server.held}, accepted
    def recovered():
        row = next((r for r in history(survivor.public) if r["id"] == server.held), None)
        if row and row["outcome"] == "delivered":
            return row
        return None
    run_row = eventual(recovered)
    assert [a["outcome"] for a in run_row["attempts"]] == ["unknown", "accepted"], run_row
    print("SIGKILL after Queue accepted: both physical messages shared one occurrence ID; history reconciled", flush=True)

    two.start()
    active = leader(nodes)
    isolated = [node for node in nodes if node is not active]
    create(active, "quorum-loss", 4, destination=arn)
    try:
        for node in isolated:
            node.send_signal(signal.SIGSTOP)
        assert status_code(lambda: active.client.create_schedule(
            Name="quorum-write", Target={"Arn": arn, "RoleArn": ROLE, "Input": "quorum-write"},
            ScheduleExpression=one_time(300), ClientToken="quorum-write",
            FlexibleTimeWindow={"Mode": "OFF"})) == 503
        time.sleep(1)
        assert not any(case == "quorum-loss" for case, _, _ in server.seen)
    finally:
        for node in isolated:
            node.send_signal(signal.SIGCONT)
    active = leader(nodes)
    quorum_jobs = collect_queue(sqs, jobs_url, 1)
    assert [case for case, _ in quorum_jobs] == ["quorum-loss"], quorum_jobs
    eventual(lambda: any(r["id"] == quorum_jobs[0][1] and r["outcome"] == "delivered" for r in history(active.public)))
    print("A lone Scheduler voter acknowledged no write and started no due send; restored quorum delivered it", flush=True)

    two = next(node for node in nodes if node is not active)
    two.kill()
    survivor = active
    replacement = start_node("replacement", 4, two.node_id - 1)
    survivor.admin("replace", {"failed": two.node_id, "new_id": 4, "address": origin(replacement.internal)})
    other = next(node for node in nodes if node is not survivor and node is not two)
    other.kill()
    ready = leader([survivor, replacement])
    assert any(r["id"] == server.held and r["outcome"] == "delivered" for r in history(ready.public))
    print("Empty replacement caught up via Raft snapshot and formed quorum after loss of another original member", flush=True)

    history_rows = history(ready.public)
    backup = directory / "backup.sqlite"
    ready.backup(args.binary, backup)
    survivor.kill()
    replacement.kill()
    restored = Node(args.binary, directory, config, "restored")
    stack.callback(restored.kill)
    subprocess.run([args.binary,"restore","--data-dir",str(restored.directory),"--input",str(backup)], check=True)
    restored.start()
    assert history(restored.public) == history_rows
    assert pending | {server.held, dlq_jobs[0][1]} <= {r["id"] for r in history_rows}
    assert all(row["outcome"] in {"delivered", "dead_lettered"} for row in history_rows)
    assert {"default"} == {g["Name"] for g in restored.client.list_schedule_groups()["ScheduleGroups"]}
    restored.kill()
    fresh = [Node(args.binary, directory, config, f"restored-{i}", i) for i in (11, 12, 13)]
    for node in fresh:
        stack.callback(node.kill)
        subprocess.run([args.binary,"restore","--data-dir",str(node.directory),"--input",str(backup)], check=True)
        node.start()
    fresh[0].admin("initialize", {node.node_id: origin(node.internal) for node in fresh})
    fresh_leader = leader(fresh)
    assert history(fresh_leader.public) == history_rows
    assert not sqs.receive_message(QueueUrl=jobs_url, WaitTimeSeconds=1).get("Messages")
    print("Online backup restored the original history in standalone mode and in a fresh three-voter cluster", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True)
    parser.add_argument("--queue-binary", required=True)
    parser.add_argument("--aws-cli")
    parser.add_argument("--fifo", action="store_true")
    parser.add_argument("--fixture-host", default="127.0.0.1", help="local IPv4 address bound for the test Queue proxy")
    parser.add_argument("--remote-node", action="append", metavar="USER@HOST,IPV4",
                        help="SSH destination and private listen address; specify three times")
    args = parser.parse_args()
    if args.remote_node:
        try:
            args.remote_node = [tuple(value.split(",", 1)) for value in args.remote_node]
            addresses = {str(ipaddress.IPv4Address(ip)) for _, ip in args.remote_node}
            if len(args.remote_node) != 3 or len(addresses) != 3 or ipaddress.IPv4Address(args.fixture_host).is_loopback:
                raise ValueError
        except ValueError:
            parser.error("provide three distinct USER@HOST,IPV4 nodes and a reachable IPv4 --fixture-host")

    if args.remote_node:
        boots = {subprocess.check_output([
            "ssh", "-o", "BatchMode=yes", "--", host, "cat /proc/sys/kernel/random/boot_id",
        ], text=True, timeout=30).strip() for host, _ in args.remote_node}
        if len(boots) != 3 or "" in boots:
            parser.error("the specified nodes must have three distinct Linux boot identities")
        print("Verified three distinct Linux boot identities for the remote voters", flush=True)
    with tempfile.TemporaryDirectory(prefix="scheduler-proof-") as location:
        directory = Path(location)
        try:
            with contextlib.ExitStack() as stack:
                run(args, directory, stack)
        except Exception:
            for log in directory.glob("*.log"):
                print(log.name, log.read_text()[-3000:], flush=True)
            raise


if __name__ == "__main__":
    main()
