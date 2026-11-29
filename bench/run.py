"""Measure scheduled-to-SQS acceptance after registering the same one-shot workload."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import datetime as dt
import json
import math
import os
from pathlib import Path
import shlex
import subprocess
import threading
import time
import urllib.error
import urllib.request
import uuid

import boto3
from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.config import Config
from botocore.credentials import Credentials
from botocore.exceptions import BotoCoreError, ClientError


def api(url, body=None, method=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=10) as response:
        return response.read()


def unix_ms():
    return time.time_ns() // 1_000_000


def client(service, endpoint, region):
    return boto3.client(service, endpoint_url=endpoint, region_name=region,
                        config=Config(retries={"mode": "standard", "total_max_attempts": 3},
                                      max_pool_connections=32, read_timeout=5, connect_timeout=2))


def register_aws(scheduler, args, name, when, body):
    scheduler.create_schedule(
        Name=name, ScheduleExpression=when.strftime("at(%Y-%m-%dT%H:%M:%S)"),
        FlexibleTimeWindow={"Mode": "OFF"},
        Target={"Arn": args.queue_arn, "RoleArn": args.role, "Input": body,
                "RetryPolicy": {"MaximumEventAgeInSeconds": 3600, "MaximumRetryAttempts": 30}},
    )


def register_dkron(args, name, when, body):
    wire = json.dumps({"MessageBody": body, "QueueUrl": args.queue_url})
    sink = f"{args.dkrons_sqs_origin.rstrip('/')}/"
    request = AWSRequest(method="POST", url=sink, data=wire, headers={
        "content-type": "application/x-amz-json-1.0", "x-amz-target": "AmazonSQS.SendMessage",
    })
    credentials = Credentials(os.environ["BENCH_SQS_ACCESS"], os.environ["BENCH_SQS_SECRET"])
    SigV4Auth(credentials, "sqs", args.region).add_auth(request)
    headers = " ".join("--header=" + shlex.quote(f"{k}: {v}") for k, v in request.headers.items())
    command = f"wget -q -O - {headers} --post-data={shlex.quote(wire)} {shlex.quote(sink)}"
    api(f"{args.scheduler_endpoint}/v1/jobs", {
        "name": name, "schedule": when.strftime("@at %Y-%m-%dT%H:%M:%SZ"), "executor": "shell",
        "executor_config": {"command": command}, "tags": {"server": "true:1"},
        "concurrency": "allow", "retries": 30,
    })


def stats(names, stop, samples):
    if not names:
        return
    command = ["docker", "stats", "--no-trunc", "--format", "{{json .}}", *names]
    with subprocess.Popen(command, stdout=subprocess.PIPE, text=True) as process:
        def end():
            stop.wait()
            process.terminate()
        threading.Thread(target=end, daemon=True).start()
        for line in process.stdout:
            try:
                line = line.lstrip("\x1b[2J\x1b[H")
                samples.append({"sampled_at_ms": unix_ms(), **json.loads(line)})
            except json.JSONDecodeError:
                continue


def percentile(values, p):
    return sorted(values)[math.ceil(len(values) * p) - 1] if values else None


def benchmark(args):
    aws = None if args.backend == "dkron" else client("scheduler", args.scheduler_endpoint, args.region)
    sqs = client("sqs", args.sqs_endpoint, args.region)
    prefix = f"bench-{uuid.uuid4().hex[:12]}-"
    when = (dt.datetime.now(dt.timezone.utc) + dt.timedelta(seconds=args.lead)).replace(microsecond=0)
    due_ms = int(when.timestamp()) * 1000
    names = [f"{prefix}{index}" for index in range(args.count)]
    expected = set(names)
    rows, samples, errors = [], [], []
    stop = threading.Event()
    sampler = threading.Thread(target=stats, args=(args.container, stop, samples), daemon=True)
    fault_start_ms = None
    restore_ms = None
    created = []

    def register(name):
        payload = f"{name}:".ljust(args.bytes, "x")
        if aws:
            register_aws(aws, args, name, when, payload)
        else:
            register_dkron(args, name, when, payload)
        created.append(name)

    sampler.start()
    try:
        with ThreadPoolExecutor(max_workers=args.writers) as pool:
            list(pool.map(register, names))
        if unix_ms() >= due_ms - 2000:
            raise RuntimeError("registration finished too close to dispatch, increase --lead")
        time.sleep(max(0, (due_ms - 2000 - unix_ms()) / 1000))
        if args.fault_script:
            fault_start_ms = unix_ms()
            subprocess.run([args.fault_script, "stop"], check=True)
            try:
                time.sleep(max(0, (due_ms + args.outage * 1000 - unix_ms()) / 1000))
            finally:
                restore_ms = unix_ms()
                subprocess.run([args.fault_script, "start"], check=True)

        seen = set()
        until = max(due_ms, restore_ms or 0) + args.timeout * 1000
        while len(seen) < args.count and unix_ms() < until:
            try:
                response = sqs.receive_message(QueueUrl=args.queue_url, MaxNumberOfMessages=10, WaitTimeSeconds=1,
                                               MessageSystemAttributeNames=["SentTimestamp"], VisibilityTimeout=15)
            except (BotoCoreError, ClientError) as error:
                errors.append(type(error).__name__)
                time.sleep(0.2)
                continue
            for message in response.get("Messages", []):
                name = message["Body"].split(":", 1)[0]
                if name not in expected:
                    continue
                seen.add(name)
                accepted = int(message["Attributes"]["SentTimestamp"])
                rows.append({"job": name, "scheduled_ms": due_ms, "accepted_ms": accepted,
                             "latency_ms": accepted - due_ms, "sqs_message_id": message["MessageId"]})
                sqs.delete_message(QueueUrl=args.queue_url, ReceiptHandle=message["ReceiptHandle"])
    finally:
        stop.set()
        sampler.join(timeout=3)
        def clean(name):
            try:
                if aws:
                    aws.delete_schedule(Name=name)
                else:
                    api(f"{args.scheduler_endpoint}/v1/jobs/{name}", method="DELETE")
            except (ClientError, urllib.error.HTTPError):
                pass
        with ThreadPoolExecutor(max_workers=args.writers) as pool:
            list(pool.map(clean, created))

    first = {}
    for row in sorted(rows, key=lambda r: r["accepted_ms"]):
        first.setdefault(row["job"], row)
    adjusted = list(first.values())
    recovery = max((row["accepted_ms"] for row in adjusted), default=0)
    result = {
        "backend": args.backend, "offered": args.count, "payload_bytes": args.bytes,
        "accepted_unique": len(first), "physical_messages_observed": len(rows),
        "p99_scheduled_to_accepted_ms": percentile([r["latency_ms"] for r in adjusted], .99) if len(first) == args.count else None,
        "fault_started_ms": fault_start_ms,
        "fault_restore_requested_ms": restore_ms,
        "fault_to_last_accept_ms": recovery - fault_start_ms if fault_start_ms is not None and len(first) == args.count else None,
        "recovery_to_last_accept_ms": max(0, recovery - restore_ms) if restore_ms is not None and len(first) == args.count else None,
        "queue_poll_errors": errors, "messages": rows, "docker_stats": samples,
    }
    Path(args.output).write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps({k: v for k, v in result.items() if k not in {"messages", "docker_stats"}}))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backend", choices=["weeny", "floci", "overcast", "dkron"], required=True)
    parser.add_argument("--scheduler-endpoint", required=True)
    parser.add_argument("--sqs-endpoint", required=True)
    parser.add_argument("--dkrons-sqs-origin")
    parser.add_argument("--queue-url", required=True)
    parser.add_argument("--queue-arn")
    parser.add_argument("--role")
    parser.add_argument("--region", default=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"))
    parser.add_argument("--count", type=int, default=100)
    parser.add_argument("--bytes", type=int, default=1024)
    parser.add_argument("--writers", type=int, default=16)
    parser.add_argument("--lead", type=int, default=15)
    parser.add_argument("--timeout", type=int, default=45)
    parser.add_argument("--outage", type=int, default=10)
    parser.add_argument("--fault-script")
    parser.add_argument("--container", action="append", default=[])
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    if args.backend == "dkron" and not args.dkrons_sqs_origin:
        parser.error("Dkron needs a container-reachable --dkrons-sqs-origin")
    if args.backend != "dkron" and not (args.queue_arn and args.role):
        parser.error("AWS-compatible Scheduler needs --queue-arn and --role")
    if not 1 <= args.count or not 64 <= args.bytes <= 10000:
        parser.error("count must be positive and payload size must be 64–10000 bytes")
    benchmark(args)


if __name__ == "__main__":
    main()
