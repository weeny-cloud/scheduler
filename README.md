# Weeny Scheduler

Run delayed and recurring workloads on Linux using the AWS EventBridge Scheduler API. Send to SQS, publish to an EventBridge bus, call an HTTPS endpoint, or run a named Linux job on a worker. AWS CLI and SDK clients keep their Scheduler calls and use your endpoint, region, and credentials. The MIT-licensed Rust service runs as a single process or as three voting members.

In the [matched Linux benchmark](bench/results/README.md), the three-voter Scheduler delivered a 1,000-job burst at **1.11 s p99** and **36 MiB** peak memory including Queue. A separate leader-kill trial delivered all 100 jobs in **2.37 s**. Those trials used one ARM64 Linux VM.

## Start on one machine

Build with stable Rust using `cargo build --release --locked`. The resulting executable is `target/release/weeny-scheduler`. The [Linux workflow](https://github.com/weeny-cloud/scheduler/actions/workflows/linux.yml) also packages AMD64 and ARM64 executables with checksums. Create an SQS queue, then copy [the sample config](packaging/config.example.json) to a private file and replace the sample secrets, queue ARN, and queue URL. The URL must be reachable by Scheduler.

```sh
chmod 600 scheduler.json
./target/release/weeny-scheduler serve --config scheduler.json --data-dir ./scheduler-data
```

```sh
export AWS_ACCESS_KEY_ID=scheduler-local
export AWS_SECRET_ACCESS_KEY='<Scheduler secret>'
export AWS_DEFAULT_REGION=us-east-1
export AWS_ENDPOINT_URL_SCHEDULER=http://127.0.0.1:8600

aws scheduler create-schedule \
  --name heartbeat \
  --schedule-expression 'rate(5 minutes)' \
  --flexible-time-window '{"Mode":"OFF"}' \
  --target '{"Arn":"arn:aws:sqs:us-east-1:000000000000:jobs","RoleArn":"arn:aws:iam::000000000000:role/scheduler","Input":"heartbeat <aws.scheduler.scheduled-time>"}'
```

[HTTPS and Linux process targets](docs/native-targets.md) · [Deploy on Weeny or run three voters](docs/operations.md) · [AWS compatibility](docs/compatibility.md) · [Fault tests and benchmark method](docs/benchmarks.md)

## Delivery guarantees

The service commits each occurrence and its current attempt before calling the destination. In a cluster, the commit requires two durable voter logs. The leader persists retry decisions and outcomes through the same Raft state machine. With one voter down, two remaining voters can elect a leader and resume work.

SQS and Scheduler commit independently. If SQS accepts a message before Scheduler records it, the next leader may send it again. Read the `WeenyOccurrenceId` SQS message attribute and use it as the idempotency key for consumer side effects. `GET /runs` returns the ID, nominal scheduled time, each attempt, and final outcome.

A standalone deployment recovers from process crashes with its data directory intact. Cluster availability depends on two working disks and mutually reachable voters. Already accepted jobs depend on the durability of the chosen SQS backend. See [missed runs, retry windows, and recovery](docs/operations.md).
