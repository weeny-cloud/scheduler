# Scheduler acceptance and comparison method

[ARM64 Linux measurements and raw results](../bench/results/README.md)

## AWS contract

Use disposable SQS queues and a Scheduler execution role that allows sending to those queues. For FIFO, create a FIFO queue with content-based deduplication enabled. Use a current AWS CLI or install `boto3==1.40.72` for the Python suite. The test creates prefixed schedule groups, schedules, and tags and removes them afterward.

```sh
python3 tests/contract.py --region us-east-1 \
  --role "$EXECUTION_ROLE_ARN" --queue-arn "$QUEUE_ARN" --queue-url "$QUEUE_URL" \
  --fifo-arn "$FIFO_ARN" --fifo-url "$FIFO_URL"
```

Run the same command against Weeny with the two local endpoints, their matching queue/role ARNs and URLs, and `--weeny`. The latter checks Weeny's additional occurrence ID. The default AWS profile for the development run had no usable credentials. Live AWS results are pending.

## Durability acceptance

Build the candidate and Queue revision `1dd791e929a41396e6bfa87ff880888e0f453464`. Run the SDK and per-process fault suite on a disposable Linux host.

```sh
python3 tests/recovery.py --fifo \
  --binary target/release/weeny-scheduler --queue-binary ./weeny-queue \
  --aws-cli "$(command -v aws)"
```

The suite uses real Queue storage. It schedules an outage cohort, kills Queue, records the occurrence IDs committed before dispatch, kills the Scheduler leader, restores Queue, and matches message IDs and bodies to terminal run history. A separate test waits for Queue's committed send response, holds it at a proxy, kills the Scheduler leader, then verifies the two physical messages share one occurrence ID. It also exercises minority refusal, DLQ routing, learner replacement after snapshot compaction, and backup/restore.

To qualify three independent hosts, place each voter on a fresh Linux server with an independent disk and run the driver on a separate machine with Queue. Prepare passwordless SSH and reachability between the specified private IPs. Each target gets a disposable directory and the exact candidate binary. The driver checks that all three SSH destinations have distinct Linux boot identities. The remote runner repeats the workflow with SIGKILL and a process-isolation test.

```sh
python3 tests/recovery.py --fifo --binary ./weeny-scheduler --queue-binary ./weeny-queue \
  --fixture-host 10.10.0.20 \
  --remote-node test@scheduler1,10.10.0.21 \
  --remote-node test@scheduler2,10.10.0.22 \
  --remote-node test@scheduler3,10.10.0.23
```

For network partition qualification, synchronize clocks and confirm the client endpoint follows the ready leader. Repeat the outage cohort and post-acceptance fault steps with the proxy in the Queue network path. Introduce a leader partition at the private network layer while keeping its Queue route up. Collect the three machine identities, versions, per-operation timestamps, network fault timings, Queue messages, and run history. Restore the link and verify all members converge. Keep service metrics and the reconciliation report with the exact binary digest. Local processes exercise election and durable replay, but do not measure cross-host behavior.

## Matched runs

Use `bench/run.py` for a one-shot burst of 100 schedules due in the same second. Each sends a distinct 1 KiB body to a fresh SQS queue with a fixed registration concurrency of 16. Use the same kernel and CPU architecture, SSD-backed storage, and CPU/memory limits for each candidate. Run one warm-up and at least three measured trials at 100 and 1,000 occurrences. Save the raw JSON, version/commit or image digest, durability settings, host size, and any rejected/missing jobs. Report the percentage received and withhold a completed-run p99 when any job never arrives.

`SentTimestamp` is the common queue-side proxy for acceptance, measured from the schedule’s nominal UTC timestamp. It can precede the durable HTTP response. For Weeny’s commit-boundary proof the proxy waits for the successful Queue response; the emulator comparisons use their exposed enqueue timestamps. Both timestamps and clock offset matter for cross-host comparisons. The driver computes nearest-rank p99, preserves raw timestamps, and optionally collects Docker CPU and memory samples. Use `python3 bench/summarize.py --queue-suffix=-q run.json` to aggregate full container samples and omit incomplete-run percentiles. Record median CPU and peak measured memory for the entire scheduler deployment. Sum across three voters at each sample. For an emulator that embeds SQS, its reported footprint includes SQS. For Weeny and Dkron, report Scheduler-only and Scheduler-plus-Queue figures separately. Do not present sampled CPU as CPU time. Use a cgroup `cpu.stat` delta when reporting total CPU.

Compare standalone Weeny Scheduler with [Floci](https://floci.io/floci/services/scheduler/) and [Overcast](https://github.com/overcast-sh/overcast) via their Scheduler and SQS endpoints. Pin Docker images. Enable disk-backed persistence where offered and capture dispatch tick configuration. Record whether the emulator supports an independently restartable Queue or leader failover before attributing a recovery result. For a single-process recovery comparison, supply `--fault-script` to stop the scheduler before schedules are due and restart it 10 seconds after they are due. A clean restart is a different workload from killing or partitioning a voter.

Compare three-voter Weeny with a three-server [Dkron](https://dkron.io/docs/architecture/) cluster. Register the same times as Dkron `@at` jobs and select exactly one tagged server per execution. The shell executor sends the same body to the same Weeny Queue using `wget` and an ephemeral SigV4 signature from disposable Queue benchmark credentials. The signature is valid within the Queue clock skew window, so keep these fault runs under five minutes. For leader failover, kill exactly the active leader before the cohort is due and report time to the first ready leader and to the last acceptance. Run the Queue-outage fault separately and report all absent or duplicate jobs. If a comparator does not resume a missed one-shot timer, record that outcome.

Example for configured endpoints and a dedicated disposable queue

```sh
python3 bench/run.py --backend weeny --scheduler-endpoint "$SCHEDULER" \
  --sqs-endpoint "$SQS" --queue-url "$QUEUE_URL" --queue-arn "$QUEUE_ARN" \
  --role "$ROLE_ARN" --container scheduler --output run.json
```

[Dkron](https://github.com/dkron-io/dkron) offers clustered cron and multiple executors. [Temporal](https://docs.temporal.io/schedule) is another option for workflow scheduling and durable workflow execution. [Kubernetes CronJobs](https://kubernetes.io/docs/concepts/workloads/controllers/cron-jobs/) suit teams that already operate a Kubernetes cluster. The two AWS emulators provide broader AWS-shaped development environments.
