# ARM64 Linux results, 29 November 2026

One timed trial per scenario on Docker Desktop's ARM64 Linux VM, kernel 6.10.14-linuxkit, with 14 virtual CPUs. Each service container was limited to two CPUs and 1 GiB of memory. Services used writable bind mounts on the same Linux VM. The Python driver ran on the Docker host. The queues were disposable. This fixture exercised process and container failure within one host.

Weeny Scheduler used the build from `38ddec9`. Weeny and Dkron sent to the same Weeny Queue journal build from `1dd791e929a41396e6bfa87ff880888e0f453464`. Dkron ran three servers with one eligible execution selected per schedule. Floci used its default 10-second Scheduler tick and WAL mode. Overcast ran its default disk-backed configuration. Both emulators used their bundled SQS.

| Candidate | Pinned OCI digest |
| --- | --- |
| Dkron 4.0.9 | `sha256:0dcfcbd5b63cbf4bd023ad8fe7da4e5913a3942e907bc3a6b35e009a733232de` |
| Floci 2.5.0 | `sha256:6239c04b56a0f7f8032e0ffd7d070c73394269212b9b340467e539e9f4d61788` |
| Overcast 0.0.1-alpha.44 | `sha256:04bab4cf968d9fc46845f921514490dc2b18b231c4a7ff68f64de639a80ebfc6` |

Floci's ARM64 application binary was extracted from its verified OCI layer and run under the common Linux base image because the local Docker image store ran out of space during a full pull.

The latency column uses SQS `SentTimestamp` as a queue-side proxy for acceptance. Docker CPU is peak sampled usage, where 100% is one core. CPU and memory cover all service containers including Queue. Each job had a distinct 1 KiB body. The [method](../../docs/benchmarks.md) describes workload registration, timings, and interpretation.

## Healthy workloads

| Candidate | 100 accepted | 100 p99 | 1,000 accepted | 1,000 p99 | Peak CPU at 1,000 | Peak memory at 1,000 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Weeny standalone | 100 | 397 ms | 1,000 | 910 ms | 56% | 26 MiB |
| Weeny three voters | 100 | 264 ms | 1,000 | 1,112 ms | 111% | 36 MiB |
| Dkron three voters | 100 | 146 ms | 1,000 | 1,564 ms | 517% | 757 MiB |
| Floci | 100 | 6,703 ms | 1,000 | 6,241 ms | 88% | 252 MiB |
| Overcast | 100 | 106 ms | 321 | — | 35% | 60 MiB |

The 100-job observation window was 25 seconds after the scheduled time. The 1,000-job window was 35 seconds. Overcast logged a full internal dispatch queue and deferred firings during its 1,000-job trial. The table uses the clean-queue rerun, where 321 distinct jobs accounted for 8,770 distinct SQS message IDs. The earlier run observed 324 distinct jobs. These counts describe the observation window. The Dkron figures include the cost of its shell and `wget` executor. At 1,000, peak scheduler-only memory was 18 MiB for Weeny standalone, 28 MiB for the Weeny cluster and 749 MiB for Dkron.

## 100 jobs during a process failure

The test sent SIGKILL to the standalone process or elected leader two seconds before the scheduled timestamp. It restarted the killed process ten seconds after that timestamp and observed the queue for another 25 seconds.

| Candidate | Jobs accepted in the window | Kill to last acceptance | Restart request to last acceptance |
| --- | ---: | ---: | ---: |
| Weeny standalone | 100 | 12.34 s | 0.34 s |
| Weeny three voters | 100 | 2.37 s | All accepted before restart |
| Dkron three voters | 65 | — | — |
| Floci | 100 | 22.76 s | 10.76 s |
| Overcast | 100 | 13.27 s | 1.27 s |

A separate Weeny recovery trial stopped Queue while eight jobs came due, killed the leader, restored Queue and reconciled all eight occurrence IDs against committed run history. In the crash-after-acceptance trial, Queue stored two physical messages with the same occurrence ID. The ledger recorded one unknown attempt and one accepted retry. Standard and FIFO SQS behavior, isolation of a lone voter, learner replacement, and backup restore into standalone and a new three-voter cluster passed on ARM64 Linux.

[Raw timestamps and Docker statistics](arm64-linuxkit-2026-11-29.json.gz) · [Test method and open-source alternatives](../../docs/benchmarks.md)

```sh
python3 bench/summarize.py --queue-suffix=-q bench/results/arm64-linuxkit-2026-11-29.json.gz
```
