# Run Weeny Scheduler on Linux

## Weeny deployment

Use a persistent Linux server with local SSD-backed storage and a static private address if it will join a cluster. Install the Linux executable on a Weeny server you control over SSH. On each box, install the service and put the filled-in configuration in a root-controlled directory.

```sh
sudo useradd --system --user-group --no-create-home --shell /usr/sbin/nologin weeny-scheduler
sudo install -m 0755 weeny-scheduler /usr/local/bin/weeny-scheduler
sudo install -d -m 0750 -o root -g weeny-scheduler /etc/weeny-scheduler
sudo install -m 0640 -o root -g weeny-scheduler scheduler.json /etc/weeny-scheduler/config.json
sudo install -m 0644 weeny-scheduler.service /etc/systemd/system/weeny-scheduler.service
sudo systemctl daemon-reload
sudo systemctl enable --now weeny-scheduler
curl --fail http://127.0.0.1:8600/readyz
```

Place Queue on the same machine for the single-machine recipe, or configure its private/TLS URL. Set the worker's SQS endpoint to Queue and producers' Scheduler endpoint to Scheduler. For access from another machine, put a TLS reverse proxy in front of the public API, with the original host, signed headers, and raw path/query forwarded byte for byte. Use an endpoint that preserves percent encoding in a tag ARN. Keep metrics and telemetry listeners on trusted networks.

Every configured access key authenticates requests to the whole local Scheduler account. Its configured role list controls what it can create or change targets to. A role maps to exact queue ARNs and separate outbound SQS credentials. Grant those credentials only `sqs:SendMessage` to the listed target and DLQ. A static outbound AWS session token is optional and requires operator rotation before expiry. Store the config file separately from backups. When rotating bindings or credentials in a cluster, keep configuration consistent on all voters.

[Configure HTTPS calls or deploy a process worker](native-targets.md). The Weeny recipe runs both apps on one server.

## Three hosts

Use three independently managed Linux hosts, each with its own persistent disk. Keep clocks synchronized with NTP and use a stable private name for each host. Run identical service binaries and queue mappings. Use the sample unit plus an `ExecStart` override containing the appropriate `--node-id` and `--cluster-listen <private-ip>:8601` on each host. A separate private API address for the client load balancer can be configured with `--listen`. Keep election and replication traffic on a trusted WireGuard or private network. For transport encryption between endpoints, advertise HTTPS origins terminated by a trusted reverse proxy.

Create a 32-byte or longer shared secret and set `WEENY_SCHEDULER_CLUSTER_TOKEN` in the permission-restricted systemd environment file on each voter. Keep port 8601 accessible only to the other voters and the operator. On exactly one healthy member, initialize the three voters once.

```sh
curl -fsS -X POST http://scheduler1.internal:8601/cluster/initialize \
  -H "Authorization: Bearer ${WEENY_SCHEDULER_CLUSTER_TOKEN}" \
  -H 'Content-Type: application/json' \
  -d '{"1":"http://scheduler1.internal:8601","2":"http://scheduler2.internal:8601","3":"http://scheduler3.internal:8601"}'
```

Configure a load balancer using active `GET /readyz` checks against all three client endpoints. Only a leader that can check quorum returns success. A follower returns 503 for signed management calls. Retry writes with the same SDK client token during leader changes. `/healthz` checks process liveness. `/metrics` exposes the local schedule count, run outcomes, leader state, and overdue pending work. Read only from the leader when reconciling `/runs`, which is SigV4 protected. The list is sorted by scheduled time descending. Request `?limit=100` and follow the returned `cursor`.

## Missed runs and retries

Each enabled schedule stores its next nominal due time. On restart, Scheduler walks missed occurrences in chronological order through the present, retaining a run-history row even when the target's event-age limit has elapsed. Expired work goes to the configured DLQ or records an expired outcome. Disabling a schedule stops new occurrences while disabled. When re-enabled, it resumes at the original rate phase from the current time, after any occurrence already materialized for the same revision. Materialized jobs keep their captured target after changes, disable, or deletion. Changing the timing definition replaces its cursor. `ActionAfterCompletion: DELETE` removes an exhausted schedule after its last captured run reaches a terminal state.

The first retry waits roughly one second, then backs off exponentially up to 60 seconds plus jitter, bounded by event age. The retry budget excludes the first target attempt. Permanent rejection goes directly to the DLQ if configured. The DLQ gets its own 24-hour age limit and up to 12 attempts. A leased send left over after a crash becomes `unknown` after its 15-second lease expires. A retry can duplicate a send if SQS accepted it. `dead_letter_failed` preserves the exhausted outcome in history. History is retained indefinitely in this version. Raft streams snapshot rows to files in the data directory, with memory sized for individual rows and transport chunks. Size disks and backup windows for retained history and space for both the current and next snapshot. Keep the snapshot files with the SQLite database when copying a stopped voter.

## Backup and restore

Group deletion commits a `DELETING` marker before acknowledging the request. The leader removes schedules in bounded batches. Already materialized occurrences retain their captured targets and can finish normally. A backup and restore preserves pending group deletions. Upgrade all voters before using the new management lifecycle. To roll back a cluster, finish pending deletions before taking the application backup for the previous binary.

Take a logical application backup from the quorum-ready leader. The command takes a consistent SQLite snapshot, including pending occurrences, in-flight attempts, idempotency tokens and history. It strips local consensus metadata. Backups contain request input and are sensitive. The upgraded binary reads snapshots stored by the preceding binary and keeps the same Raft transfer format. Once a voter publishes a file-backed snapshot, use the logical backup and fresh-cluster restore procedure below to roll back to the preceding binary. Upgrade all voters before resuming traffic so they handle schedule changes consistently.

```sh
umask 077
weeny-scheduler backup --data-dir /var/lib/weeny-scheduler --output ./scheduler-backup.sqlite
sha256sum scheduler-backup.sqlite > scheduler-backup.sqlite.sha256
```

For standalone recovery, stop or isolate the old instance. Restore in a fresh, empty directory. Reapply the same region, account, and permissions and bring up the service with that directory. Verify a known schedule and occurrence ID before changing client routing.

For whole-cluster disaster recovery, first fence **every** former voter and its access to Queue. Verify and copy the **same backup file** to each fresh node, with the same region, account and role mappings. Restore all three directories before starting the processes. Use a new cluster token and initialize as a new cluster. A backup taken before a send was recorded can replay that send with the original ID. Events and changes committed after the backup are outside its recovery point.

```sh
sha256sum -c scheduler-backup.sqlite.sha256
weeny-scheduler restore --data-dir /var/lib/weeny-scheduler-restored --input ./scheduler-backup.sqlite
```

## Replace one failed voter

1. Fence the failed member and keep the healthy majority online. Identify the ready leader and current members via the authenticated `/cluster/status` API.
2. Start a new server with a fresh empty directory, the same configuration, and a never-used positive node ID. Check the internal network path before requesting membership change.
3. Submit the replacement request to the ready leader. It adds a learner, waits for catch-up, then commits the new voting membership through Raft.

```sh
curl -fsS -X POST http://scheduler1.internal:8601/cluster/replace \
  -H "Authorization: Bearer ${WEENY_SCHEDULER_CLUSTER_TOKEN}" \
  -H 'Content-Type: application/json' \
  -d '{"failed":3,"new_id":4,"address":"http://scheduler4.internal:8601"}'
```

Inspect `/cluster/status` after a timeout. Verify three current voters, a caught-up replacement, and a quorum-ready leader. Then update the client load balancer. An unavailable second voter requires recovery of one original disk or full backup restore. Run the supplied recovery test before relying on a new deployment's network and storage configuration.
