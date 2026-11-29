# HTTPS and Linux process targets

Use the regular `aws scheduler create-schedule` command with a local Weeny target ARN. The Scheduler principal still needs the role named in `RoleArn`. The operator binds each target name to a destination in the private config file. Weeny targets use the `arn:weeny:scheduler:<region>:<account>:https/<name>` and `arn:weeny:scheduler:<region>:<account>:process/<name>` forms. Existing AWS SQS target ARNs use their original format.

## HTTPS

Add a binding under the role's `https_targets`. Scheduler sends a POST with the rendered `Target.Input` as its body and a stable `X-Weeny-Occurrence-Id` header. The default content type is `application/json`. If you omit `Input`, the body is the default Scheduler event. Set `bearer_token` in the binding when the handler needs an Authorization header. Use `outbound_ca_file` at the top level for a private CA PEM bundle. Standard HTTPS trust roots are available by default.

```json
"https_targets": {
  "arn:weeny:scheduler:us-east-1:000000000000:https/report": {
    "url": "https://reports.example.com/jobs/daily",
    "bearer_token": "replace-with-the-endpoint-token"
  }
}
```

A 2xx response marks delivery accepted. Timeouts, connection failures, HTTP 408, 429 and 5xx use the schedule's existing retry policy. Other responses are terminal, including redirects. A standard SQS dead-letter destination is optional. Return success after your handler has accepted the work and deduplicate by occurrence ID when recording side effects.

## Linux process

Run the same binary in worker mode with [a private job configuration](../packaging/worker.example.json), its own durable data directory and a random shared token of at least 32 characters.

```sh
export WEENY_SCHEDULER_WORKER_TOKEN='<your-worker-token>'
weeny-scheduler worker --config worker.json --data-dir ./worker-data
```

Register the worker in the Scheduler role.

```json
"process_targets": {
  "arn:weeny:scheduler:us-east-1:000000000000:process/daily-report": {
    "worker_url": "http://127.0.0.1:8602",
    "job": "daily-report",
    "token": "replace-with-the-same-worker-token"
  }
}
```

An operator registers the executable and arguments on the worker. Schedule input goes to stdin. The environment contains a fixed default PATH, any variables from the job's configured `env`, and `WEENY_OCCURRENCE_ID`. The worker starts up to four jobs by default, with an optional `--concurrency` override. Each job can set `timeout_seconds` to between 1 and 86,400 seconds, with a 900-second default. The worker records the exit code, signal and up to 16 KiB from each output stream.

A worker can run on the Scheduler host or on another Linux machine. Use a loopback IP for plain HTTP or put the worker behind an HTTPS reverse proxy for remote access. Point every Scheduler voter at the same worker for a given job. That keeps the worker's deduplication ledger in one place during Scheduler failover. Run the worker as a dedicated service user with the files and permissions its jobs need.

The worker persists the occurrence before responding with HTTP 202. Scheduler then records delivery as accepted. Read the actual process result from the worker with the same occurrence ID.

```sh
curl -fsS -H "Authorization: Bearer ${WEENY_SCHEDULER_WORKER_TOKEN}" \
  "http://127.0.0.1:8602/v1/runs/${OCCURRENCE_ID}"
```

A repeat trigger for the same job and occurrence ID returns the existing receipt. After worker restart, accepted queued jobs resume and previously running commands can execute again with the same ID. Use it when recording side effects. A terminal nonzero exit stays in worker history. Scheduler retry and dead-letter policies apply to delivery to the worker. Job history and logs live in the worker data directory. To back up a worker, stop the service and copy its complete data directory. The [systemd unit](../packaging/weeny-scheduler-worker.service) supervises the worker and shuts down its job processes with the service.

## Create the schedule

```sh
aws scheduler create-schedule --name daily-report \
  --schedule-expression 'cron(0 8 * * ? *)' \
  --schedule-expression-timezone 'Europe/London' \
  --flexible-time-window '{"Mode":"OFF"}' \
  --target '{"Arn":"arn:weeny:scheduler:us-east-1:000000000000:process/daily-report","RoleArn":"arn:aws:iam::000000000000:role/scheduler","Input":"{\"kind\":\"daily\"}"}'
```

Use the HTTPS binding ARN in `Target.Arn` to schedule the POST instead. Native targets share schedule groups, time zones, retries, flexible windows and the existing durable Scheduler run ledger.
