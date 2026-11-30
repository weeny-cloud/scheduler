# AWS compatibility

The service implements the Scheduler REST JSON management protocol. Set the SDK endpoint to Scheduler and sign for the configured region and the `scheduler` service.

| API | Supported behavior |
| --- | --- |
| CreateSchedule, UpdateSchedule, GetSchedule, DeleteSchedule | Named schedules in `default` or an explicit group. PUT replaces optional fields with supplied values or defaults. An existing schedule name conflicts on create even with the original `ClientToken`. Repeating an update applies its fields again. Repeating a delete on an absent resource returns `ResourceNotFoundException` even with the same token. |
| ListSchedules | `GroupName`, `NamePrefix`, `State`, `MaxResults`, and `NextToken`. |
| CreateScheduleGroup, GetScheduleGroup, DeleteScheduleGroup, ListScheduleGroups | Default group without creation or modification timestamps, prefix filtering and pagination, name conflicts on repeated creates, and cascading deletion. A deleting group remains visible as `DELETING` until its schedules and the group are removed. |
| TagResource, UntagResource, ListTagsForResource | Tags on schedule groups. Tag names are case-sensitive. |

Schedule fields include `Description`, `ActionAfterCompletion`, `GroupName`, `ScheduleExpression`, `ScheduleExpressionTimezone`, `StartDate`, `EndDate`, `State`, `FlexibleTimeWindow`, and `Target`. SDK timestamps are epoch seconds. GetSchedule includes the effective retry policy, with defaults of 86,400 seconds and 185 attempts. `at` uses local wall time and ignores schedule bounds. Recurring schedules with an omitted StartDate require an EndDate after the time of the request. Rate days are 24 hours. AWS cron uses six fields and supports lists, ranges, steps, names, `?`, `L`, `W`, and `#`. Cron skips nonexistent DST wall times and evaluates ambiguous times once at the later instant. Flexible windows choose a stable offset up to the requested window and the configured event-age deadline. Start/end bounds and calendar years are supported through 2199.

AWS templated targets include SQS `SendMessage` and EventBridge `PutEvents` to a configured bus in the same region. [HTTPS and named Linux processes](native-targets.md) are explicit Weeny targets. Unsupported target ARNs, customer-managed KMS settings, and unknown fields fail validation. Queue ARN and role must be mapped in the operator config. Standard queues accept `Input`, `RetryPolicy`, and a Standard `DeadLetterConfig`. A FIFO target requires `SqsParameters.MessageGroupId` and a binding marked `content_based_deduplication: true`. Set `ContentBasedDeduplication` on the real queue before using that binding. Scheduler validates the operator-provided binding locally, including during an SQS outage. Queue-side deduplication uses the rendered body, so include a scheduled-time context value if successive occurrences must carry distinct bodies. A Weeny binding uses an exact queue URL whose path ends with `/<account>/<queue-name>`.

An execution role can bind an event bus ARN under `event_buses`, with a root endpoint `url` and separate SigV4 `credentials`. Use the normal `EventBridgeParameters.Source` and `EventBridgeParameters.DetailType` fields on a schedule, with an object encoded as the `Target.Input` string. The call uses the nominal schedule time for the event timestamp. It retries transient transport or entry failures, and records EventBridge's event ID as the destination receipt. The usual Scheduler context substitutions can include the stable execution ID in the payload for downstream deduplication. [AWS EventBridgeParameters](https://docs.aws.amazon.com/scheduler/latest/APIReference/API_EventBridgeParameters.html)

For a local bus, configure this binding inside the existing role.

```json
{
  "event_buses": {
    "arn:aws:events:us-east-1:000000000000:event-bus/jobs": {
      "url": "http://127.0.0.1:8700/",
      "credentials": {
        "access_key": "scheduler-publisher",
        "secret_key": "replace-with-the-bus-credential"
      }
    }
  }
}
```

```sh
aws scheduler create-schedule --name publish-heartbeat \
  --schedule-expression 'rate(5 minutes)' \
  --flexible-time-window '{"Mode":"OFF"}' \
  --target '{"Arn":"arn:aws:events:us-east-1:000000000000:event-bus/jobs","RoleArn":"arn:aws:iam::000000000000:role/scheduler","EventBridgeParameters":{"Source":"example.jobs","DetailType":"Heartbeat"},"Input":"{\"execution\":\"<aws.scheduler.execution-id>\"}"}'
```

The body is unchanged apart from the AWS context substitutions for schedule ARN, scheduled time, execution ID, and attempt number. Omitted input generates a default scheduled event. The Weeny execution ID remains stable across attempts and is also available as the `WeenyOccurrenceId` message attribute. Attempt number can change the rendered payload and therefore FIFO content-based deduplication. The target's SQS message size limit still applies to the rendered message and its attributes.

The DLQ message body describes the failed SQS request. Attributes report the schedule, occurrence ID, and failure cause. The `ERROR_MESSAGE` value uses a sanitized status and code. Large failed requests can have the embedded input truncated and are marked with `IS_PAYLOAD_TRUNCATED`.

The repo includes [the AWS SDK behavior suite](../tests/contract.py) for the common contract. IAM policy evaluation, STS role assumption, temporary inbound SigV4 session keys, KMS, universal targets, AWS throttling quotas, and AWS partition variants are outside this implementation. Weeny's exact dispatch timing, ledger, and downtime behavior are documented separately.

[Scheduler API reference](https://docs.aws.amazon.com/scheduler/latest/APIReference/API_Operations.html) · [Schedule types](https://docs.aws.amazon.com/scheduler/latest/UserGuide/schedule-types.html) · [SQS parameters](https://docs.aws.amazon.com/scheduler/latest/APIReference/API_SqsParameters.html) · [Dead-letter events](https://docs.aws.amazon.com/scheduler/latest/UserGuide/configuring-schedule-dlq.html)
