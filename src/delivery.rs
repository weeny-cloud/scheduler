use crate::{
    auth,
    cluster::Engine,
    model::{self, Config, TargetKind},
    store::{self, Command, CompletionReport, DeliveryResult, Work},
    worker,
};
use chrono::{DateTime, SecondsFormat, Utc};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::task::JoinSet;

pub async fn run(engine: Engine, config: Arc<Config>, client: reqwest::Client, concurrency: usize) {
    let mut workers = JoinSet::new();
    loop {
        while let Some(result) = workers.try_join_next() {
            if let Err(error) = result {
                eprintln!("Delivery worker exited: {error}");
            }
        }
        let capacity = concurrency.saturating_sub(workers.len());
        let (delivery, maintenance) = if engine.may_dispatch() {
            store::work_due(&engine.db).await.unwrap_or_default()
        } else {
            (false, false)
        };
        if maintenance || (capacity != 0 && delivery) {
            let answer = engine
                .write(Command::Claim {
                    time: model::now(),
                    limit: capacity,
                })
                .await;
            if answer.status == 200 {
                match serde_json::from_value::<Vec<Work>>(answer.body) {
                    Ok(work) => {
                        for job in work {
                            let client = client.clone();
                            let config = config.clone();
                            let engine = engine.clone();
                            workers.spawn(async move {
                                let result = send(&client, &config, &job).await;
                                let outcome = CompletionReport {
                                    id: job.id,
                                    attempt: job.attempt,
                                    time: model::now(),
                                    result,
                                };
                                // If the leader was lost during the request, the durable lease
                                // expires and a new leader can retry this occurrence.
                                engine.write(Command::Complete { outcome }).await;
                            });
                        }
                    }
                    Err(error) => eprintln!("Invalid delivery claim response: {error}"),
                }
                tokio::task::yield_now().await;
                continue;
            }
        }
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_millis(100)) => {},
            Some(result) = workers.join_next() => {
                if let Err(error) = result { eprintln!("Delivery worker exited: {error}"); }
            }
        }
    }
}

async fn send(client: &reqwest::Client, config: &Config, job: &Work) -> DeliveryResult {
    if job.dead_letter {
        return send_sqs(client, config, job).await;
    }
    match model::target_kind(&job.target.arn) {
        Ok(TargetKind::Queue) => send_sqs(client, config, job).await,
        Ok(TargetKind::EventBus) => send_events(client, config, job).await,
        Ok(kind) => send_native(client, config, job, kind).await,
        Err(_) => rejected("Invalid saved target ARN"),
    }
}

async fn send_native(
    client: &reqwest::Client,
    config: &Config,
    job: &Work,
    kind: TargetKind,
) -> DeliveryResult {
    let Some(role) = config.roles.get(&job.target.role_arn) else {
        return rejected("Execution role is no longer configured");
    };
    let input = render_input(job, config, &scheduled_time(job));
    let (request, label) = match kind {
        TargetKind::Https => {
            let Some(target) = role.https_targets.get(&job.target.arn) else {
                return rejected("HTTPS target is no longer granted to the execution role");
            };
            let request = client
                .post(target.url.clone())
                .header("content-type", &target.content_type)
                .header("x-weeny-occurrence-id", &job.id)
                .body(input);
            let request = if let Some(token) = &target.bearer_token {
                request.bearer_auth(token)
            } else {
                request
            };
            (request, "HTTPS target")
        }
        TargetKind::Process => {
            let Some(target) = role.process_targets.get(&job.target.arn) else {
                return rejected("Process target is no longer granted to the execution role");
            };
            if input.len() > worker::MAX_INPUT {
                return rejected("Rendered worker input exceeds the delivery limit");
            }
            let mut url = target.worker_url.clone();
            url.set_path(&format!("/v1/runs/{}", job.id));
            (
                client
                    .post(url)
                    .bearer_auth(&target.token)
                    .json(&worker::Submission {
                        job: target.job.clone(),
                        input,
                    }),
                "Worker",
            )
        }
        TargetKind::Queue | TargetKind::EventBus => {
            unreachable!("AWS targets are dispatched separately")
        }
    };
    let Some(timeout) = request_timeout(job) else {
        return DeliveryResult::Expired;
    };
    let response = match request.timeout(timeout).send().await {
        Ok(response) => response,
        Err(error) => return transport_error(label, error),
    };
    let status = response.status();
    if (kind == TargetKind::Https && status.is_success())
        || (kind == TargetKind::Process && status == reqwest::StatusCode::ACCEPTED)
    {
        return DeliveryResult::Accepted {
            message_id: job.id.clone(),
        };
    }
    let reason = format!("{label} returned HTTP {}", status.as_u16());
    if transient_http(status) {
        retry(&reason, status.is_server_error() || status.as_u16() == 408)
    } else {
        rejected(&reason)
    }
}

fn request_timeout(job: &Work) -> Option<Duration> {
    let remaining = job.deadline - model::now();
    (remaining > 0).then(|| Duration::from_millis((remaining as u64).min(5000)))
}

fn transport_error(label: &str, err: reqwest::Error) -> DeliveryResult {
    if err.is_connect() {
        return retry(&format!("Could not connect to {label}"), false);
    }
    if err.is_timeout() {
        return retry(&format!("{label} request timed out"), true);
    }
    retry(&format!("{label} HTTP transport failed"), true)
}

fn transient_http(status: reqwest::StatusCode) -> bool {
    status.is_server_error() || matches!(status.as_u16(), 408 | 429)
}

async fn send_events(client: &reqwest::Client, config: &Config, job: &Work) -> DeliveryResult {
    let Some(bus) = config
        .roles
        .get(&job.target.role_arn)
        .and_then(|role| role.event_buses.get(&job.target.arn))
    else {
        return rejected("EventBridge bus is no longer granted to the execution role");
    };
    let Some(parameters) = &job.target.event_bridge_parameters else {
        return rejected("Missing saved EventBridge parameters");
    };
    let Some((region, _)) = model::event_bus_arn(&job.target.arn) else {
        return rejected("Invalid saved event bus ARN");
    };
    let detail = render_input(job, config, &scheduled_time(job));
    let body = json!({"Entries":[{
        "EventBusName":job.target.arn,
        "Source":parameters.source,
        "DetailType":parameters.detail_type,
        "Detail":detail,
        "Time":job.scheduled as f64 / 1000.0,
    }]})
    .to_string();
    let Ok(headers) = auth::sign_json(
        &bus.url,
        &bus.credentials,
        region,
        "events",
        "AWSEvents.PutEvents",
        body.as_bytes(),
    ) else {
        return rejected("Invalid EventBridge signing configuration");
    };
    let Some(timeout) = request_timeout(job) else {
        return DeliveryResult::Expired;
    };
    let mut response = match client
        .post(bus.url.clone())
        .timeout(timeout)
        .headers(headers)
        .body(body)
        .send()
        .await
    {
        Ok(response) => response,
        Err(error) => return transport_error("EventBridge", error),
    };
    let status = response.status();
    if transient_http(status) {
        return retry(
            "EventBridge request failed temporarily",
            status.as_u16() != 429,
        );
    }
    if !status.is_success() {
        return rejected(&format!("EventBridge returned HTTP {}", status.as_u16()));
    }
    let mut bytes = Vec::new();
    let value = loop {
        match response.chunk().await {
            Ok(Some(chunk)) if bytes.len() + chunk.len() <= 65_536 => {
                bytes.extend_from_slice(&chunk)
            }
            Ok(None) => break serde_json::from_slice::<Value>(&bytes).ok(),
            _ => break None,
        }
    };
    if let Some(value) = value {
        let entry = &value["Entries"][0];
        if let Some(id) = entry["EventId"]
            .as_str()
            .filter(|id| !id.is_empty() && id.len() <= 128)
        {
            return DeliveryResult::Accepted {
                message_id: id.into(),
            };
        }
        if let Some(code) = entry["ErrorCode"].as_str() {
            return if matches!(code, "InternalFailure" | "ThrottlingException") {
                retry("EventBridge entry failed temporarily", false)
            } else {
                rejected("EventBridge rejected the event entry")
            };
        }
    }
    retry("EventBridge response lacked a publish result", true)
}

async fn send_sqs(client: &reqwest::Client, config: &Config, job: &Work) -> DeliveryResult {
    let arn = if job.dead_letter {
        &job.target
            .dead_letter_config
            .as_ref()
            .expect("dead-letter phase has a destination")
            .arn
    } else {
        &job.target.arn
    };
    let Some(role) = config.roles.get(&job.target.role_arn) else {
        return rejected("Execution role is no longer configured");
    };
    let Some(queue) = role.queues.get(arn) else {
        return rejected("Destination queue is no longer granted to the execution role");
    };
    if arn.ends_with(".fifo") && !queue.content_based_deduplication {
        return rejected("FIFO content-based deduplication is no longer configured");
    }
    let Ok((region, _, _)) = model::queue_arn(arn) else {
        return rejected("Invalid saved SQS ARN");
    };
    let Ok(mut endpoint) = reqwest::Url::parse(&queue.url) else {
        return rejected("Invalid configured SQS URL");
    };
    endpoint.set_path("/");
    let wire = message(job, &queue.url, config);
    let body = match serde_json::to_vec(&wire) {
        Ok(body) => body,
        Err(_) => return rejected("Invalid message"),
    };
    let Some(credentials) = &role.credentials else {
        return rejected("Missing outgoing SQS credentials");
    };
    let headers = match auth::sign_json(
        &endpoint,
        credentials,
        region,
        "sqs",
        "AmazonSQS.SendMessage",
        &body,
    ) {
        Ok(headers) => headers,
        Err(_) => return rejected("Invalid outgoing SQS credentials"),
    };
    let Some(timeout) = request_timeout(job) else {
        return DeliveryResult::Expired;
    };
    let response = match client
        .post(endpoint)
        .headers(headers)
        .body(body)
        .timeout(timeout)
        .send()
        .await
    {
        Ok(response) => response,
        Err(err) => return transport_error("SQS", err),
    };
    let status = response.status();
    let code_header = response
        .headers()
        .get("x-amzn-errortype")
        .and_then(|h| h.to_str().ok())
        .map(str::to_owned);
    let body = if response.content_length().is_some_and(|size| size > 65_536) {
        None
    } else {
        response.json::<Value>().await.ok()
    };
    if status.is_success() {
        return match body
            .as_ref()
            .and_then(|v| v["MessageId"].as_str())
            .filter(|id| !id.is_empty() && id.len() <= 128)
        {
            Some(id) => DeliveryResult::Accepted {
                message_id: id.into(),
            },
            None => retry("SQS success response lacked a message ID", true),
        };
    }
    let code = code_header
        .as_deref()
        .or_else(|| body.as_ref().and_then(|v| v["__type"].as_str()))
        .unwrap_or_default()
        .rsplit('#')
        .next()
        .unwrap_or_default()
        .split(':')
        .next()
        .unwrap_or_default();
    let safe = code.len() <= 96
        && code
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'_');
    let reason = if code.is_empty() || !safe {
        format!("SQS returned HTTP {}", status.as_u16())
    } else {
        format!("SQS returned HTTP {} ({code})", status.as_u16())
    };
    if transient_http(status)
        || matches!(
            code,
            "RequestThrottled" | "ThrottlingException" | "KmsThrottled" | "RequestTimeout"
        )
    {
        retry(&reason, status.is_server_error() || status.as_u16() == 408)
    } else {
        rejected(&reason)
    }
}

fn rejected(error: &str) -> DeliveryResult {
    DeliveryResult::Reject {
        error: error.into(),
    }
}
fn retry(error: &str, uncertain: bool) -> DeliveryResult {
    DeliveryResult::Retry {
        error: error.into(),
        uncertain,
    }
}

fn string_attribute(value: &str) -> Value {
    json!({"DataType":"String","StringValue":value})
}

fn scheduled_time(job: &Work) -> String {
    DateTime::<Utc>::from_timestamp_millis(job.scheduled)
        .expect("validated scheduled time")
        .to_rfc3339_opts(
            if job.scheduled % 1000 == 0 {
                SecondsFormat::Secs
            } else {
                SecondsFormat::Millis
            },
            true,
        )
}

fn render_input(job: &Work, config: &Config, scheduled: &str) -> String {
    match &job.target.input {
        Some(text) => text.replace("<aws.scheduler.schedule-arn>",&job.arn)
            .replace("<aws.scheduler.scheduled-time>",scheduled)
            .replace("<aws.scheduler.execution-id>",&job.id)
            .replace("<aws.scheduler.attempt-number>",&job.phase_attempt.to_string()),
        None => json!({
            "version":"0","id":job.id,"detail-type":"Scheduled Event","source":"aws.scheduler",
            "account":config.account_id,"time":scheduled,"region":config.region,"resources":[job.arn],"detail":"{}",
        }).to_string(),
    }
}

fn message(job: &Work, queue_url: &str, config: &Config) -> Value {
    let scheduled = scheduled_time(job);
    let body = render_input(job, config, &scheduled);
    let mut wire = json!({"QueueUrl":queue_url,"MessageBody":body,"MessageAttributes":{
        "WeenyOccurrenceId":string_attribute(&job.id),
    }});
    let group = job
        .target
        .sqs_parameters
        .as_ref()
        .and_then(|s| s.message_group_id.as_deref());
    if job.dead_letter {
        let source_url = config
            .roles
            .get(&job.target.role_arn)
            .and_then(|role| role.queues.get(&job.target.arn))
            .map_or(job.target.arn.as_str(), |queue| queue.url.as_str());
        let is_queue = matches!(model::target_kind(&job.target.arn), Ok(TargetKind::Queue));
        let mut request = if is_queue {
            json!({"QueueUrl":source_url,"MessageBody":body})
        } else {
            json!({"TargetArn":job.target.arn,"MessageBody":body})
        };
        if let Some(group) = group {
            request["MessageGroupId"] = json!(group);
        }
        let mut dead_letter = request.to_string();
        let truncated = dead_letter.len() > 255_000;
        if truncated {
            let prefix = body.floor_char_boundary(100_000);
            request["MessageBody"] = json!(&body[..prefix]);
            dead_letter = request.to_string();
        }
        wire["MessageBody"] = json!(dead_letter);
        let attrs = &mut wire["MessageAttributes"];
        let error = job
            .target_error
            .as_deref()
            .unwrap_or("Target delivery failed");
        let code = error
            .rsplit_once(" (")
            .and_then(|(_, code)| code.strip_suffix(')'))
            .unwrap_or("AWS.Scheduler.InternalServerError");
        attrs["SCHEDULE_ARN"] = string_attribute(&job.arn);
        attrs["TARGET_ARN"] = string_attribute(if is_queue {
            "arn:aws:scheduler:::aws-sdk:sqs:sendMessage"
        } else {
            &job.target.arn
        });
        attrs["ERROR_CODE"] = string_attribute(code);
        attrs["ERROR_MESSAGE"] = string_attribute(error);
        attrs["EXECUTION_ID"] = string_attribute(&job.id);
        if let Some(reason) = &job.retry_condition {
            attrs["EXHAUSTED_RETRY_CONDITION"] = string_attribute(reason);
        }
        attrs["IS_PAYLOAD_TRUNCATED"] = string_attribute(if truncated { "true" } else { "false" });
        attrs["SCHEDULED_TIME"] = string_attribute(&scheduled);
        attrs["RETRY_ATTEMPTS"] = string_attribute(
            &job.attempt
                .saturating_sub(job.phase_attempt)
                .saturating_sub(1)
                .to_string(),
        );
    } else if let Some(group) = group {
        wire["MessageGroupId"] = json!(group);
    }
    wire
}
