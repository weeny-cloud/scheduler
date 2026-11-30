use crate::{auth, expression::Expression};
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use uuid::Uuid;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub region: String,
    pub account_id: String,
    pub outbound_ca_file: Option<std::path::PathBuf>,
    pub principals: BTreeMap<String, Principal>,
    pub roles: BTreeMap<String, Role>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Principal {
    pub secret_key: String,
    pub roles: BTreeSet<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Role {
    pub credentials: Option<AwsCredentials>,
    #[serde(default)]
    pub queues: BTreeMap<String, Queue>,
    #[serde(default)]
    pub https_targets: BTreeMap<String, HttpsTarget>,
    #[serde(default)]
    pub process_targets: BTreeMap<String, ProcessTarget>,
    #[serde(default)]
    pub event_buses: BTreeMap<String, EventBus>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AwsCredentials {
    pub access_key: String,
    pub secret_key: String,
    pub session_token: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Queue {
    pub url: String,
    #[serde(default)]
    pub content_based_deduplication: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HttpsTarget {
    pub url: reqwest::Url,
    pub bearer_token: Option<String>,
    #[serde(default = "json_content_type")]
    pub content_type: String,
}

fn json_content_type() -> String {
    "application/json".into()
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProcessTarget {
    pub worker_url: reqwest::Url,
    pub job: String,
    pub token: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EventBus {
    pub url: reqwest::Url,
    pub credentials: AwsCredentials,
}

pub fn event_bus_arn(arn: &str) -> Option<(&str, &str)> {
    let (region, account, resource) = split_target_arn(arn.strip_prefix("arn:aws:events:")?)?;
    let name = resource.strip_prefix("event-bus/")?;
    (valid_region(region) && is_account(account) && valid_name(name)).then_some((region, account))
}

#[derive(PartialEq, Eq)]
pub enum TargetKind {
    Queue,
    Https,
    Process,
    EventBus,
}

pub fn target_kind(arn: &str) -> Result<TargetKind> {
    if let Some(rest) = arn.strip_prefix("arn:weeny:scheduler:") {
        let (region, account, resource) =
            split_target_arn(rest).ok_or_else(|| anyhow::anyhow!("invalid Weeny target ARN"))?;
        ensure!(
            valid_region(region) && is_account(account),
            "invalid Weeny target ARN"
        );
        let (kind, name) = resource
            .split_once('/')
            .ok_or_else(|| anyhow::anyhow!("invalid Weeny target resource"))?;
        ensure!(valid_name(name), "invalid Weeny target name");
        return match kind {
            "https" => Ok(TargetKind::Https),
            "process" => Ok(TargetKind::Process),
            _ => anyhow::bail!("unknown Weeny target type"),
        };
    }
    if event_bus_arn(arn).is_some() {
        return Ok(TargetKind::EventBus);
    }
    queue_arn(arn)?;
    Ok(TargetKind::Queue)
}

fn split_target_arn(arn: &str) -> Option<(&str, &str, &str)> {
    let (region, rest) = arn.split_once(':')?;
    let (account, resource) = rest.split_once(':')?;
    Some((region, account, resource))
}

fn valid_region(region: &str) -> bool {
    !region.is_empty()
        && region
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

fn valid_url(url: &reqwest::Url) -> bool {
    url.host().is_some()
        && url.username().is_empty()
        && url.password().is_none()
        && url.fragment().is_none()
}

pub fn worker_token_valid(token: &str) -> bool {
    token.len() >= 32 && token.bytes().all(|b| b.is_ascii_graphic())
}

impl Config {
    pub fn validate(&self) -> Result<()> {
        ensure!(valid_region(&self.region), "invalid region");
        ensure!(
            is_account(&self.account_id),
            "account_id must contain 12 digits"
        );
        ensure!(
            !self.principals.is_empty(),
            "at least one principal is required"
        );
        for (key, principal) in &self.principals {
            ensure!(
                valid_access_key(key) && !principal.secret_key.is_empty(),
                "invalid Scheduler credentials"
            );
            ensure!(
                principal
                    .roles
                    .iter()
                    .all(|role| self.roles.contains_key(role)),
                "principal references unknown role"
            );
        }
        for (arn, role) in &self.roles {
            ensure!(valid_role(arn), "invalid role ARN");
            if !role.queues.is_empty() || role.credentials.is_some() {
                ensure!(
                    role.credentials.as_ref().is_some_and(
                        |c| valid_access_key(&c.access_key) && !c.secret_key.is_empty()
                    ),
                    "invalid SQS credentials"
                );
            }
            let prefix = format!("arn:weeny:scheduler:{}:{}:", self.region, self.account_id);
            for (arn, target) in &role.https_targets {
                ensure!(
                    arn.starts_with(&prefix) && target_kind(arn)? == TargetKind::Https,
                    "invalid HTTPS target ARN"
                );
                ensure!(
                    valid_url(&target.url) && target.url.scheme() == "https",
                    "HTTPS target requires an HTTPS URL"
                );
                ensure!(
                    !target.content_type.is_empty()
                        && target
                            .content_type
                            .parse::<reqwest::header::HeaderValue>()
                            .is_ok(),
                    "invalid HTTPS target content type"
                );
                ensure!(
                    target
                        .bearer_token
                        .as_ref()
                        .is_none_or(|token| !token.is_empty()
                            && token.bytes().all(|b| b.is_ascii_graphic())),
                    "invalid HTTPS bearer token"
                );
            }
            for (arn, target) in &role.process_targets {
                ensure!(
                    arn.starts_with(&prefix) && target_kind(arn)? == TargetKind::Process,
                    "invalid process target ARN"
                );
                let url = &target.worker_url;
                let loopback = match url.host() {
                    Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
                    Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
                    _ => false,
                };
                ensure!(
                    valid_url(url)
                        && (url.scheme() == "https" || (url.scheme() == "http" && loopback))
                        && url.path() == "/"
                        && url.query().is_none(),
                    "worker URL must be an HTTPS origin or a loopback HTTP origin"
                );
                ensure!(valid_name(&target.job), "invalid worker job name");
                ensure!(
                    worker_token_valid(&target.token),
                    "worker token must contain at least 32 printable non-space bytes"
                );
            }
            for (arn, target) in &role.event_buses {
                let url = &target.url;
                ensure!(
                    event_bus_arn(arn).is_some_and(|(region, _)| region == self.region),
                    "EventBridge target must be in Scheduler's region"
                );
                ensure!(
                    valid_url(url)
                        && matches!(url.scheme(), "http" | "https")
                        && url.path() == "/"
                        && url.query().is_none(),
                    "invalid EventBridge endpoint"
                );
                ensure!(
                    valid_access_key(&target.credentials.access_key)
                        && !target.credentials.secret_key.is_empty(),
                    "invalid EventBridge credentials"
                );
            }
            for (arn, q) in &role.queues {
                let (region, account, name) = queue_arn(arn)?;
                let url = reqwest::Url::parse(&q.url)?;
                ensure!(
                    matches!(url.scheme(), "http" | "https")
                        && url.host().is_some()
                        && url.username().is_empty()
                        && url.password().is_none()
                        && url.query().is_none()
                        && url.fragment().is_none(),
                    "invalid queue URL"
                );
                let suffix = format!("/{account}/{name}");
                ensure!(
                    url.path().ends_with(&suffix),
                    "queue URL must end in its ARN's /account/name"
                );
                ensure!(!region.is_empty(), "invalid queue region");
                ensure!(
                    !q.content_based_deduplication || name.ends_with(".fifo"),
                    "content-based deduplication requires FIFO"
                );
            }
        }
        Ok(())
    }

    pub fn schedule_arn_prefix(&self) -> String {
        format!(
            "arn:aws:scheduler:{}:{}:schedule",
            self.region, self.account_id
        )
    }

    pub fn group_arn(&self, name: &str) -> String {
        format!("{}-group/{name}", self.schedule_arn_prefix())
    }

    pub fn authorize(&self, access: &str, target: &Target) -> Result<()> {
        let role = &target.role_arn;
        ensure!(
            self.principals[access].roles.contains(role),
            "execution role is not granted to this credential"
        );
        let role = &self.roles[role];
        match target_kind(&target.arn)? {
            TargetKind::Queue => {
                let queue = role.queues.get(&target.arn).ok_or_else(|| {
                    anyhow::anyhow!("target queue is not granted to this execution role")
                })?;
                ensure!(
                    !target.arn.ends_with(".fifo") || queue.content_based_deduplication,
                    "FIFO target requires content-based deduplication"
                );
            }
            TargetKind::Https => ensure!(
                role.https_targets.contains_key(&target.arn),
                "HTTPS target is not granted to this execution role"
            ),
            TargetKind::EventBus => ensure!(
                role.event_buses.contains_key(&target.arn),
                "EventBridge bus is not granted to this execution role"
            ),
            TargetKind::Process => ensure!(
                role.process_targets.contains_key(&target.arn),
                "process target is not granted to this execution role"
            ),
        }
        if let Some(dlq) = &target.dead_letter_config {
            ensure!(
                role.queues.contains_key(&dlq.arn),
                "dead-letter queue is not granted to this execution role"
            );
        }
        Ok(())
    }
}

fn valid_access_key(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

fn is_account(s: &str) -> bool {
    s.len() == 12 && s.bytes().all(|b| b.is_ascii_digit())
}

fn valid_role(arn: &str) -> bool {
    let Some((account, role)) = arn
        .strip_prefix("arn:aws:iam::")
        .and_then(|a| a.split_once(":role/"))
    else {
        return false;
    };
    is_account(account)
        && !role.is_empty()
        && role
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"/_+=,.@-".contains(&b))
}

pub fn queue_arn(arn: &str) -> Result<(&str, &str, &str)> {
    let segments: Vec<_> = arn.split(':').collect();
    let ["arn", "aws", "sqs", region, account, name] = segments.as_slice() else {
        anyhow::bail!("only templated SQS queue ARNs are supported")
    };
    let short = name.strip_suffix(".fifo").unwrap_or(name);
    ensure!(
        !region.is_empty()
            && region
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            && is_account(account)
            && !short.is_empty()
            && name.len() <= 80
            && short
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_'),
        "invalid SQS queue ARN"
    );
    Ok((region, account, name))
}

pub fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
}

pub fn default_group() -> String {
    "default".to_owned()
}
fn default_timezone() -> String {
    "UTC".to_owned()
}

#[derive(Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "UPPERCASE")]
pub enum State {
    Enabled,
    Disabled,
}

#[derive(Clone, Copy, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "UPPERCASE")]
pub enum Completion {
    #[default]
    None,
    Delete,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct Definition {
    #[serde(default)]
    pub action_after_completion: Completion,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_date: Option<f64>,
    pub flexible_time_window: Window,
    #[serde(default = "default_group")]
    pub group_name: String,
    pub schedule_expression: String,
    #[serde(default = "default_timezone")]
    pub schedule_expression_timezone: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_date: Option<f64>,
    #[serde(default = "enabled")]
    pub state: State,
    pub target: Target,
}

fn enabled() -> State {
    State::Enabled
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct Window {
    pub mode: Mode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub maximum_window_in_minutes: Option<u32>,
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum Mode {
    Off,
    Flexible,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct Target {
    pub arn: String,
    pub role_arn: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sqs_parameters: Option<SqsParameters>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub event_bridge_parameters: Option<EventBridgeParameters>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dead_letter_config: Option<DeadLetterConfig>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_policy: Option<RetryPolicy>,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct EventBridgeParameters {
    pub source: String,
    pub detail_type: String,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct SqsParameters {
    pub message_group_id: Option<String>,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct DeadLetterConfig {
    pub arn: String,
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct RetryPolicy {
    #[serde(default = "default_age")]
    pub maximum_event_age_in_seconds: u32,
    #[serde(default = "default_retries")]
    pub maximum_retry_attempts: u32,
}

fn default_age() -> u32 {
    86400
}
fn default_retries() -> u32 {
    185
}
impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            maximum_event_age_in_seconds: default_age(),
            maximum_retry_attempts: default_retries(),
        }
    }
}

pub fn unix_millis(seconds: f64) -> i64 {
    (seconds * 1000.0).round() as i64
}
pub fn unix_seconds(ms: i64) -> f64 {
    ms as f64 / 1000.0
}
pub fn now() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

impl Definition {
    pub fn validate(&self, time: i64) -> Result<()> {
        ensure!(valid_name(&self.group_name), "invalid schedule group name");
        ensure!(
            self.description
                .as_ref()
                .is_none_or(|d| d.chars().count() <= 512),
            "description exceeds 512 characters"
        );
        ensure!(
            (1..=50).contains(&self.schedule_expression_timezone.len()),
            "invalid timezone length"
        );
        let expression = self.expression()?;
        for date in [self.start_date, self.end_date].into_iter().flatten() {
            ensure!(
                (0.0..7_258_118_400.0).contains(&date),
                "schedule bounds must be between 1970 and 2199"
            );
        }
        if let Some(end) = self.end_date {
            let invalid = match self.start_date {
                Some(start) => start > end,
                None => !matches!(expression, Expression::At(_)) && unix_seconds(time) >= end,
            };
            ensure!(
                !invalid,
                "The StartDate you specify must come before the EndDate."
            );
        }
        match (
            self.flexible_time_window.mode,
            self.flexible_time_window.maximum_window_in_minutes,
        ) {
            (Mode::Off, None) | (Mode::Flexible, Some(1..=1440)) => {}
            _ => anyhow::bail!("OFF takes no maximum window, FLEXIBLE requires 1–1440 minutes"),
        }
        self.target.validate()
    }

    pub fn expression(&self) -> Result<Expression> {
        let timezone = self
            .schedule_expression_timezone
            .parse()
            .map_err(|_| anyhow::anyhow!("unknown IANA timezone"))?;
        Expression::parse(&self.schedule_expression, timezone)
    }

    pub fn anchor(&self, now: i64) -> i64 {
        let start = self.start_date.map(unix_millis);
        if self.schedule_expression.starts_with("cron(") {
            // Use the configured lower bound if present; do not materialize before creation.
            start.unwrap_or(now)
        } else {
            start.unwrap_or(now).max(0)
        }
    }
}

impl Target {
    fn validate(&self) -> Result<()> {
        let kind = target_kind(&self.arn)?;
        ensure!(valid_role(&self.role_arn), "invalid RoleArn");
        if kind == TargetKind::Queue {
            let is_fifo = self.arn.ends_with(".fifo");
            match self
                .sqs_parameters
                .as_ref()
                .and_then(|p| p.message_group_id.as_ref())
            {
                Some(id) => ensure!(
                    is_fifo
                        && (1..=128).contains(&id.len())
                        && id.bytes().all(|b| b.is_ascii_graphic()),
                    "SqsParameters.MessageGroupId requires FIFO and 1–128 ASCII letters, digits or punctuation"
                ),
                None => ensure!(
                    !is_fifo,
                    "FIFO target requires SqsParameters.MessageGroupId"
                ),
            }
        } else {
            ensure!(
                self.sqs_parameters.is_none(),
                "SqsParameters requires an SQS target"
            );
        }
        if kind == TargetKind::EventBus {
            let parameters = self
                .event_bridge_parameters
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("EventBridgeParameters are required"))?;
            ensure!(
                (1..=256).contains(&parameters.source.len())
                    && !parameters.source.starts_with("aws.")
                    && parameters
                        .source
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"/._-".contains(&b)),
                "invalid EventBridge source"
            );
            ensure!(
                (1..=128).contains(&parameters.detail_type.len()),
                "invalid EventBridge detail type"
            );
            if let Some(input) = &self.input {
                ensure!(
                    serde_json::from_str::<serde_json::Value>(input).is_ok_and(|v| v.is_object()),
                    "EventBridge target Input must be a JSON object"
                );
            }
        } else {
            ensure!(
                self.event_bridge_parameters.is_none(),
                "EventBridgeParameters require an event bus"
            );
        }
        if let Some(input) = &self.input {
            ensure!(
                (1..=262_144).contains(&input.len()),
                "Input must contain 1–262144 bytes"
            );
            ensure!(input.chars().all(|c| matches!(c, '\x09' | '\x0a' | '\x0d' | '\u{20}'..='\u{d7ff}' | '\u{e000}'..='\u{fffd}' | '\u{10000}'..='\u{10ffff}')), "Input contains invalid characters");
        }
        if let Some(dlq) = &self.dead_letter_config {
            queue_arn(&dlq.arn)?;
            ensure!(
                !dlq.arn.ends_with(".fifo") && dlq.arn != self.arn,
                "dead-letter queue must be a separate SQS Standard queue"
            );
        }
        if let Some(policy) = self.retry_policy {
            ensure!(
                (60..=86400).contains(&policy.maximum_event_age_in_seconds)
                    && policy.maximum_retry_attempts <= 185,
                "retry age must be 60–86400 seconds and maximum retries 0–185"
            );
        }
        Ok(())
    }
}

#[derive(Clone, Deserialize, Serialize)]
pub struct Schedule {
    pub arn: String,
    pub name: String,
    pub definition: Definition,
    pub created: i64,
    pub modified: i64,
    pub revision: Uuid,
    pub anchor: i64,
}

#[derive(Deserialize, Serialize)]
pub struct Tag {
    #[serde(rename = "Key")]
    pub key: String,
    #[serde(rename = "Value")]
    pub value: String,
}

pub fn tags_valid(tags: &[Tag]) -> bool {
    let mut keys = BTreeSet::new();
    tags.len() <= 50
        && tags
            .iter()
            .all(|t| tag_key_valid(&t.key) && t.value.chars().count() <= 256 && keys.insert(&t.key))
}

pub fn tag_key_valid(key: &str) -> bool {
    (1..=128).contains(&key.chars().count()) && !key.to_ascii_lowercase().starts_with("aws:")
}

pub fn occurrence_id(revision: Uuid, scheduled: i64) -> String {
    let hash = auth::digest(format!("{revision}/{scheduled}").as_bytes());
    format!(
        "{}-{}-{}-{}-{}",
        &hash[..8],
        &hash[8..12],
        &hash[12..16],
        &hash[16..20],
        &hash[20..32]
    )
}

pub fn first_delivery(id: &str, scheduled: i64, definition: &Definition) -> i64 {
    let maximum = definition
        .flexible_time_window
        .maximum_window_in_minutes
        .unwrap_or(0) as i64
        * 60_000;
    let seed = u64::from_str_radix(&id[..8], 16).expect("occurrence id is hexadecimal");
    let age = i64::from(
        definition
            .target
            .retry_policy
            .unwrap_or_default()
            .maximum_event_age_in_seconds,
    ) * 1000;
    scheduled + (seed % (maximum.min(age - 1000) + 1) as u64) as i64
}
