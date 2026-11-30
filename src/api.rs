use crate::{
    auth,
    cluster::Engine,
    model::{self, Config, Definition, Schedule, Tag},
    store::{self, Answer, Command, Idempotency, Mutation},
};
use anyhow::Result;
use axum::{
    Json, Router,
    body::{Body, to_bytes},
    extract::State,
    http::{Method, StatusCode, Uri},
    response::{IntoResponse, Response},
    routing::get,
};
use rusqlite::{Connection, OptionalExtension, params};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Arc};
use uuid::Uuid;

#[derive(Clone)]
struct App {
    engine: Engine,
    config: Arc<Config>,
}

pub fn router(engine: Engine, config: Arc<Config>) -> Router {
    Router::new()
        .route("/healthz", get(|| async { StatusCode::NO_CONTENT }))
        .route("/readyz", get(ready))
        .route("/metrics", get(metrics))
        .fallback(handle)
        .with_state(App { engine, config })
}

async fn ready(State(app): State<App>) -> StatusCode {
    if app.engine.ready().await {
        StatusCode::NO_CONTENT
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

async fn metrics(State(app): State<App>) -> Response {
    let leader = app.engine.may_dispatch();
    let result = app.engine.db.run(move |conn| {
        let mut output = format!("# TYPE weeny_scheduler_leader gauge\nweeny_scheduler_leader {}\n", u8::from(leader));
        let schedules: u64 = conn.query_row("SELECT count(*) FROM schedules", [], |r| r.get(0))?;
        let mut stmt = conn.prepare("SELECT coalesce(outcome,'pending'),count(*) FROM runs GROUP BY outcome")?;
        output.push_str(&format!("# TYPE weeny_scheduler_schedules gauge\nweeny_scheduler_schedules {schedules}\n# TYPE weeny_scheduler_runs gauge\n"));
        for row in stmt.query_map([], |r| Ok((r.get::<_,String>(0)?,r.get::<_,u64>(1)?)))? {
            let (outcome,count) = row?;
            output.push_str(&format!("weeny_scheduler_runs{{outcome=\"{outcome}\"}} {count}\n"));
        }
        let oldest: Option<i64> = conn.query_row("SELECT min(available) FROM runs WHERE outcome IS NULL",[],|r| r.get(0))?;
        let lag = oldest.map_or(0.0, |time| model::unix_seconds((model::now()-time).max(0)));
        output.push_str(&format!("# TYPE weeny_scheduler_pending_lag_seconds gauge\nweeny_scheduler_pending_lag_seconds {lag}\n"));
        Ok(output)
    }).await;
    match result {
        Ok(text) => ([("content-type", "text/plain; version=0.0.4")], text).into_response(),
        Err(_) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

async fn handle(State(app): State<App>, request: axum::http::Request<Body>) -> Response {
    let (parts, body) = request.into_parts();
    let body = match to_bytes(body, 2 * 1024 * 1024).await {
        Ok(body) => body,
        Err(_) => return render(Answer::invalid("Request exceeds maximum body size")),
    };
    let Some(access) = auth::verify(
        &parts.method,
        &parts.uri,
        &parts.headers,
        &body,
        &app.config.region,
        |key| {
            app.config
                .principals
                .get(key)
                .map(|principal| principal.secret_key.as_str())
        },
    ) else {
        return render(Answer::error(
            403,
            "SignatureDoesNotMatch",
            "Invalid or expired SigV4 request",
        ));
    };
    match Parsed::new(parts.method, parts.uri, &body).and_then(|p| prepare(&app, &access, p)) {
        Ok(Request::Write(command)) => render(app.engine.write(command).await),
        Ok(Request::Read(query)) => {
            if !app.engine.ready().await {
                return render(Answer::unavailable());
            }
            match app.engine.db.run(move |conn| read(conn, query)).await {
                Ok(answer) => render(answer),
                Err(e) => {
                    eprintln!("Scheduler read failed: {e:#}");
                    render(Answer::unavailable())
                }
            }
        }
        Err(answer) => render(answer),
    }
}

fn render(answer: Answer) -> Response {
    let status = StatusCode::from_u16(answer.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let code = answer
        .body
        .get("__type")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let mut response = (status, Json(answer.body)).into_response();
    response.headers_mut().insert(
        "x-amzn-requestid",
        Uuid::new_v4().to_string().parse().unwrap(),
    );
    if let Some(code) = code {
        response
            .headers_mut()
            .insert("x-amzn-errortype", code.parse().unwrap());
    }
    response
}

type ApiResult<T> = Result<T, Answer>;

struct Parsed {
    method: Method,
    uri: Uri,
    segments: Vec<String>,
    query: BTreeMap<String, Vec<String>>,
    body: Value,
}

impl Parsed {
    fn new(method: Method, uri: Uri, bytes: &[u8]) -> ApiResult<Self> {
        let segments = uri
            .path()
            .strip_prefix('/')
            .unwrap_or_default()
            .split('/')
            .map(auth::decode)
            .collect::<Option<Vec<_>>>()
            .ok_or_else(|| Answer::invalid("Invalid URL path"))?;
        let mut query = BTreeMap::<String, Vec<String>>::new();
        for raw in uri
            .query()
            .unwrap_or_default()
            .split('&')
            .filter(|p| !p.is_empty())
        {
            let (key, value) = raw.split_once('=').unwrap_or((raw, ""));
            query
                .entry(auth::decode(key).ok_or_else(|| Answer::invalid("Invalid query"))?)
                .or_default()
                .push(auth::decode(value).ok_or_else(|| Answer::invalid("Invalid query"))?);
        }
        let body = if bytes.is_empty() {
            json!({})
        } else {
            serde_json::from_slice::<Value>(bytes)
                .map_err(|_| Answer::invalid("Invalid JSON body"))?
        };
        if !body.is_object() {
            return Err(Answer::invalid("Expected a JSON object"));
        }
        Ok(Self {
            method,
            uri,
            segments,
            query,
            body,
        })
    }

    fn param(&self, name: &str) -> ApiResult<Option<&str>> {
        match self.query.get(name).map(Vec::as_slice) {
            None => Ok(None),
            Some([one]) => Ok(Some(one)),
            _ => Err(Answer::invalid(format!("Duplicate {name} parameter"))),
        }
    }

    fn check(&self, query: &[&str], body: Option<&[&str]>) -> ApiResult<()> {
        for key in self.query.keys() {
            if !query.contains(&key.as_str()) {
                return Err(Answer::invalid(format!("Unsupported query field {key}")));
            }
        }
        if let Some(fields) = body {
            for key in self.body.as_object().unwrap().keys() {
                if !fields.contains(&key.as_str()) {
                    return Err(Answer::invalid(format!("Unsupported body field {key}")));
                }
            }
        }
        Ok(())
    }

    fn body_field<T: DeserializeOwned>(&self, field: &str) -> ApiResult<Option<T>> {
        self.body
            .get(field)
            .map(|v| {
                serde_json::from_value(v.clone())
                    .map_err(|_| Answer::invalid(format!("Invalid {field}")))
            })
            .transpose()
    }

    fn limit(&self, field: &str, max: usize) -> ApiResult<usize> {
        let Some(raw) = self.param(field)? else {
            return Ok(max);
        };
        raw.parse::<usize>()
            .ok()
            .filter(|&n| (1..=max).contains(&n))
            .ok_or_else(|| Answer::invalid(format!("{field} must be between 1 and {max}")))
    }

    fn token(&mut self, access: &str, operation: &str) -> ApiResult<Option<Idempotency>> {
        let raw = if self.method == Method::DELETE {
            self.param("clientToken")?.map(str::to_owned)
        } else {
            self.body
                .as_object_mut()
                .unwrap()
                .remove("ClientToken")
                .map(|value| {
                    value
                        .as_str()
                        .map(str::to_owned)
                        .ok_or_else(|| Answer::invalid("ClientToken must be a string"))
                })
                .transpose()?
        };
        let Some(token) = raw else {
            return Ok(None);
        };
        if token.is_empty()
            || token.len() > 64
            || !token
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b))
        {
            return Err(Answer::invalid("Invalid ClientToken"));
        }
        let group = self.param("groupName")?.unwrap_or_default();
        let fingerprint =
            auth::digest(format!("{}\n{group}\n{}", self.uri.path(), self.body).as_bytes());
        Ok(Some(Idempotency {
            access: access.into(),
            operation: operation.into(),
            token,
            fingerprint,
        }))
    }
}

enum Request {
    Read(Query),
    Write(Command),
}

enum Query {
    Schedule {
        group: String,
        name: String,
    },
    Group {
        name: String,
    },
    Tags {
        arn: String,
    },
    ListGroups {
        page: Page,
    },
    ListSchedules {
        page: Page,
        group: Option<String>,
        state: Option<model::State>,
    },
    History {
        limit: usize,
        before: Option<(i64, String)>,
    },
}

fn prepare(app: &App, access: &str, mut p: Parsed) -> ApiResult<Request> {
    let segments = p.segments.iter().map(String::as_str).collect::<Vec<_>>();
    let method = p.method.clone();
    let time = model::now();
    let write = |mutation, token| {
        Ok(Request::Write(Command::Manage {
            mutation,
            token,
            time,
            aws_lifecycle: true,
        }))
    };
    let query = |q| Ok(Request::Read(q));
    let config = &app.config;
    match (&method, segments.as_slice()) {
        (&Method::POST | &Method::PUT, ["schedules", name]) => {
            let name = name_checked(name)?;
            p.check(&[], None)?;
            let update = method == Method::PUT;
            let token = p.token(
                access,
                if update {
                    "UpdateSchedule"
                } else {
                    "CreateSchedule"
                },
            )?;
            let definition: Definition =
                serde_json::from_value(p.body).map_err(|e| Answer::invalid(e.to_string()))?;
            definition
                .validate(time)
                .map_err(|e| Answer::invalid(e.to_string()))?;
            config
                .authorize(access, &definition.target)
                .map_err(|e| Answer::error(403, "AccessDeniedException", e.to_string()))?;
            let arn = format!(
                "{}/{}/{}",
                config.schedule_arn_prefix(),
                definition.group_name,
                name
            );
            let anchor = definition.anchor(time);
            let schedule = Schedule {
                arn,
                name,
                definition,
                created: time,
                modified: time,
                revision: Uuid::new_v4(),
                anchor,
            };
            write(
                Mutation::PutSchedule {
                    schedule: Box::new(schedule),
                    update,
                },
                token,
            )
        }
        (&Method::GET, ["schedules", name]) => {
            p.check(&["groupName"], Some(&[]))?;
            query(Query::Schedule {
                group: name_checked(p.param("groupName")?.unwrap_or("default"))?,
                name: name_checked(name)?,
            })
        }
        (&Method::DELETE, ["schedules", name]) => {
            p.check(&["groupName", "clientToken"], Some(&[]))?;
            let name = name_checked(name)?;
            let group = name_checked(p.param("groupName")?.unwrap_or("default"))?;
            let token = p.token(access, "DeleteSchedule")?;
            write(Mutation::DeleteSchedule { group, name }, token)
        }
        (&Method::POST, ["schedule-groups", name]) => {
            let name = name_checked(name)?;
            p.check(&[], Some(&["ClientToken", "Tags"]))?;
            let token = p.token(access, "CreateScheduleGroup")?;
            let tags = read_tags(&p, false)?;
            write(
                Mutation::PutGroup {
                    arn: config.group_arn(&name),
                    name,
                    tags,
                },
                token,
            )
        }
        (&Method::GET, ["schedule-groups", name]) => {
            p.check(&[], Some(&[]))?;
            query(Query::Group {
                name: name_checked(name)?,
            })
        }
        (&Method::DELETE, ["schedule-groups", name]) => {
            let name = name_checked(name)?;
            p.check(&["clientToken"], Some(&[]))?;
            let token = p.token(access, "DeleteScheduleGroup")?;
            write(Mutation::DeleteGroup { name }, token)
        }
        (&Method::GET, ["schedule-groups"]) => {
            p.check(&["MaxResults", "NamePrefix", "NextToken"], Some(&[]))?;
            query(Query::ListGroups {
                page: Page::parse(&p, "groups", None, None)?,
            })
        }
        (&Method::GET, ["schedules"]) => {
            p.check(
                &[
                    "MaxResults",
                    "NamePrefix",
                    "NextToken",
                    "ScheduleGroup",
                    "State",
                ],
                Some(&[]),
            )?;
            let group = p.param("ScheduleGroup")?.map(name_checked).transpose()?;
            let raw_state = p.param("State")?;
            let state = raw_state
                .map(|value| {
                    serde_json::from_value::<model::State>(json!(value))
                        .map_err(|_| Answer::invalid("State must be ENABLED or DISABLED"))
                })
                .transpose()?;
            let page = Page::parse(&p, "schedules", group.as_deref(), raw_state)?;
            query(Query::ListSchedules { page, group, state })
        }
        (&Method::GET | &Method::POST | &Method::DELETE, ["tags", arn]) => {
            let prefix = format!("{}-group/", config.schedule_arn_prefix());
            let group = arn
                .strip_prefix(&prefix)
                .ok_or_else(|| Answer::invalid("Only local schedule group ARNs can be tagged"))?;
            name_checked(group)?;
            let arn = (*arn).to_owned();
            match method {
                Method::GET => {
                    p.check(&[], Some(&[]))?;
                    query(Query::Tags { arn })
                }
                Method::POST => {
                    p.check(&[], Some(&["Tags"]))?;
                    write(
                        Mutation::Tags {
                            arn,
                            put: read_tags(&p, true)?,
                            remove: Vec::new(),
                        },
                        None,
                    )
                }
                _ => {
                    p.check(&["TagKeys"], Some(&[]))?;
                    let keys = p.query.remove("TagKeys").unwrap_or_default();
                    if keys.len() > 200 || keys.iter().any(|key| !model::tag_key_valid(key)) {
                        return Err(Answer::invalid("Invalid TagKeys"));
                    }
                    write(
                        Mutation::Tags {
                            arn,
                            put: Vec::new(),
                            remove: keys,
                        },
                        None,
                    )
                }
            }
        }
        (&Method::GET, ["runs"]) => {
            p.check(&["limit", "cursor"], Some(&[]))?;
            let before = p
                .param("cursor")?
                .map(|raw| {
                    let (time, id) = raw
                        .split_once('/')
                        .ok_or_else(|| Answer::invalid("Invalid run cursor"))?;
                    Uuid::parse_str(id).map_err(|_| Answer::invalid("Invalid run cursor"))?;
                    Ok::<_, Answer>((
                        time.parse()
                            .map_err(|_| Answer::invalid("Invalid run cursor"))?,
                        id.to_owned(),
                    ))
                })
                .transpose()?;
            query(Query::History {
                limit: p.limit("limit", 100)?,
                before,
            })
        }
        _ => Err(Answer::missing()),
    }
}

fn name_checked(name: &str) -> ApiResult<String> {
    if model::valid_name(name) && !matches!(name, "." | "..") {
        Ok(name.into())
    } else {
        Err(Answer::invalid("Invalid resource name"))
    }
}

fn read_tags(parsed: &Parsed, required: bool) -> ApiResult<Vec<Tag>> {
    let tags = parsed.body_field::<Vec<Tag>>("Tags")?;
    if required && tags.is_none() {
        return Err(Answer::invalid("Tags is required"));
    }
    let tags = tags.unwrap_or_default();
    if model::tags_valid(&tags) {
        Ok(tags)
    } else {
        Err(Answer::invalid("Invalid tags"))
    }
}

struct Page {
    limit: usize,
    prefix: String,
    before: (String, String),
    fingerprint: String,
}

impl Page {
    fn parse(
        p: &Parsed,
        operation: &str,
        group: Option<&str>,
        state: Option<&str>,
    ) -> ApiResult<Self> {
        let prefix = p
            .param("NamePrefix")?
            .map(name_checked)
            .transpose()?
            .unwrap_or_default();
        let fingerprint = auth::digest(
            json!([operation, prefix, group, state])
                .to_string()
                .as_bytes(),
        );
        let mut before = (String::new(), String::new());
        if let Some(raw) = p.param("NextToken")? {
            let invalid = || Answer::invalid("Invalid NextToken");
            if raw.len() > 800 {
                return Err(invalid());
            }
            let bytes = hex::decode(raw).map_err(|_| invalid())?;
            let tuple: (String, String, String) =
                serde_json::from_slice(&bytes).map_err(|_| invalid())?;
            if tuple.0 != fingerprint {
                return Err(invalid());
            }
            before = (tuple.1, tuple.2);
        }
        Ok(Self {
            limit: p.limit("MaxResults", 100)?,
            prefix,
            before,
            fingerprint,
        })
    }

    fn finish(&self, key: &str, mut items: Vec<Value>) -> Answer {
        let mut body = json!({});
        let more = items.len() > self.limit;
        items.truncate(self.limit);
        if more {
            let last = items.last().unwrap();
            let token = json!([
                self.fingerprint,
                last["Name"],
                last["GroupName"].as_str().unwrap_or_default()
            ]);
            body["NextToken"] = json!(hex::encode(token.to_string()));
        }
        body[key] = json!(items);
        Answer::ok(body)
    }
}

fn read(conn: &Connection, query: Query) -> Result<Answer> {
    match query {
        Query::Schedule { group, name } => {
            if store::group_status(conn, &group)?.is_none() {
                return Ok(Answer::missing_group(&group));
            }
            let raw = conn
                .query_row(
                    "SELECT schedule FROM schedules WHERE group_name=?1 AND name=?2",
                    params![group, name],
                    |r| r.get::<_, String>(0),
                )
                .optional()?;
            Ok(match raw {
                Some(raw) => Answer::ok(store::schedule_response(
                    serde_json::from_str(&raw)?,
                    false,
                )?),
                None => Answer::missing_schedule(&name),
            })
        }
        Query::Group { name } => Ok(conn
            .query_row(
                "SELECT g.arn,g.created,d.requested FROM groups g LEFT JOIN deleting_groups d USING(name) WHERE g.name=?1",
                [&name],
                |r| {
                    Ok(Answer::ok(store::group_response(
                        &name,
                        &r.get::<_, String>(0)?,
                        r.get(1)?,
                        r.get(2)?,
                    )))
                },
            )
            .optional()?
            .unwrap_or_else(|| Answer::missing_group(&name))),
        Query::Tags { arn } => {
            let raw = conn
                .query_row("SELECT tags FROM groups WHERE arn=?1", [&arn], |r| {
                    r.get::<_, String>(0)
                })
                .optional()?;
            Ok(match raw {
                Some(tags) => Answer::ok(json!({"Tags":serde_json::from_str::<Value>(&tags)?})),
                None => Answer::missing_group(store::group_name(&arn)),
            })
        }
        Query::ListGroups { page } => {
            let mut stmt = conn.prepare("SELECT g.name,g.arn,g.created,d.requested FROM groups g LEFT JOIN deleting_groups d USING(name) WHERE g.name > ?1 AND substr(g.name,1,length(?2))=?2 ORDER BY g.name LIMIT ?3")?;
            let rows = stmt
                .query_map(params![page.before.0, page.prefix, page.limit + 1], |r| {
                    Ok(store::group_response(
                        &r.get::<_, String>(0)?,
                        &r.get::<_, String>(1)?,
                        r.get(2)?,
                        r.get(3)?,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(page.finish("ScheduleGroups", rows))
        }
        Query::ListSchedules { page, group, state } => {
            if let Some(group) = &group
                && store::group_status(conn, group)?.is_none()
            {
                return Ok(Answer::missing_group(group));
            }
            let label = state.map(|s| {
                if s == model::State::Enabled {
                    "ENABLED"
                } else {
                    "DISABLED"
                }
            });
            let mut stmt = conn.prepare("SELECT schedule FROM schedules
                WHERE (name,group_name) > (?1,?2) AND substr(name,1,length(?3))=?3 AND (?4 IS NULL OR group_name=?4)
                AND (?5 IS NULL OR json_extract(schedule,'$.definition.State')=?5)
                ORDER BY name,group_name LIMIT ?6")?;
            let mut rows = stmt.query(params![
                page.before.0,
                page.before.1,
                page.prefix,
                group,
                label,
                page.limit + 1
            ])?;
            let mut schedules = Vec::new();
            while let Some(row) = rows.next()? {
                let raw = row.get::<_, String>(0)?;
                schedules.push(store::schedule_response(serde_json::from_str(&raw)?, true)?);
            }
            Ok(page.finish("Schedules", schedules))
        }
        Query::History { limit, before } => Ok(Answer::ok(store::history(conn, limit, before)?)),
    }
}
