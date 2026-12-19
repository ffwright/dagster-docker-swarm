//! Native Docker Swarm Engine API operations (v1.41+).
//!
//! Uses minimal Serde projection structs so deserializing 100+ Swarm services
//! and 200+ tasks skips 95% of irrelevant JSON fields and never touches the
//! Python GIL.

use std::cmp::Ordering;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use base64::engine::general_purpose::STANDARD as BASE64_STD;
use base64::Engine as _;
use serde::Deserialize;
use serde_json::{json, Map, Value};

use crate::http::{percent_encode, Endpoint, HttpError, HttpPool, HttpResponse};

const API_PREFIX: &str = "/v1.41";
const TASK_BATCH_CHUNK_SIZE: usize = 200;

#[derive(Deserialize)]
struct DockerErrorBody {
    message: Option<String>,
}

fn check_status(resp: HttpResponse) -> Result<Vec<u8>, HttpError> {
    if (200..300).contains(&resp.status) {
        return Ok(resp.body);
    }
    let message = serde_json::from_slice::<DockerErrorBody>(&resp.body)
        .ok()
        .and_then(|e| e.message)
        .unwrap_or_else(|| String::from_utf8_lossy(&resp.body).trim().to_string());
    Err(HttpError::Status {
        status: resp.status,
        message,
    })
}

/// Compare two RFC3339 timestamps accurately even when Go trims trailing
/// fractional zeros (e.g. `2026-01-01T00:00:01.2Z` > `2026-01-01T00:00:01.123Z`).
pub fn cmp_rfc3339(a: &str, b: &str) -> Ordering {
    match (parse_rfc3339_key(a), parse_rfc3339_key(b)) {
        (Some(ka), Some(kb)) => ka.cmp(&kb),
        _ => a.cmp(b),
    }
}

/// Normalize UTC RFC3339 (`YYYY-MM-DDTHH:MM:SS[.frac]Z`) into `(seconds_prefix, nanos)`
/// with zero heap allocation. Falls back to `None` for non-UTC offsets.
fn parse_rfc3339_key(s: &str) -> Option<(&str, u32)> {
    let trimmed = s.strip_suffix('Z').or_else(|| s.strip_suffix('z'))?;
    if trimmed.len() < 19 {
        return None;
    }
    let (sec, frac_part) = match trimmed.find('.') {
        Some(dot) => (&trimmed[..dot], &trimmed[dot + 1..]),
        None => (trimmed, ""),
    };
    if sec.len() != 19 {
        return None;
    }
    let mut nanos: u32 = 0;
    let mut weight: u32 = 100_000_000;
    for &b in frac_part.as_bytes() {
        if !b.is_ascii_digit() {
            return None;
        }
        if weight > 0 {
            nanos += ((b - b'0') as u32) * weight;
            weight /= 10;
        }
    }
    Some((sec, nanos))
}

// ---------------------------------------------------------------------------
// Minimal Serde projections (skip unused fields without allocating)
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
struct CreateServiceResp {
    #[serde(rename = "ID")]
    id: String,
}

#[derive(Deserialize)]
struct ServiceSpecProj {
    #[serde(rename = "Labels")]
    labels: Option<HashMap<String, String>>,
}

#[derive(Deserialize)]
struct ServiceProj {
    #[serde(rename = "ID")]
    id: String,
    #[serde(rename = "CreatedAt", default)]
    created_at: String,
    #[serde(rename = "Spec")]
    spec: Option<ServiceSpecProj>,
}

#[derive(Deserialize)]
struct TaskStatusProj {
    #[serde(rename = "State", default)]
    state: String,
    #[serde(rename = "Message")]
    message: Option<String>,
}

#[derive(Deserialize)]
struct TaskProj {
    #[serde(rename = "ServiceID", default)]
    service_id: String,
    #[serde(rename = "UpdatedAt", default)]
    updated_at: String,
    #[serde(rename = "Status")]
    status: Option<TaskStatusProj>,
}

#[derive(Deserialize)]
struct SecretSpecProj {
    #[serde(rename = "Name", default)]
    name: String,
}

#[derive(Deserialize)]
struct SecretProj {
    #[serde(rename = "ID")]
    id: String,
    #[serde(rename = "Spec")]
    spec: Option<SecretSpecProj>,
}

pub struct TaskSummary {
    pub state: String,
    pub message: Option<String>,
    pub updated_at: String,
}

pub struct ServiceEntry {
    pub service_id: String,
    pub run_id: Option<String>,
    pub created_at: String,
}

pub struct SnapshotResult {
    /// service_id -> (state_opt, message_opt, run_id_opt)
    pub by_service_id: HashMap<String, (Option<String>, Option<String>, Option<String>)>,
    /// run_id -> newest service_id
    pub by_run_id: HashMap<String, String>,
}

pub struct SwarmEngineClient {
    pool: Arc<HttpPool>,
}

impl SwarmEngineClient {
    pub fn new(docker_host: &str, timeout_secs: f64, max_pool_size: usize) -> Result<Self, HttpError> {
        let endpoint = Endpoint::parse(docker_host)?;
        let timeout = Duration::from_secs_f64(timeout_secs.max(1.0));
        Ok(Self {
            pool: Arc::new(HttpPool::new(endpoint, timeout, max_pool_size)),
        })
    }

    pub fn close(&self) {
        self.pool.close_all();
    }

    /// Encode Docker `X-Registry-Auth` base64 JSON header.
    pub fn encode_registry_auth(url: &str, username: &str, password: &str) -> String {
        let payload = json!({
            "username": username,
            "password": password,
            "serveraddress": url,
        });
        BASE64_STD.encode(payload.to_string().as_bytes())
    }

    /// POST /v1.41/services/create — returns only the service ID (no follow-up GET).
    ///
    /// Matches docker-py 7.x's exact Engine API payload shape, including placing
    /// `Networks` under `TaskTemplate.Networks`.
    #[allow(clippy::too_many_arguments)]
    pub fn create_service(
        &self,
        image: &str,
        args: &[String],
        env: &[String],
        labels: &HashMap<String, String>,
        name: &str,
        mounts_json: &str,
        networks_json: &str,
        secrets_json: &str,
        service_kwargs_json: &str,
        registry_auth_b64: Option<&str>,
        endpoint_mode: Option<&str>,
    ) -> Result<String, HttpError> {
        let mounts: Value = serde_json::from_str(mounts_json)
            .map_err(|e| HttpError::Protocol(format!("Invalid mounts JSON: {e}")))?;
        let networks_val: Value = serde_json::from_str(networks_json)
            .map_err(|e| HttpError::Protocol(format!("Invalid networks JSON: {e}")))?;
        let secrets: Value = serde_json::from_str(secrets_json)
            .map_err(|e| HttpError::Protocol(format!("Invalid secrets JSON: {e}")))?;
        let mut extra: Map<String, Value> = serde_json::from_str(service_kwargs_json)
            .map_err(|e| HttpError::Protocol(format!("Invalid service_kwargs JSON: {e}")))?;

        let mut container_spec = Map::new();
        container_spec.insert("Image".to_string(), Value::String(image.to_string()));
        container_spec.insert("Args".to_string(), json!(args));
        if !env.is_empty() {
            container_spec.insert("Env".to_string(), json!(env));
        }
        if let Value::Array(ref arr) = mounts {
            if !arr.is_empty() {
                container_spec.insert("Mounts".to_string(), mounts);
            }
        }
        if let Value::Array(ref arr) = secrets {
            if !arr.is_empty() {
                container_spec.insert("Secrets".to_string(), secrets);
            }
        }

        // Map docker-py container_spec kwargs into Docker Engine ContainerSpec JSON
        let container_map = [
            ("hostname", "Hostname"),
            ("workdir", "Dir"),
            ("user", "User"),
            ("groups", "Groups"),
            ("stop_signal", "StopSignal"),
            ("stop_grace_period", "StopGracePeriod"),
            ("container_labels", "Labels"),
            ("configs", "Configs"),
            ("dns_config", "DNSConfig"),
            ("privileges", "Privileges"),
            ("healthcheck", "Healthcheck"),
            ("tty", "TTY"),
            ("open_stdin", "OpenStdin"),
            ("read_only", "ReadOnly"),
            ("isolation", "Isolation"),
            ("init", "Init"),
            ("cap_add", "CapabilityAdd"),
            ("cap_drop", "CapabilityDrop"),
            ("sysctls", "Sysctls"),
            ("command", "Command"),
        ];
        for (py_key, api_key) in container_map {
            if let Some(val) = extra.remove(py_key) {
                if !val.is_null() {
                    container_spec.insert(api_key.to_string(), val);
                }
            }
        }
        if let Some(hosts) = extra.remove("hosts") {
            match hosts {
                Value::Object(map) => {
                    let formatted: Vec<Value> = map
                        .into_iter()
                        .map(|(h, ip)| {
                            let ip_str = ip.as_str().unwrap_or("");
                            Value::String(format!("{ip_str} {h}"))
                        })
                        .collect();
                    container_spec.insert("Hosts".to_string(), Value::Array(formatted));
                }
                Value::Array(arr) => {
                    container_spec.insert("Hosts".to_string(), Value::Array(arr));
                }
                _ => {}
            }
        }

        let mut task_template = Map::new();
        task_template.insert("ContainerSpec".to_string(), Value::Object(container_spec));
        task_template.insert("RestartPolicy".to_string(), json!({"Condition": "none"}));

        // Place Networks under TaskTemplate.Networks to match docker-py 7.x and
        // non-deprecated Engine API v1.41+ service specs.
        if let Value::Array(net_arr) = networks_val {
            if !net_arr.is_empty() {
                let converted: Vec<Value> = net_arr
                    .into_iter()
                    .map(|item| match item {
                        Value::String(s) => json!({"Target": s}),
                        Value::Object(obj) => Value::Object(obj),
                        other => json!({"Target": other}),
                    })
                    .collect();
                task_template.insert("Networks".to_string(), Value::Array(converted));
            }
        }

        if let Some(resources) = extra.remove("resources") {
            if !resources.is_null() {
                task_template.insert("Resources".to_string(), resources);
            }
        }

        // Placement
        let mut placement = Map::new();
        if let Some(v) = extra.remove("constraints") {
            if !v.is_null() {
                placement.insert("Constraints".to_string(), v);
            }
        }
        if let Some(v) = extra.remove("preferences") {
            if !v.is_null() {
                placement.insert("Preferences".to_string(), v);
            }
        }
        if let Some(v) = extra.remove("maxreplicas") {
            if !v.is_null() {
                placement.insert("MaxReplicas".to_string(), v);
            }
        }
        if let Some(v) = extra.remove("platforms") {
            if let Value::Array(arr) = v {
                let plats: Vec<Value> = arr
                    .into_iter()
                    .filter_map(|item| match item {
                        Value::Array(pair) if pair.len() == 2 => Some(json!({
                            "Architecture": pair[0],
                            "OS": pair[1],
                        })),
                        Value::Object(obj) => Some(Value::Object(obj)),
                        _ => None,
                    })
                    .collect();
                if !plats.is_empty() {
                    placement.insert("Platforms".to_string(), Value::Array(plats));
                }
            }
        }
        if !placement.is_empty() {
            task_template.insert("Placement".to_string(), Value::Object(placement));
        }

        // LogDriver — reject log_driver_options without log_driver (matching docker-py)
        if let Some(driver) = extra.remove("log_driver") {
            let opts = extra
                .remove("log_driver_options")
                .unwrap_or_else(|| Value::Object(Map::new()));
            task_template.insert(
                "LogDriver".to_string(),
                json!({"Name": driver, "Options": opts}),
            );
        } else if extra.contains_key("log_driver_options") {
            return Err(HttpError::Protocol(
                "service_kwargs.log_driver_options requires service_kwargs.log_driver".to_string(),
            ));
        }

        // Top-level ServiceSpec
        let mut payload = Map::new();
        payload.insert("Name".to_string(), Value::String(name.to_string()));
        payload.insert("Labels".to_string(), json!(labels));
        payload.insert("TaskTemplate".to_string(), Value::Object(task_template));
        payload.insert("Mode".to_string(), json!({"Replicated": {"Replicas": 1}}));

        if let Some(v) = extra.remove("update_config") {
            if !v.is_null() {
                payload.insert("UpdateConfig".to_string(), v);
            }
        }
        if let Some(v) = extra.remove("rollback_config") {
            if !v.is_null() {
                payload.insert("RollbackConfig".to_string(), v);
            }
        }
        if let Some(v) = extra.remove("endpoint_spec") {
            if !v.is_null() {
                payload.insert("EndpointSpec".to_string(), v);
            }
        } else if let Some(mode) = endpoint_mode {
            payload.insert("EndpointSpec".to_string(), json!({"Mode": mode}));
        }

        let body_bytes = serde_json::to_vec(&payload)
            .map_err(|e| HttpError::Protocol(format!("JSON encode failed: {e}")))?;

        let mut headers = Vec::with_capacity(1);
        if let Some(auth) = registry_auth_b64 {
            headers.push(("X-Registry-Auth", auth));
        }

        let resp = self.pool.request(
            "POST",
            &format!("{API_PREFIX}/services/create"),
            &headers,
            Some(&body_bytes),
        )?;
        let ok_body = check_status(resp)?;
        let parsed: CreateServiceResp = serde_json::from_slice(&ok_body)
            .map_err(|e| HttpError::Protocol(format!("Parse create_service response failed: {e}")))?;
        Ok(parsed.id)
    }

    /// List all services carrying the `dagster/run_id` label.
    pub fn list_run_services(&self) -> Result<Vec<ServiceEntry>, HttpError> {
        let filter_json = r#"{"label":["dagster/run_id"]}"#;
        let path = format!(
            "{API_PREFIX}/services?filters={}",
            percent_encode(filter_json)
        );
        let resp = self.pool.request("GET", &path, &[], None)?;
        let body = check_status(resp)?;
        let svcs: Vec<ServiceProj> = serde_json::from_slice(&body)
            .map_err(|e| HttpError::Protocol(format!("Parse services list failed: {e}")))?;
        Ok(svcs
            .into_iter()
            .map(|s| {
                let run_id = s
                    .spec
                    .and_then(|sp| sp.labels)
                    .and_then(|mut l| l.remove("dagster/run_id"));
                ServiceEntry {
                    service_id: s.id,
                    run_id,
                    created_at: s.created_at,
                }
            })
            .collect())
    }

    /// Find newest service labelled `dagster/run_id=<run_id>`.
    pub fn find_service_by_run_id(&self, run_id: &str) -> Result<Option<String>, HttpError> {
        let filter_json = json!({"label": [format!("dagster/run_id={run_id}")]}).to_string();
        let path = format!(
            "{API_PREFIX}/services?filters={}",
            percent_encode(&filter_json)
        );
        let resp = self.pool.request("GET", &path, &[], None)?;
        let body = check_status(resp)?;
        let svcs: Vec<ServiceProj> = serde_json::from_slice(&body)
            .map_err(|e| HttpError::Protocol(format!("Parse services list failed: {e}")))?;
        Ok(svcs
            .into_iter()
            .max_by(|a, b| cmp_rfc3339(&a.created_at, &b.created_at))
            .map(|s| s.id))
    }

    /// Check a single service's latest task in 1 HTTP call.
    ///
    /// Docker Engine resolves `filters={"service":[id]}` via `getService` and returns
    /// HTTP 404 when the service does not exist — treat that 404 directly as
    /// `(false, None, None)` so callers run the label fallback and report `NOT_FOUND`.
    pub fn get_service_latest_task(
        &self,
        service_id: &str,
        timeout_secs: Option<f64>,
    ) -> Result<(bool, Option<String>, Option<String>), HttpError> {
        let filter_json = json!({"service": [service_id]}).to_string();
        let path = format!("{API_PREFIX}/tasks?filters={}", percent_encode(&filter_json));
        let resp = match timeout_secs {
            Some(t) => self.pool.request_with_timeout(
                "GET",
                &path,
                &[],
                None,
                Duration::from_secs_f64(t.max(0.5)),
            )?,
            None => self.pool.request("GET", &path, &[], None)?,
        };
        if resp.status == 404 {
            return Ok((false, None, None));
        }
        let body = check_status(resp)?;
        let tasks: Vec<TaskProj> = serde_json::from_slice(&body)
            .map_err(|e| HttpError::Protocol(format!("Parse tasks failed: {e}")))?;

        if let Some(latest) = tasks
            .into_iter()
            .max_by(|a, b| cmp_rfc3339(&a.updated_at, &b.updated_at))
        {
            let (state, msg) = match latest.status {
                Some(st) => (Some(st.state), st.message),
                None => (None, None),
            };
            return Ok((true, state, msg));
        }

        // Empty task list: verify whether the service exists at all.
        let svc_path = format!("{API_PREFIX}/services/{}", percent_encode(service_id));
        let svc_resp = match timeout_secs {
            Some(t) => self.pool.request_with_timeout(
                "GET",
                &svc_path,
                &[],
                None,
                Duration::from_secs_f64(t.max(0.5)),
            )?,
            None => self.pool.request("GET", &svc_path, &[], None)?,
        };
        if svc_resp.status == 404 {
            return Ok((false, None, None));
        }
        check_status(svc_resp)?;
        Ok((true, None, None))
    }

    fn merge_tasks_into(latest_map: &mut HashMap<String, TaskSummary>, tasks: Vec<TaskProj>) {
        for t in tasks {
            let Some(st) = t.status else { continue };
            let replace = match latest_map.get(&t.service_id) {
                None => true,
                Some(existing) => cmp_rfc3339(&t.updated_at, &existing.updated_at) == Ordering::Greater,
            };
            if replace {
                latest_map.insert(
                    t.service_id,
                    TaskSummary {
                        state: st.state,
                        message: st.message,
                        updated_at: t.updated_at,
                    },
                );
            }
        }
    }

    /// Batch fetch latest task per service_id in minimal HTTP calls (1 call per 200 services).
    ///
    /// If Docker returns 404 for a batch chunk (because one service in the chunk was
    /// removed concurrently by cleanup or termination), transparently falls back to
    /// per-service queries for that chunk, skipping individual 404s cleanly.
    pub fn list_tasks_latest_by_service(
        &self,
        service_ids: &[String],
    ) -> Result<HashMap<String, TaskSummary>, HttpError> {
        let mut latest_map: HashMap<String, TaskSummary> = HashMap::with_capacity(service_ids.len());
        if service_ids.is_empty() {
            return Ok(latest_map);
        }

        for chunk in service_ids.chunks(TASK_BATCH_CHUNK_SIZE) {
            let filter_json = json!({"service": chunk}).to_string();
            let path = format!("{API_PREFIX}/tasks?filters={}", percent_encode(&filter_json));
            let resp = self.pool.request("GET", &path, &[], None)?;
            if resp.status == 404 {
                // One or more services in this chunk vanished between list and tasks;
                // query remaining IDs individually and ignore individual 404s.
                for sid in chunk {
                    let one_filter = json!({"service": [sid]}).to_string();
                    let one_path = format!("{API_PREFIX}/tasks?filters={}", percent_encode(&one_filter));
                    let one_resp = self.pool.request("GET", &one_path, &[], None)?;
                    if one_resp.status == 404 {
                        continue;
                    }
                    let one_body = check_status(one_resp)?;
                    let tasks: Vec<TaskProj> = serde_json::from_slice(&one_body)
                        .map_err(|e| HttpError::Protocol(format!("Parse tasks failed: {e}")))?;
                    Self::merge_tasks_into(&mut latest_map, tasks);
                }
                continue;
            }
            let body = check_status(resp)?;
            let tasks: Vec<TaskProj> = serde_json::from_slice(&body)
                .map_err(|e| HttpError::Protocol(format!("Parse tasks failed: {e}")))?;
            Self::merge_tasks_into(&mut latest_map, tasks);
        }
        Ok(latest_map)
    }

    /// Fetch a complete monitoring snapshot of all `dagster/run_id` services + their latest tasks
    /// in just 2 HTTP calls total (1 GET /services + 1 batch GET /tasks).
    pub fn snapshot_run_services(&self) -> Result<SnapshotResult, HttpError> {
        let services = self.list_run_services()?;
        if services.is_empty() {
            return Ok(SnapshotResult {
                by_service_id: HashMap::new(),
                by_run_id: HashMap::new(),
            });
        }

        let service_ids: Vec<String> = services.iter().map(|s| s.service_id.clone()).collect();
        let tasks = self.list_tasks_latest_by_service(&service_ids)?;

        let mut by_service_id = HashMap::with_capacity(services.len());
        let mut newest_by_run: HashMap<String, (String, String)> = HashMap::with_capacity(services.len());

        for svc in services {
            let (state, msg) = match tasks.get(&svc.service_id) {
                Some(ts) => (Some(ts.state.clone()), ts.message.clone()),
                None => (None, None),
            };
            if let Some(ref rid) = svc.run_id {
                if !rid.is_empty() {
                    let replace = match newest_by_run.get(rid) {
                        None => true,
                        Some((existing_created, _)) => {
                            cmp_rfc3339(&svc.created_at, existing_created) == Ordering::Greater
                        }
                    };
                    if replace {
                        newest_by_run.insert(rid.clone(), (svc.created_at, svc.service_id.clone()));
                    }
                }
            }
            by_service_id.insert(svc.service_id, (state, msg, svc.run_id));
        }

        let by_run_id = newest_by_run
            .into_iter()
            .map(|(rid, (_, sid))| (rid, sid))
            .collect();

        Ok(SnapshotResult {
            by_service_id,
            by_run_id,
        })
    }

    /// List Swarm secrets in a single GET /secrets call -> {name: id}.
    pub fn list_secrets_map(&self, names: Option<&[String]>) -> Result<HashMap<String, String>, HttpError> {
        let path = match names {
            Some(ns) if !ns.is_empty() => {
                let filter_json = json!({"name": ns}).to_string();
                format!("{API_PREFIX}/secrets?filters={}", percent_encode(&filter_json))
            }
            _ => format!("{API_PREFIX}/secrets"),
        };
        let resp = self.pool.request("GET", &path, &[], None)?;
        let body = check_status(resp)?;
        let secrets: Vec<SecretProj> = serde_json::from_slice(&body)
            .map_err(|e| HttpError::Protocol(format!("Parse secrets list failed: {e}")))?;
        let mut map = HashMap::with_capacity(secrets.len());
        for s in secrets {
            if let Some(sp) = s.spec {
                if !sp.name.is_empty() {
                    map.insert(sp.name, s.id);
                }
            }
        }
        Ok(map)
    }

    /// DELETE /v1.41/services/{id}. Returns Ok(true) if deleted, Ok(false) if 404.
    pub fn remove_service(&self, service_id: &str) -> Result<bool, HttpError> {
        let path = format!("{API_PREFIX}/services/{}", percent_encode(service_id));
        let resp = self.pool.request("DELETE", &path, &[], None)?;
        if resp.status == 404 {
            return Ok(false);
        }
        check_status(resp)?;
        Ok(true)
    }

    /// Remove multiple Swarm services in parallel using OS threads over the keep-alive pool.
    /// Returns `(service_id, status_str, error_msg_opt)` for every input ID.
    pub fn remove_services_batch(
        &self,
        service_ids: &[String],
        max_concurrency: usize,
    ) -> Vec<(String, &'static str, Option<String>)> {
        if service_ids.is_empty() {
            return Vec::new();
        }
        let workers = max_concurrency.clamp(1, 32).min(service_ids.len());
        if workers == 1 {
            return service_ids
                .iter()
                .map(|sid| match self.remove_service(sid) {
                    Ok(true) => (sid.clone(), "removed", None),
                    Ok(false) => (sid.clone(), "not_found", None),
                    Err(e) => (sid.clone(), "error", Some(e.to_string())),
                })
                .collect();
        }

        let next_idx = std::sync::atomic::AtomicUsize::new(0);
        let results: std::sync::Mutex<Vec<(usize, String, &'static str, Option<String>)>> =
            std::sync::Mutex::new(Vec::with_capacity(service_ids.len()));

        std::thread::scope(|s| {
            for _ in 0..workers {
                let next_idx = &next_idx;
                let results = &results;
                s.spawn(move || loop {
                    let i = next_idx.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    if i >= service_ids.len() {
                        break;
                    }
                    let sid = &service_ids[i];
                    let outcome = match self.remove_service(sid) {
                        Ok(true) => ("removed", None),
                        Ok(false) => ("not_found", None),
                        Err(e) => ("error", Some(e.to_string())),
                    };
                    results
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .push((i, sid.clone(), outcome.0, outcome.1));
                });
            }
        });

        let mut out = results.into_inner().unwrap_or_else(|e| e.into_inner());
        out.sort_unstable_by_key(|(i, _, _, _)| *i);
        out.into_iter().map(|(_, sid, st, err)| (sid, st, err)).collect()
    }

    /// GET /v1.41/services/{id}/logs?stdout=1&stderr=1&tail={tail}
    /// Demultiplexes Docker's 8-byte stdout/stderr stream framing into clean UTF-8 text.
    pub fn get_service_logs(
        &self,
        service_id: &str,
        tail: usize,
        timeout_secs: Option<f64>,
    ) -> Result<String, HttpError> {
        let path = format!(
            "{API_PREFIX}/services/{}/logs?stdout=1&stderr=1&tail={}",
            percent_encode(service_id),
            tail
        );
        let resp = match timeout_secs {
            Some(t) => self.pool.request_with_timeout(
                "GET",
                &path,
                &[],
                None,
                Duration::from_secs_f64(t.max(0.5)),
            )?,
            None => self.pool.request("GET", &path, &[], None)?,
        };
        let body = check_status(resp)?;
        Ok(demux_docker_logs(&body))
    }
}

/// Strip Docker's 8-byte multiplexed stream headers (`[stream_type, 0, 0, 0, size_be32]`)
/// if present, otherwise return lossy UTF-8.
pub fn demux_docker_logs(raw: &[u8]) -> String {
    if raw.len() < 8 {
        return String::from_utf8_lossy(raw).into_owned();
    }
    let mut pos = 0;
    let mut out = Vec::with_capacity(raw.len());
    let mut valid_frames = 0usize;
    while pos + 8 <= raw.len() {
        let stream_type = raw[pos];
        if (stream_type <= 2) && raw[pos + 1] == 0 && raw[pos + 2] == 0 && raw[pos + 3] == 0 {
            let len = u32::from_be_bytes([raw[pos + 4], raw[pos + 5], raw[pos + 6], raw[pos + 7]]) as usize;
            pos += 8;
            let end = (pos + len).min(raw.len());
            out.extend_from_slice(&raw[pos..end]);
            pos = end;
            valid_frames += 1;
        } else {
            break;
        }
    }
    if valid_frames > 0 && pos == raw.len() {
        String::from_utf8_lossy(&out).into_owned()
    } else {
        String::from_utf8_lossy(raw).into_owned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rfc3339_compares_fractional_seconds_numerically() {
        // Go trims trailing zeros: .2Z is 200ms > .123Z (123ms), even though ".2Z" > ".123Z"
        // and .9Z (900ms) > .123456Z, while .1Z (100ms) < .12Z (120ms).
        assert_eq!(
            cmp_rfc3339("2026-01-01T00:00:01.2Z", "2026-01-01T00:00:01.123Z"),
            Ordering::Greater
        );
        assert_eq!(
            cmp_rfc3339("2026-01-01T00:00:01.1Z", "2026-01-01T00:00:01.12Z"),
            Ordering::Less
        );
        assert_eq!(
            cmp_rfc3339("2026-01-01T00:00:01Z", "2026-01-01T00:00:01.000001Z"),
            Ordering::Less
        );
        assert_eq!(
            cmp_rfc3339("2026-01-01T00:00:01.100Z", "2026-01-01T00:00:01.1Z"),
            Ordering::Equal
        );
    }
}
