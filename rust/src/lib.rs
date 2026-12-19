//! PyO3 bindings for `dagster_docker_swarm._native`.

mod engine;
mod http;
mod image;

use std::collections::HashMap;

use pyo3::create_exception;
use pyo3::exceptions::PyException;
use pyo3::prelude::*;

use crate::engine::SwarmEngineClient;
use crate::http::HttpError;

create_exception!(_native, NativeDockerError, PyException);
create_exception!(_native, NativeNotFoundError, NativeDockerError);
create_exception!(_native, NativeApiError, NativeDockerError);

fn map_err(err: HttpError) -> PyErr {
    match err {
        HttpError::Status { status: 404, message } => NativeNotFoundError::new_err(message),
        HttpError::Status { status, message } => NativeApiError::new_err((status, message)),
        HttpError::Transport(msg) | HttpError::Protocol(msg) => NativeDockerError::new_err(msg),
    }
}

#[pyfunction]
fn validate_docker_image(image_ref: &str) -> bool {
    image::is_valid_docker_image(image_ref)
}

#[pyfunction]
fn encode_registry_auth(url: &str, username: &str, password: &str) -> String {
    SwarmEngineClient::encode_registry_auth(url, username, password)
}

#[pyclass(name = "NativeSwarmClient")]
struct PySwarmClient {
    inner: SwarmEngineClient,
}

#[pymethods]
impl PySwarmClient {
    #[new]
    #[pyo3(signature = (docker_host = "", timeout_secs = 60.0, max_pool_size = 32))]
    fn new(docker_host: &str, timeout_secs: f64, max_pool_size: usize) -> PyResult<Self> {
        let inner = SwarmEngineClient::new(docker_host, timeout_secs, max_pool_size).map_err(map_err)?;
        Ok(Self { inner })
    }

    fn close(&self, py: Python<'_>) {
        py.detach(|| self.inner.close());
    }

    #[pyo3(signature = (
        image,
        args,
        env,
        labels,
        name,
        mounts_json,
        networks_json,
        secrets_json,
        service_kwargs_json,
        registry_auth_b64 = None,
        endpoint_mode = None
    ))]
    #[allow(clippy::too_many_arguments)]
    fn create_service(
        &self,
        py: Python<'_>,
        image: String,
        args: Vec<String>,
        env: Vec<String>,
        labels: HashMap<String, String>,
        name: String,
        mounts_json: String,
        networks_json: String,
        secrets_json: String,
        service_kwargs_json: String,
        registry_auth_b64: Option<String>,
        endpoint_mode: Option<String>,
    ) -> PyResult<String> {
        py.detach(|| {
            self.inner
                .create_service(
                    &image,
                    &args,
                    &env,
                    &labels,
                    &name,
                    &mounts_json,
                    &networks_json,
                    &secrets_json,
                    &service_kwargs_json,
                    registry_auth_b64.as_deref(),
                    endpoint_mode.as_deref(),
                )
                .map_err(map_err)
        })
    }

    fn list_run_services(&self, py: Python<'_>) -> PyResult<Vec<(String, Option<String>, String)>> {
        py.detach(|| {
            let entries = self.inner.list_run_services().map_err(map_err)?;
            Ok(entries
                .into_iter()
                .map(|e| (e.service_id, e.run_id, e.created_at))
                .collect())
        })
    }

    #[pyo3(signature = (run_id, timeout_secs = None))]
    fn find_service_by_run_id(
        &self,
        py: Python<'_>,
        run_id: String,
        timeout_secs: Option<f64>,
    ) -> PyResult<Option<String>> {
        py.detach(|| self.inner.find_service_by_run_id(&run_id, timeout_secs).map_err(map_err))
    }

    #[pyo3(signature = (service_id, timeout_secs = None))]
    fn get_service_latest_task(
        &self,
        py: Python<'_>,
        service_id: String,
        timeout_secs: Option<f64>,
    ) -> PyResult<(bool, Option<String>, Option<String>)> {
        py.detach(|| {
            self.inner
                .get_service_latest_task(&service_id, timeout_secs)
                .map_err(map_err)
        })
    }

    fn list_tasks_latest_by_service(
        &self,
        py: Python<'_>,
        service_ids: Vec<String>,
    ) -> PyResult<HashMap<String, (String, Option<String>)>> {
        py.detach(|| {
            let map = self.inner.list_tasks_latest_by_service(&service_ids).map_err(map_err)?;
            Ok(map
                .into_iter()
                .map(|(k, v)| (k, (v.state, v.message)))
                .collect())
        })
    }

    #[allow(clippy::type_complexity)]
    fn snapshot_run_services(
        &self,
        py: Python<'_>,
    ) -> PyResult<(
        HashMap<String, (Option<String>, Option<String>, Option<String>)>,
        HashMap<String, String>,
    )> {
        py.detach(|| {
            let snap = self.inner.snapshot_run_services().map_err(map_err)?;
            Ok((snap.by_service_id, snap.by_run_id))
        })
    }

    #[pyo3(signature = (names = None))]
    fn list_secrets_map(
        &self,
        py: Python<'_>,
        names: Option<Vec<String>>,
    ) -> PyResult<HashMap<String, String>> {
        py.detach(|| {
            self.inner
                .list_secrets_map(names.as_deref())
                .map_err(map_err)
        })
    }

    fn remove_service(&self, py: Python<'_>, service_id: String) -> PyResult<bool> {
        py.detach(|| self.inner.remove_service(&service_id).map_err(map_err))
    }

    #[pyo3(signature = (service_ids, max_concurrency = 8))]
    fn remove_services_batch(
        &self,
        py: Python<'_>,
        service_ids: Vec<String>,
        max_concurrency: usize,
    ) -> Vec<(String, String, Option<String>)> {
        py.detach(|| {
            self.inner
                .remove_services_batch(&service_ids, max_concurrency)
                .into_iter()
                .map(|(sid, st, err)| (sid, st.to_string(), err))
                .collect()
        })
    }

    #[pyo3(signature = (service_id, tail = 50, timeout_secs = None))]
    fn get_service_logs(
        &self,
        py: Python<'_>,
        service_id: String,
        tail: usize,
        timeout_secs: Option<f64>,
    ) -> PyResult<String> {
        py.detach(|| {
            self.inner
                .get_service_logs(&service_id, tail, timeout_secs)
                .map_err(map_err)
        })
    }
}

#[pymodule]
fn _native(py: Python<'_>, m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("NativeDockerError", py.get_type::<NativeDockerError>())?;
    m.add("NativeNotFoundError", py.get_type::<NativeNotFoundError>())?;
    m.add("NativeApiError", py.get_type::<NativeApiError>())?;
    m.add_function(wrap_pyfunction!(validate_docker_image, m)?)?;
    m.add_function(wrap_pyfunction!(encode_registry_auth, m)?)?;
    m.add_class::<PySwarmClient>()?;
    Ok(())
}
