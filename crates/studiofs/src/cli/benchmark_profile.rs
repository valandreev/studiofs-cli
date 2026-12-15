use crate::cli::benchmark_profile_common::collect_write_path_artifacts;
use crate::cli::benchmark_profile_types::{
    BenchmarkProfileMode, BenchmarkProfileResult, ProfileArtifactKind, ProfileArtifactReport,
    ProfileEndpointReport,
};
use anyhow::{Context, Result, anyhow};
use flate2::{Compression, write::GzEncoder};
use jiff::Timestamp;
use prost::Message as _;
use pyroscope::backend::pprof::PprofConfig;
use pyroscope::backend::{BackendConfig, BackendReady, ReportBatch, ReportData, pprof_backend};
use pyroscope::encode::r#gen::push::{PushRequest, RawProfileSeries, RawSample};

use pyroscope::encode::r#gen::types::LabelPair;
use pyroscope::encode::pprof;
use reqwest::Url;
use std::convert::TryFrom;
use std::env;
use std::fs;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::time::Duration;

const DEFAULT_APP_NAME: &str = "studiofs.benchmark";
const DEFAULT_SAMPLE_RATE: u32 = 100;

pub struct BenchmarkProfileSession {
    run_id: String,
    benchmark_mode: String,
    started_at: Timestamp,
    sample_rate: u32,
    cpu_backend: Option<pyroscope::backend::BackendImpl<BackendReady>>,
    memory_backend: Option<pyroscope::backend::BackendImpl<BackendReady>>,
    endpoint: Option<ProfileEndpoint>,
    write_path_observability_path: Option<PathBuf>,
    app_name: String,
    warnings: Vec<String>,
}

#[derive(Clone)]
struct ProfileEndpoint {
    url: String,
    username: Option<String>,
    password: Option<String>,
    tenant_id: Option<String>,
}

impl BenchmarkProfileSession {
    pub fn start(
        mode: Option<BenchmarkProfileMode>,
        run_id: &str,
        benchmark_mode: &str,
        write_path_observability_path: Option<PathBuf>,
    ) -> Result<Option<Self>> {
        if mode.is_none() {
            return Ok(None);
        }

        let sample_rate = read_sample_rate();
        let app_name = read_app_name(benchmark_mode);
        let endpoint = read_endpoint();
        let started_at = Timestamp::now();
        let mut warnings = Vec::new();

        let cpu_config = PprofConfig { sample_rate };
        let cpu_backend = match pprof_backend(cpu_config, BackendConfig::default()).initialize() {
            Ok(backend) => Some(backend),
            Err(err) => {
                warnings.push(format!("CPU profile unavailable: {err}"));
                None
            }
        };

        let memory_backend = match pyroscope::backend::jemalloc_backend().initialize() {
            Ok(backend) => Some(backend),
            Err(err) => {
                warnings.push(format!("Memory profile unavailable: {err}"));
                None
            }
        };

        Ok(Some(Self {
            run_id: run_id.to_string(),
            benchmark_mode: benchmark_mode.to_string(),
            started_at,
            sample_rate,
            cpu_backend,
            memory_backend,
            endpoint,
            write_path_observability_path,
            app_name,
            warnings,
        }))
    }

    pub fn finish(mut self, output_dir: &Path) -> Result<BenchmarkProfileResult> {
        let mut artifacts = Vec::new();
        let finished_at = Timestamp::now();

        artifacts.extend(collect_write_path_artifacts(
            output_dir,
            &self.run_id,
            &self.benchmark_mode,
            self.write_path_observability_path.as_deref(),
            &mut self.warnings,
        )?);

        if let Some(mut backend) = self.cpu_backend.take() {
            match backend.report() {
                Ok(batch) => {
                    match render_cpu_pprof(&batch, self.sample_rate, self.started_at, finished_at) {
                        Ok(bytes) => {
                            let artifact = write_artifact(
                                output_dir,
                                &self.run_id,
                                &self.benchmark_mode,
                                "cpu",
                                "pprof.gz",
                                &bytes,
                            )?;
                            let sent = match self.endpoint.as_ref() {
                                Some(endpoint) => match send_profile(
                                    endpoint,
                                    &self.app_name,
                                    &self.run_id,
                                    &self.benchmark_mode,
                                    batch.profile_type.as_str(),
                                    bytes.as_slice(),
                                ) {
                                    Ok(()) => true,
                                    Err(err) => {
                                        self.warnings
                                            .push(format!("CPU profile upload failed: {err}"));
                                        false
                                    }
                                },
                                None => false,
                            };
                            artifacts.push(ProfileArtifactReport {
                                kind: ProfileArtifactKind::Cpu,
                                path: artifact.display().to_string(),
                                bytes: u64::try_from(bytes.len())
                                    .context("CPU profile artifact is too large")?,
                                sent_to_endpoint: sent,
                            });
                        }
                        Err(err) => {
                            self.warnings
                                .push(format!("CPU profile export failed: {err}"));
                        }
                    }
                }
                Err(err) => {
                    self.warnings
                        .push(format!("CPU profile collection failed: {err}"));
                }
            }
        }

        if let Some(mut backend) = self.memory_backend.take() {
            match backend.report() {
                Ok(batch) => {
                    let bytes = render_memory_pprof(&batch)?;
                    let artifact = write_artifact(
                        output_dir,
                        &self.run_id,
                        &self.benchmark_mode,
                        "memory",
                        "pprof.gz",
                        &bytes,
                    )?;
                    let sent = match self.endpoint.as_ref() {
                        Some(endpoint) => match send_profile(
                            endpoint,
                            &self.app_name,
                            &self.run_id,
                            &self.benchmark_mode,
                            batch.profile_type.as_str(),
                            bytes.as_slice(),
                        ) {
                            Ok(()) => true,
                            Err(err) => {
                                self.warnings
                                    .push(format!("Memory profile upload failed: {err}"));
                                false
                            }
                        },
                        None => false,
                    };
                    artifacts.push(ProfileArtifactReport {
                        kind: ProfileArtifactKind::Memory,
                        path: artifact.display().to_string(),
                        bytes: u64::try_from(bytes.len())
                            .context("memory profile artifact is too large")?,
                        sent_to_endpoint: sent,
                    });
                }
                Err(err) => {
                    self.warnings
                        .push(format!("Memory profile collection failed: {err}"));
                }
            }
        }

        Ok(BenchmarkProfileResult {
            endpoint: self
                .endpoint
                .as_ref()
                .map(|endpoint| ProfileEndpointReport {
                    url: endpoint.url.clone(),
                    application_name: self.app_name.clone(),
                }),
            artifacts,
            warnings: self.warnings,
        })
    }
}

fn read_sample_rate() -> u32 {
    env::var("STUDIOFS_PYROSCOPE_SAMPLE_RATE")
        .or_else(|_| env::var("PYROSCOPE_SAMPLE_RATE"))
        .ok()
        .and_then(|value| value.trim().parse::<u32>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(DEFAULT_SAMPLE_RATE)
}

fn read_app_name(benchmark_mode: &str) -> String {
    env::var("STUDIOFS_PYROSCOPE_APP_NAME")
        .or_else(|_| env::var("PYROSCOPE_APPLICATION_NAME"))
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| format!("{DEFAULT_APP_NAME}.{benchmark_mode}"))
}

fn read_endpoint() -> Option<ProfileEndpoint> {
    let url = env::var("STUDIOFS_PYROSCOPE_URL")
        .or_else(|_| env::var("PYROSCOPE_URL"))
        .ok()?;
    let url = url.trim();
    if url.is_empty() {
        return None;
    }
    Some(ProfileEndpoint {
        url: url.to_string(),
        username: env::var("STUDIOFS_PYROSCOPE_USERNAME")
            .or_else(|_| env::var("PYROSCOPE_USERNAME"))
            .ok()
            .filter(|value| !value.trim().is_empty()),
        password: env::var("STUDIOFS_PYROSCOPE_PASSWORD")
            .or_else(|_| env::var("PYROSCOPE_PASSWORD"))
            .ok()
            .filter(|value| !value.trim().is_empty()),
        tenant_id: env::var("STUDIOFS_PYROSCOPE_TENANT_ID")
            .or_else(|_| env::var("PYROSCOPE_TENANT_ID"))
            .ok()
            .filter(|value| !value.trim().is_empty()),
    })
}

fn write_artifact(
    output_dir: &Path,
    run_id: &str,
    benchmark_mode: &str,
    kind: &str,
    suffix: &str,
    bytes: &[u8],
) -> Result<PathBuf> {
    fs::create_dir_all(output_dir)
        .with_context(|| format!("create profile output directory {}", output_dir.display()))?;
    let filename = format!("studiofs-benchmark-{benchmark_mode}-{run_id}-{kind}.{suffix}");
    let path = output_dir.join(filename);
    fs::write(&path, bytes)
        .with_context(|| format!("write profile artifact {}", path.display()))?;
    Ok(path)
}

fn render_cpu_pprof(
    batch: &ReportBatch,
    sample_rate: u32,
    started_at: Timestamp,
    finished_at: Timestamp,
) -> Result<Vec<u8>> {
    let reports = match &batch.data {
        ReportData::Reports(reports) => reports,
        ReportData::RawPprof(bytes) => return Ok(bytes.clone()),
    };
    let started_at_ns =
        u64::try_from(i64::try_from(started_at.as_nanosecond()).unwrap_or_default())
            .context("profile start timestamp is before the Unix epoch")?;
    let elapsed_ns = u64::try_from(
        i64::try_from(finished_at.duration_since(started_at).as_nanos())
            .unwrap_or_default()
            .max(0),
    )
    .context("profile duration exceeds u64::MAX nanoseconds")?;
    let profile = pprof::encode(reports, sample_rate, started_at_ns, elapsed_ns);
    let mut encoded = Vec::new();
    profile.encode(&mut encoded)?;
    gzip_bytes(&encoded)
}

fn render_memory_pprof(batch: &ReportBatch) -> Result<Vec<u8>> {
    match &batch.data {
        ReportData::RawPprof(bytes) => Ok(bytes.clone()),
        ReportData::Reports(reports) => {
            let profile = pprof::encode(reports, DEFAULT_SAMPLE_RATE, 0, 0);
            let mut encoded = Vec::new();
            profile.encode(&mut encoded)?;
            Ok(gzip_bytes(&encoded)?)
        }
    }
}

fn gzip_bytes(input: &[u8]) -> Result<Vec<u8>> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(input)?;
    Ok(encoder.finish()?)
}

fn send_profile(
    endpoint: &ProfileEndpoint,
    application_name: &str,
    run_id: &str,
    benchmark_mode: &str,
    profile_type: &str,
    raw_profile: &[u8],
) -> Result<()> {
    let client = reqwest::blocking::Client::builder()
        .tls_backend_preconfigured(studiofs_data::http::client_tls_config()?)
        .build()
        .context("failed to build reqwest client")?;
    let labels = vec![
        LabelPair {
            name: "service_name".to_string(),
            value: application_name.to_string(),
        },
        LabelPair {
            name: "__name__".to_string(),
            value: profile_type.to_string(),
        },
        LabelPair {
            name: "run_id".to_string(),
            value: run_id.to_string(),
        },
        LabelPair {
            name: "benchmark_mode".to_string(),
            value: benchmark_mode.to_string(),
        },
    ];
    let req = PushRequest {
        series: vec![RawProfileSeries {
            labels,
            samples: vec![RawSample {
                raw_profile: raw_profile.to_vec(),
                id: uuid::Uuid::new_v4().to_string(),
            }],
        }],
    };

    let mut url = Url::parse(&endpoint.url).context("invalid Pyroscope endpoint URL")?;
    url.path_segments_mut()
        .map_err(|_| anyhow!("Pyroscope endpoint URL cannot be used as a base"))?
        .push("push.v1.PusherService")
        .push("Push");

    let mut request = client
        .post(url.as_str())
        .header("User-Agent", "pyroscope-rs/studiofs reqwest".to_string())
        .header("Content-Type", "application/proto")
        .header("Content-Encoding", "gzip")
        .timeout(Duration::from_secs(10));

    if let (Some(username), Some(password)) = (&endpoint.username, &endpoint.password) {
        request = request.basic_auth(username.clone(), Some(password.clone()));
    }
    if let Some(tenant_id) = &endpoint.tenant_id {
        request = request.header("X-Scope-OrgID", tenant_id);
    }

    let mut encoded_req = Vec::new();
    req.encode(&mut encoded_req)?;
    let gzipped_req = gzip_bytes(&encoded_req)?;

    let response = request
        .body(gzipped_req)
        .send()
        .context("send Pyroscope profile")?;
    if !response.status().is_success() {
        return Err(anyhow!(
            "Pyroscope endpoint returned HTTP {}",
            response.status()
        ));
    }
    Ok(())
}
