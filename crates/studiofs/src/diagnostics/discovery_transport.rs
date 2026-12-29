use super::*;

/// Same discovery as scratch, without creating a mounts directory or lock file.
pub(crate) fn discover_local_sessions_read_only() -> Result<Vec<LocalDiagnosticsDiscovery>> {
    let dir = utils::mounts_dir_in_client_root(&utils::get_client_root()?);
    discover_sessions_in(&dir, |mount| {
        let record = utils::mount_record_path_in_mounts_dir(&dir, mount, "json");
        Ok(collector::records::lock_held(&record) == Some(true))
    })
}

pub(crate) fn discover_local_sessions() -> Result<Vec<LocalDiagnosticsDiscovery>> {
    discover_sessions_in(&utils::get_mounts_dir()?, utils::mount_is_active)
}

fn is_expected_diagnostics_client_disconnect(error: &anyhow::Error) -> bool {
    // One-shot diagnostics clients close the pipe after their response (or
    // after their timeout). Unix reports a late response write as BrokenPipe;
    // Windows reports the peer disconnect as ERROR_NO_DATA.
    #[cfg(unix)]
    {
        error.chain().any(|cause| {
            cause
                .downcast_ref::<std::io::Error>()
                .is_some_and(|io_error| io_error.kind() == std::io::ErrorKind::BrokenPipe)
        })
    }

    #[cfg(windows)]
    {
        error.chain().any(|cause| {
            cause
                .downcast_ref::<std::io::Error>()
                .is_some_and(|io_error| io_error.raw_os_error() == Some(ERROR_NO_DATA.0 as i32))
        })
    }

    #[cfg(not(any(unix, windows)))]
    {
        let _ = error;
        false
    }
}

pub(super) fn discover_sessions_in(
    dir: &Path,
    is_mount_active: impl Fn(&str) -> Result<bool>,
) -> Result<Vec<LocalDiagnosticsDiscovery>> {
    let mut sessions = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = match entry {
            Ok(entry) => entry,
            Err(_) => continue,
        };
        let file_type = match entry.file_type() {
            Ok(file_type) => file_type,
            Err(_) => continue,
        };
        if !file_type.is_file() {
            continue;
        }
        if entry.path().extension().and_then(|ext| ext.to_str()) != Some("json") {
            continue;
        }
        let bytes = match fs::read(entry.path()) {
            Ok(bytes) => bytes,
            Err(_) => continue,
        };
        // The mount lock determines liveness here. Only the detached handshake
        // needs to interpret lifecycle states, which newer clients can extend.
        let record =
            match serde_json::from_slice::<utils::MountRecordInfo<serde::de::IgnoredAny>>(&bytes) {
                Ok(record) => record,
                Err(_) => continue,
            };
        if record.mount_point.is_empty() || record.volume.is_empty() {
            continue;
        }
        let Some(discovery) = record.diagnostics else {
            continue;
        };
        if is_mount_active(&record.mount_point)? {
            sessions.push(discovery);
        }
    }
    sessions.sort_by(|left, right| left.mount_point.cmp(&right.mount_point));
    Ok(sessions)
}

#[cfg(test)]
pub(super) use utils::MountRecordDocument as MountRecord;

pub(super) fn discovery_from_source(
    session: DiagnosticsSessionInfo,
    endpoint: LocalDiagnosticsEndpoint,
) -> LocalDiagnosticsDiscovery {
    LocalDiagnosticsDiscovery {
        protocol_version: DIAGNOSTICS_DISCOVERY_VERSION,
        session_id: session.session_id,
        volume: session.volume,
        volume_uuid: session.volume_uuid,
        bridge: session.bridge,
        mount_point: session.mount_point,
        pid: session.pid,
        cache_path: session.cache_path,
        read_only: session.read_only,
        started_unix_ms: session.started_unix_ms,
        endpoint,
        auth_token: Uuid::new_v4().to_string(),
    }
}

pub(super) fn endpoint_for(
    _mounts_dir: &Path,
    base_name: &str,
    pid: u32,
) -> LocalDiagnosticsEndpoint {
    #[cfg(unix)]
    {
        let socket_path = unix_socket_path(_mounts_dir, base_name, pid);
        LocalDiagnosticsEndpoint::UnixSocket {
            path: socket_path.to_string_lossy().into_owned(),
        }
    }

    #[cfg(windows)]
    {
        LocalDiagnosticsEndpoint::WindowsNamedPipe {
            name: format!(r"\\.\pipe\studiofs-{base_name}-{pid}-diagnostics"),
        }
    }
}

#[cfg(unix)]
pub(super) fn unix_socket_path(mounts_dir: &Path, base_name: &str, pid: u32) -> PathBuf {
    let preferred = mounts_dir.join(format!("{base_name}.{pid}.sock"));
    if preferred.as_os_str().as_bytes().len() <= MAX_UNIX_SOCKET_PATH_BYTES {
        return preferred;
    }

    let digest = Sha256::digest(base_name.as_bytes());
    let socket_name = format!("sfsdiag-{pid}-{}.sock", hex::encode(&digest[..8]));
    let shortened = mounts_dir.join(&socket_name);
    if shortened.as_os_str().as_bytes().len() <= MAX_UNIX_SOCKET_PATH_BYTES {
        return shortened;
    }

    // SAFETY: getuid only reads the current process credentials.
    let user_scope = format!("studiofs-diagnostics-{}", unsafe { libc::getuid() });
    let temporary = std::env::temp_dir().join(&user_scope).join(&socket_name);
    if temporary.as_os_str().as_bytes().len() <= MAX_UNIX_SOCKET_PATH_BYTES {
        return temporary;
    }
    PathBuf::from("/tmp").join(user_scope).join(socket_name)
}

pub(crate) fn now_unix_millis() -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};

    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}

#[cfg(unix)]
pub(super) fn bind_unix_listener_path(endpoint: &LocalDiagnosticsEndpoint) -> Result<PathBuf> {
    let LocalDiagnosticsEndpoint::UnixSocket { path } = endpoint;
    let path = PathBuf::from(path);
    if path.as_os_str().as_bytes().len() > MAX_UNIX_SOCKET_PATH_BYTES {
        return Err(anyhow!(
            "diagnostics socket path '{}' exceeds unix socket limit",
            path.display()
        ));
    }
    if path.exists() {
        fs::remove_file(&path)
            .with_context(|| format!("remove stale diagnostics socket '{}'", path.display()))?;
    }
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
        ensure_owner_only_directory(parent)?;
    }
    Ok(path)
}

pub(super) async fn run_server(
    endpoint: LocalDiagnosticsEndpoint,
    auth_token: String,
    source: Arc<dyn DiagnosticsDataSource>,
    lease_manager: Arc<ControllerLeaseManager>,
    investigation_store: Option<Arc<InvestigationStore>>,
    profiling: Option<Arc<DiagnosticsProfilingCoordinator>>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let mut clients = tokio::task::JoinSet::new();
    let connection_limit = Arc::new(Semaphore::new(MAX_DIAGNOSTICS_CONNECTIONS));

    #[cfg(unix)]
    {
        let LocalDiagnosticsEndpoint::UnixSocket { path } = &endpoint;
        let listener = match UnixListener::bind(path) {
            Ok(listener) => listener,
            Err(error) => {
                warn!(path, error = %error, "failed to bind diagnostics socket");
                return;
            }
        };
        if let Err(error) = fs::set_permissions(path, fs::Permissions::from_mode(0o600)) {
            warn!(path, error = %error, "failed to restrict diagnostics socket permissions");
            let _ = fs::remove_file(path);
            return;
        }
        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => break,
                _ = clients.join_next(), if !clients.is_empty() => {},
                accept = listener.accept() => {
                    match accept {
                        Ok((stream, _)) => {
                            let Ok(permit) = connection_limit.clone().try_acquire_owned() else {
                                warn!(path, limit = MAX_DIAGNOSTICS_CONNECTIONS, "diagnostics connection limit reached");
                                drop(stream);
                                continue;
                            };
                            let auth_token = auth_token.clone();
                            let source = source.clone();
                            let lease_manager = lease_manager.clone();
                            let investigation_store = investigation_store.clone();
                            let profiling = profiling.clone();
                            clients.spawn(async move {
                                if let Err(error) = handle_client(stream, auth_token, source, lease_manager, investigation_store, profiling, permit).await
                                    && !is_expected_diagnostics_client_disconnect(&error)
                                {
                                    warn!(error = %error, "diagnostics request failed");
                                }
                            });
                        }
                        Err(error) => {
                            warn!(path, error = %error, "diagnostics accept failed");
                            break;
                        }
                    }
                }
            }
        }
    }

    #[cfg(windows)]
    {
        let LocalDiagnosticsEndpoint::WindowsNamedPipe { name } = &endpoint;
        let pipe_factory = match WindowsPipeFactory::new(name) {
            Ok(factory) => factory,
            Err(error) => {
                warn!(name, error = %error, "failed to configure diagnostics pipe security");
                return;
            }
        };
        let mut server = match pipe_factory.create_server(true) {
            Ok(server) => server,
            Err(error) => {
                warn!(name, error = %error, "failed to create diagnostics pipe");
                return;
            }
        };
        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => break,
                _ = clients.join_next(), if !clients.is_empty() => {},
                connect = server.connect() => {
                    match connect {
                        Ok(()) => {
                            let next_server = match pipe_factory.create_server(false) {
                                Ok(server) => server,
                                Err(error) => {
                                    warn!(name, error = %error, "failed to create diagnostics pipe");
                                    break;
                                }
                            };
                            let connected_server = server;
                            server = next_server;
                            let Ok(permit) = connection_limit.clone().try_acquire_owned() else {
                                warn!(name, limit = MAX_DIAGNOSTICS_CONNECTIONS, "diagnostics connection limit reached");
                                drop(connected_server);
                                continue;
                            };
                            let auth_token = auth_token.clone();
                            let source = source.clone();
                            let lease_manager = lease_manager.clone();
                            let investigation_store = investigation_store.clone();
                            let profiling = profiling.clone();
                            clients.spawn(async move {
                                if let Err(error) = handle_client(connected_server, auth_token, source, lease_manager, investigation_store, profiling, permit).await
                                    && !is_expected_diagnostics_client_disconnect(&error)
                                {
                                    warn!(error = %error, "diagnostics request failed");
                                }
                            });
                        }
                        Err(error) => {
                            warn!(name, error = %error, "diagnostics pipe connect failed");
                            break;
                        }
                    }
                }
            }
        }
    }
    // Let in-flight waits send mount_gone before closing their streams.
    // An idle or stalled peer must never hold up unmount indefinitely.
    if let Some(paths) = source.path_diagnostics() {
        paths.cancel.cancel();
        // A find or tier handler holds its slot until it has joined its worker. Drain
        // those handlers before the general client deadline can abort them.
        let _idle = paths
            .find_slots
            .acquire_many(find::MAX_SEARCHES as u32)
            .await;
        let _ = tokio::time::timeout(collector::DEADLINE, async {
            while clients.join_next().await.is_some() {}
        })
        .await;
    }
    clients.shutdown().await;
}

#[cfg(unix)]
pub(super) async fn connect_unix_with_retry(path: &str) -> Result<UnixStream> {
    let mut last_error = None;
    for _ in 0..CONNECT_RETRY_ATTEMPTS {
        match UnixStream::connect(path).await {
            Ok(stream) => return Ok(stream),
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused
                ) =>
            {
                last_error = Some(error);
                tokio::time::sleep(Duration::from_millis(CONNECT_RETRY_DELAY_MS)).await;
            }
            Err(error) => {
                return Err(error).with_context(|| format!("connect diagnostics socket '{path}'"));
            }
        }
    }
    Err(last_error.unwrap_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "diagnostics socket did not become ready in time",
        )
    }))
    .with_context(|| format!("connect diagnostics socket '{path}'"))
}

#[cfg(windows)]
pub(super) async fn connect_named_pipe_with_retry(
    name: &str,
) -> Result<tokio::net::windows::named_pipe::NamedPipeClient> {
    use tokio::net::windows::named_pipe::ClientOptions;

    let mut last_error = None;
    for _ in 0..CONNECT_RETRY_ATTEMPTS {
        match ClientOptions::new().open(name) {
            Ok(stream) => return Ok(stream),
            Err(error) => {
                last_error = Some(error);
                tokio::time::sleep(Duration::from_millis(CONNECT_RETRY_DELAY_MS)).await;
            }
        }
    }
    Err(last_error.unwrap_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "diagnostics pipe did not become ready in time",
        )
    }))
    .with_context(|| format!("connect diagnostics pipe '{name}'"))
}

#[cfg(test)]
pub(crate) fn set_test_start_failure(message: Option<&str>) {
    *TEST_START_FAILURE.get_or_init(|| Mutex::new(None)).lock() = message.map(str::to_string);
}

#[cfg(test)]
pub(crate) fn set_test_safe_action_audit_failure(message: Option<&str>) {
    *TEST_SAFE_ACTION_AUDIT_FAILURE
        .get_or_init(|| Mutex::new(None))
        .lock() = message.map(str::to_string);
}

pub(super) async fn handle_client<S>(
    stream: S,
    auth_token: String,
    source: Arc<dyn DiagnosticsDataSource>,
    lease_manager: Arc<ControllerLeaseManager>,
    investigation_store: Option<Arc<InvestigationStore>>,
    profiling: Option<Arc<DiagnosticsProfilingCoordinator>>,
    _permit: OwnedSemaphorePermit,
) -> Result<()>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let (reader, mut writer) = tokio::io::split(stream);
    let mut reader = BufReader::new(reader);
    let mut negotiated = None;
    loop {
        let read = read_frame_line(&mut reader, MAX_DIAGNOSTICS_REQUEST_FRAME_BYTES);
        let frame = if let Some(paths) = source.path_diagnostics() {
            tokio::select! {
                biased;
                _ = paths.cancel.cancelled() => break,
                frame = read => frame,
            }
        } else {
            read.await
        };
        let line = match frame {
            Ok(Some(line)) => line,
            Ok(None) => break,
            Err(FrameReadError::TooLarge) => {
                let response = DiagnosticsResponse::Error {
                    code: "request_too_large".to_string(),
                    message: format!(
                        "diagnostics request exceeded {} bytes",
                        MAX_DIAGNOSTICS_REQUEST_FRAME_BYTES
                    ),
                };
                writer
                    .write_all(serde_json::to_string(&response)?.as_bytes())
                    .await?;
                writer.write_all(b"\n").await?;
                writer.flush().await?;
                break;
            }
            Err(FrameReadError::Io(error)) => return Err(error.into()),
            Err(FrameReadError::Utf8(error)) => return Err(error.into()),
        };
        // Deserializer errors may include private request material. Never
        // propagate them to the connection logger or echo them to the peer.
        let Ok(request) = serde_json::from_str::<DiagnosticsRequest>(&line) else {
            return find::write_reply(&mut writer, paths::PathError::InvalidRequest.response())
                .await;
        };
        if let DiagnosticsRequest::Byos(request) = request {
            let response = if request.auth_token != auth_token {
                session_service::unauthorized_response()
            } else if negotiated != Some(BYOS_PROTOCOL_VERSION) {
                DiagnosticsResponse::Error {
                    code: "unsupported".into(),
                    message: "BYOS requires diagnostics protocol v8".into(),
                }
            } else {
                // ADR 0024. No path lookup, credentials, provider or binding access.
                let DiagnosticsClientError { code, message } = byos_unavailable();
                DiagnosticsResponse::Error { code, message }
            };
            return find::write_reply(&mut writer, response).await;
        }
        if let DiagnosticsRequest::Tier {
            auth_token: provided,
            query,
        } = request
        {
            if provided != auth_token {
                return find::write_reply(&mut writer, session_service::unauthorized_response())
                    .await;
            }
            let Some(paths) = source
                .path_diagnostics()
                .filter(|_| negotiated >= Some(FIND_PROTOCOL_VERSION))
            else {
                return find::write_reply(&mut writer, tier::unsupported()).await;
            };
            return tier::serve(paths, query, &mut reader, &mut writer).await;
        }
        if let DiagnosticsRequest::Find(request) = request {
            if request.auth_token != auth_token {
                return find::write_reply(&mut writer, session_service::unauthorized_response())
                    .await;
            }
            let Some(paths) = source
                .path_diagnostics()
                .filter(|_| negotiated >= Some(FIND_PROTOCOL_VERSION))
            else {
                return find::write_reply(&mut writer, find::unsupported()).await;
            };
            return find::serve(paths, *request, &mut reader, &mut writer).await;
        }
        if matches!(request, DiagnosticsRequest::SessionInfo { .. }) {
            negotiated = None;
        }
        let auth_token_for_request = auth_token.clone();
        let source_for_request = source.clone();
        let lease_manager_for_request = lease_manager.clone();
        let investigation_store_for_request = investigation_store.clone();
        let profiling_for_request = profiling.clone();
        let summary = matches!(request, DiagnosticsRequest::RuntimeSummary { .. });
        let execute = move || {
            execute_request(
                request,
                &auth_token_for_request,
                source_for_request.as_ref(),
                &lease_manager_for_request,
                investigation_store_for_request.as_deref(),
                profiling_for_request.as_deref(),
            )
        };
        if summary {
            // Read readiness may mean a pipelined request or a half-close. Drop the
            // JoinSet to abort queued work on cancellation or deadline. Running
            // blocking calls only read aggregates and the fixed event tail.
            let serve = async {
                let mut tasks = tokio::task::JoinSet::new();
                tasks.spawn_blocking(move || encode_summary(&execute()));
                let task = tasks.join_next().await.context("missing summary task")?;
                let frame = task.context("summary task failed")??;
                writer.write_all(&frame).await?;
                writer.flush().await?;
                Ok::<_, anyhow::Error>(())
            };
            match tokio::time::timeout(collector::DEADLINE, serve).await {
                Ok(result) => result?,
                Err(_) => return Ok(()),
            }
            continue;
        }
        // Encode large path pages off the socket reactor as well.
        let (frame, version) = tokio::task::spawn_blocking(move || {
            let response = execute();
            let version = match &response {
                DiagnosticsResponse::SessionInfo { session } => Some(session.protocol_version),
                _ => None,
            };
            let mut frame = serde_json::to_vec(&response)?;
            frame.push(b'\n');
            Ok::<_, serde_json::Error>((frame, version))
        })
        .await
        .map_err(|error| anyhow!("diagnostics request task failed: {error}"))??;
        negotiated = version.or(negotiated);
        writer.write_all(&frame).await?;
        writer.flush().await?;
    }
    Ok(())
}

fn encode_summary(response: &DiagnosticsResponse) -> Result<Vec<u8>> {
    // Serialize into a fixed slice so a single oversized field cannot grow
    // an intermediate String before the response budget is checked.
    let mut frame = vec![0; collector::FRAME_LIMIT];
    let mut output = std::io::Cursor::new(&mut frame[..collector::FRAME_LIMIT - 1]);
    if serde_json::to_writer(&mut output, response).is_err() {
        frame = serde_json::to_vec(&DiagnosticsResponse::Error {
            code: "response_too_large".into(),
            message: "runtime summary exceeded the response limit".into(),
        })?;
    } else {
        let length = output.position() as usize;
        frame.truncate(length);
    }
    frame.push(b'\n');
    Ok(frame)
}

pub(super) enum FrameReadError {
    Io(std::io::Error),
    TooLarge,
    Utf8(std::string::FromUtf8Error),
}

impl From<std::io::Error> for FrameReadError {
    fn from(error: std::io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<std::string::FromUtf8Error> for FrameReadError {
    fn from(error: std::string::FromUtf8Error) -> Self {
        Self::Utf8(error)
    }
}

pub(super) async fn read_frame_line<R>(
    reader: &mut R,
    max_frame_bytes: usize,
) -> std::result::Result<Option<String>, FrameReadError>
where
    R: AsyncBufRead + Unpin,
{
    let mut buffer = Vec::new();

    loop {
        let (consumed, too_large, eof) = {
            let available = reader.fill_buf().await?;
            if available.is_empty() {
                (0, false, true)
            } else if let Some(newline) = available.iter().position(|byte| *byte == b'\n') {
                let take = newline + 1;
                if buffer.len() + take > max_frame_bytes {
                    (take, true, false)
                } else {
                    buffer.extend_from_slice(&available[..take]);
                    (take, false, false)
                }
            } else {
                let take = available.len();
                if buffer.len() + take > max_frame_bytes {
                    (take, true, false)
                } else {
                    buffer.extend_from_slice(available);
                    (take, false, false)
                }
            }
        };
        if eof {
            if buffer.is_empty() {
                return Ok(None);
            }
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "incomplete diagnostics frame",
            )
            .into());
        }

        reader.consume(consumed);
        if too_large {
            return Err(FrameReadError::TooLarge);
        }
        if buffer.last() == Some(&b'\n') {
            break;
        }
    }

    while matches!(buffer.last(), Some(b'\n' | b'\r')) {
        buffer.pop();
    }

    Ok(Some(String::from_utf8(buffer)?))
}

pub(super) fn execute_request(
    request: DiagnosticsRequest,
    auth_token: &str,
    source: &dyn DiagnosticsDataSource,
    lease_manager: &ControllerLeaseManager,
    investigation_store: Option<&InvestigationStore>,
    profiling: Option<&DiagnosticsProfilingCoordinator>,
) -> DiagnosticsResponse {
    let service = DiagnosticsSessionService::new(DiagnosticsSessionDeps {
        source,
        leases: lease_manager,
        store: investigation_store,
        profiling,
    });
    dispatch_protocol(&service, auth_token, request)
}

pub(super) async fn send_request<S>(
    stream: S,
    request: DiagnosticsRequest,
) -> Result<DiagnosticsResponse>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let (reader, mut writer) = tokio::io::split(stream);
    let mut reader = BufReader::new(reader);
    writer
        .write_all(serde_json::to_string(&request)?.as_bytes())
        .await?;
    writer.write_all(b"\n").await?;
    writer.flush().await?;
    read_response(&mut reader).await
}

pub(super) async fn read_response(
    reader: &mut (impl AsyncBufRead + Unpin),
) -> Result<DiagnosticsResponse> {
    let line = match read_frame_line(reader, MAX_DIAGNOSTICS_RESPONSE_FRAME_BYTES).await {
        Ok(Some(line)) => line,
        Ok(None) => {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "diagnostics peer closed without responding",
            )
            .into());
        }
        Err(FrameReadError::TooLarge) => {
            return Err(anyhow!(
                "diagnostics response exceeded {} bytes",
                MAX_DIAGNOSTICS_RESPONSE_FRAME_BYTES
            ));
        }
        Err(FrameReadError::Io(error)) => return Err(error.into()),
        Err(FrameReadError::Utf8(error)) => return Err(error.into()),
    };
    serde_json::from_str(&line).map_err(|_| anyhow!("invalid diagnostics response"))
}

#[cfg(unix)]
pub(super) fn ensure_owner_only_directory(path: &Path) -> Result<()> {
    fs::set_permissions(path, fs::Permissions::from_mode(0o700))
        .with_context(|| format!("restrict directory permissions for '{}'", path.display()))
}

#[cfg(not(unix))]
pub(super) fn ensure_owner_only_directory(_path: &Path) -> Result<()> {
    Ok(())
}

#[cfg(windows)]
pub(super) struct WindowsPipeFactory {
    name: String,
    security_descriptor: WindowsSecurityDescriptor,
}

#[cfg(windows)]
impl WindowsPipeFactory {
    pub(super) fn new(name: &str) -> Result<Self> {
        Ok(Self {
            name: name.to_string(),
            security_descriptor: WindowsSecurityDescriptor::same_user_only()?,
        })
    }

    pub(super) fn create_server(&self, first_pipe_instance: bool) -> Result<NamedPipeServer> {
        let mut options = ServerOptions::new();
        options
            .first_pipe_instance(first_pipe_instance)
            .reject_remote_clients(true);

        let mut attrs = SECURITY_ATTRIBUTES {
            nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: self.security_descriptor.as_ptr().0,
            bInheritHandle: false.into(),
        };

        // SAFETY: `attrs` is a fully initialized `SECURITY_ATTRIBUTES` that
        // remains live for the call. Its descriptor pointer came from the
        // successful conversion in `self` and is kept alive for the same time.
        unsafe {
            options.create_with_security_attributes_raw(
                &self.name,
                &mut attrs as *mut _ as *mut c_void,
            )
        }
        .with_context(|| format!("create diagnostics pipe '{}'", self.name))
    }
}

#[cfg(windows)]
pub(super) struct WindowsSecurityDescriptor {
    descriptor: PSECURITY_DESCRIPTOR,
}

#[cfg(windows)]
impl WindowsSecurityDescriptor {
    pub(super) fn same_user_only() -> Result<Self> {
        let mut descriptor = PSECURITY_DESCRIPTOR::default();
        // SAFETY: `w!` supplies a static, NUL-terminated UTF-16 SDDL string,
        // and `descriptor` is a valid writable out-parameter for the call.
        unsafe {
            ConvertStringSecurityDescriptorToSecurityDescriptorW(
                w!("D:P(A;;GA;;;OW)"),
                SDDL_REVISION_1,
                &mut descriptor,
                None,
            )
        }
        .context("build same-user security descriptor for diagnostics pipe")?;

        Ok(Self { descriptor })
    }

    pub(super) fn as_ptr(&self) -> PSECURITY_DESCRIPTOR {
        self.descriptor
    }
}

#[cfg(windows)]
impl Drop for WindowsSecurityDescriptor {
    fn drop(&mut self) {
        // SAFETY: Successful construction stores the unique descriptor pointer
        // returned by the conversion API, and this owner has not freed it yet.
        unsafe {
            let _ = LocalFree(Some(HLOCAL(self.descriptor.0)));
        }
    }
}

#[cfg(windows)]
// SAFETY: This wrapper uniquely owns the process-local buffer returned by
// `ConvertStringSecurityDescriptorToSecurityDescriptorW`; ownership can move
// between threads, and `Drop` releases it with the matching `LocalFree`.
unsafe impl Send for WindowsSecurityDescriptor {}

#[cfg(windows)]
// SAFETY: The descriptor is immutable after construction. Its only use is as
// the input security descriptor to a synchronous named-pipe creation call,
// while the factory keeps this owner alive; concurrent calls only read it.
unsafe impl Sync for WindowsSecurityDescriptor {}

#[cfg(all(test, windows))]
mod tests {
    use super::*;

    #[test]
    fn windows_security_descriptor_remains_valid_after_thread_transfer() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<WindowsSecurityDescriptor>();

        let descriptor = WindowsSecurityDescriptor::same_user_only()
            .expect("create diagnostics security descriptor");
        assert!(!descriptor.as_ptr().0.is_null());
        std::thread::spawn(move || {
            // SAFETY: Successful construction owns an initialized descriptor
            // that remains live and unmodified throughout this read-only call.
            assert!(unsafe {
                windows::Win32::Security::IsValidSecurityDescriptor(descriptor.as_ptr()).as_bool()
            });
            drop(descriptor);
        })
        .join()
        .expect("validate and drop descriptor on another thread");
    }

    #[test]
    fn windows_client_disconnect_error_232_is_expected() {
        let disconnect = anyhow::Error::from(std::io::Error::from_raw_os_error(232));
        let other_pipe_error = anyhow::Error::from(std::io::Error::from_raw_os_error(109));

        assert!(is_expected_diagnostics_client_disconnect(&disconnect));
        assert!(!is_expected_diagnostics_client_disconnect(
            &other_pipe_error
        ));
    }
}

#[cfg(all(test, unix))]
mod unix_tests {
    use super::*;

    #[test]
    fn rustcrypto_short_socket_name() {
        let path = unix_socket_path(Path::new("/tmp"), &"a".repeat(300), 42);
        assert_eq!(
            path.file_name().unwrap(),
            "sfsdiag-42-9835fa6bf4e20a9b.sock"
        );
    }

    #[test]
    fn unix_client_broken_pipe_is_expected() {
        let disconnect = anyhow::Error::from(std::io::Error::from(std::io::ErrorKind::BrokenPipe));
        let other_error =
            anyhow::Error::from(std::io::Error::from(std::io::ErrorKind::ConnectionReset));

        assert!(is_expected_diagnostics_client_disconnect(&disconnect));
        assert!(!is_expected_diagnostics_client_disconnect(&other_error));
    }
}
