use super::*;
use crate::snapshot::root_manifest::ArtifactRoots;

pub(super) const LAST_PAYLOAD_ROOT: &str = "last_payload_root";
pub(super) const LOCAL_UPGRADE_STAGE: &str = "local_redb_upgrade_stage";
pub(super) const LOCAL_ADOPTION_STAGE: &str = "local_volume_adoption_stage";

pub(super) fn redb_open_error(error: redb::DatabaseError) -> MetaError {
    match error {
        redb::DatabaseError::DatabaseAlreadyOpen => MetaError::RedbDatabaseBusy,
        redb::DatabaseError::LockProtocolMismatch => MetaError::RedbLockProtocolMismatch,
        redb::DatabaseError::RepairAborted => MetaError::RedbRepairRequired,
        error => MetaError::RedbOpen(Arc::new(error)),
    }
}

/// Test-only crash hook contract shared with the `studiofs-e2e`
/// forward-compatibility crash matrix
/// (`crates/studiofs-e2e/src/scenario/workloads/forward_compat_matrix.rs`).
/// When this variable is `1`, the test successor exits with
/// [`EXIT_AFTER_LOCAL_ACTIVATION_CODE`] right after local upgrade stage
/// [`EXIT_AFTER_LOCAL_ACTIVATION_STAGE`] commits.
#[cfg(feature = "test-successor")]
const EXIT_AFTER_LOCAL_ACTIVATION_ENV: &str = "STUDIOFS_E2E_EXIT_AFTER_LOCAL_ACTIVATION";
/// The irreversible local revision stage after which the hook exits.
#[cfg(feature = "test-successor")]
const EXIT_AFTER_LOCAL_ACTIVATION_STAGE: u8 = 3;
/// Process exit status the E2E runner expects from the hook.
#[cfg(feature = "test-successor")]
const EXIT_AFTER_LOCAL_ACTIVATION_CODE: i32 = 86;

pub(super) fn local_header(info: &FormatInfo, previous: Option<&[u8]>) -> MetaResult<Vec<u8>> {
    if cfg!(feature = "test-successor")
        && let Some(previous) = previous
    {
        let previous: serde_json::Value = serde_json::from_slice(previous)
            .map_err(|error| crate::invalid_format_info_json(&error))?;
        if let Some(revision) = previous.get(crate::LOCAL_REDB_REVISION) {
            let mut header = serde_json::to_value(info)
                .map_err(|error| crate::invalid_format_info_json(&error))?;
            header[crate::LOCAL_REDB_REVISION] = revision.clone();
            return serde_json::to_vec(&header)
                .map_err(|error| crate::invalid_format_info_json(&error));
        }
    }
    serde_json::to_vec(info).map_err(|error| crate::invalid_format_info_json(&error))
}

impl RedbMetaEngine {
    /// Compare a read-only snapshot with a reconstruction of the catalog cut.
    /// Connection settings and local index markers are not part of the cut.
    pub fn matches_snapshot_reconstruction(&self, rebuilt: &Self) -> MetaResult<bool> {
        self.compare_snapshot_reconstruction(rebuilt, None)
    }

    /// Compare two artifacts against the same independently pinned source.
    ///
    /// # Errors
    /// Rejects either image if its projection violates the source requirement,
    /// even when both images are missing the same required data.
    pub fn matches_snapshot_reconstruction_for_source(
        &self,
        rebuilt: &Self,
        expected: ArtifactRoots<'_>,
    ) -> MetaResult<bool> {
        self.compare_snapshot_reconstruction(rebuilt, Some(expected))
    }

    fn compare_snapshot_reconstruction(
        &self,
        rebuilt: &Self,
        expected: Option<ArtifactRoots<'_>>,
    ) -> MetaResult<bool> {
        verify_shared_header(&self.get_format_info()?, &rebuilt.get_format_info()?)?;
        let rows = |engine: &Self| -> MetaResult<RedbSnapshot> {
            let mut snapshot = engine.export_snapshot()?;
            snapshot.settings.retain(|(key, _)| {
                matches!(
                    key.as_str(),
                    super::volume_settings::VOLUME_SETTINGS_KEY
                        | super::volume_settings::BASE_VOLUME_SETTINGS_KEY
                )
            });
            Ok(snapshot)
        };
        Ok(
            self.snapshot_artifact_roots(expected)? == rebuilt.snapshot_artifact_roots(expected)?
                && rows(self)? == rows(rebuilt)?,
        )
    }

    /// Read the last writable mount's local association under the stopped-cache lock.
    pub fn last_payload_root(&self) -> MetaResult<Option<String>> {
        Self::last_payload_root_from_read_txn(&self.begin_read_txn()?)
    }

    /// Read the same association without opening the stopped cache for writing.
    pub fn read_last_payload_root(path: impl AsRef<Path>) -> MetaResult<Option<String>> {
        let txn = Self::open_readonly(path)?
            .begin_read()
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Self::last_payload_root_from_read_txn(&txn)
    }

    fn last_payload_root_from_read_txn(txn: &ReadTransaction) -> MetaResult<Option<String>> {
        let table = txn
            .open_table(SETTINGS_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Ok(table
            .get(LAST_PAYLOAD_ROOT)?
            .and_then(|value| std::str::from_utf8(value.value()).ok().map(str::to_owned)))
    }

    /// Read a stopped cache's migration header while retaining exclusive database ownership.
    /// This accepts the published legacy formats and the current format.
    pub fn format_info_for_upgrade(&self) -> MetaResult<FormatInfo> {
        let txn = self.begin_read_txn()?;
        Self::read_format_info_for_upgrade_from_read_txn(&txn)
    }

    pub(super) fn read_format_info_for_upgrade_from_read_txn(
        txn: &redb::ReadTransaction,
    ) -> MetaResult<FormatInfo> {
        let table = match txn.open_table(SETTINGS_TABLE) {
            Ok(table) => table,
            Err(redb::TableError::TableDoesNotExist(_)) => return Err(MetaError::NotFormatted),
            Err(error) => return Err(MetaError::Storage(error.to_string())),
        };
        let bytes = table.get("format")?.ok_or(MetaError::NotFormatted)?;
        let version: crate::FormatVersionOnly = serde_json::from_slice(bytes.value())
            .map_err(|error| crate::invalid_format_info_json(&error))?;
        if !crate::compat::MIGRATABLE_VOLUME_FORMATS.contains(&version.format_version) {
            return crate::decode_local_format_info(bytes.value());
        }
        let info: FormatInfo =
            serde_json::from_slice(bytes.value()).map_err(crate::format_info_decode_error)?;
        info.validate_format_contract()?;
        Ok(info)
    }

    /// Advance the stopped local metadata database to the compiled local revision.
    #[cfg(feature = "test-successor")]
    pub fn upgrade_local_revision(&self) -> MetaResult<()> {
        self.advance_local_revision(|stage| {
            if stage == EXIT_AFTER_LOCAL_ACTIVATION_STAGE
                && std::env::var(EXIT_AFTER_LOCAL_ACTIVATION_ENV).as_deref() == Ok("1")
            {
                // Leave the database unclosed after the irreversible stage
                // commits, before the marker is removed by the next transaction.
                std::process::exit(EXIT_AFTER_LOCAL_ACTIVATION_CODE);
            }
            Ok(())
        })
    }

    #[cfg(feature = "test-successor")]
    pub(crate) fn advance_local_revision(
        &self,
        checkpoint: impl Fn(u8) -> MetaResult<()>,
    ) -> MetaResult<()> {
        self.advance_local_upgrade(None, checkpoint)
    }

    /// Activate the adopted shared format without resetting local serving state.
    pub fn upgrade_local_format6(&self, shared: &FormatInfo) -> MetaResult<()> {
        crate::ensure_supported_format_version(shared)?;
        self.advance_local_upgrade(Some(shared), |_| Ok(()))
    }

    pub(crate) fn advance_local_upgrade(
        &self,
        shared: Option<&FormatInfo>,
        checkpoint: impl Fn(u8) -> MetaResult<()>,
    ) -> MetaResult<()> {
        let current_revision = crate::version::LOCAL_METADATA_LAYOUT.current;
        let stage_key = if shared.is_some() {
            LOCAL_ADOPTION_STAGE
        } else {
            LOCAL_UPGRADE_STAGE
        };
        checkpoint(0)?;
        loop {
            let txn = self.begin_immediate_write_txn()?;
            let next = {
                let mut table = txn
                    .open_table(SETTINGS_TABLE)
                    .map_err(|error| MetaError::Storage(error.to_string()))?;
                let mut header: serde_json::Value = {
                    let bytes = table.get("format")?.ok_or(MetaError::NotFormatted)?;
                    serde_json::from_slice(bytes.value())
                        .map_err(|error| crate::invalid_format_info_json(&error))?
                };
                let stage = table.get(stage_key)?.map(|stage| stage.value().to_vec());
                let revision = header
                    .get(crate::LOCAL_REDB_REVISION)
                    .cloned()
                    .map(serde_json::from_value::<u16>)
                    .transpose()
                    .map_err(|error| crate::invalid_format_info_json(&error))?;
                let local = decode_upgrade_header(&header)?;
                let activated = if let Some(shared) = shared {
                    let mut candidate = local.clone();
                    candidate.format_version = shared.format_version;
                    verify_shared_header(&candidate, shared)?;
                    if !matches!(
                        local.format_version,
                        6 | crate::schema::CURRENT_FORMAT_VERSION
                    ) {
                        return Err(MetaError::UnsupportedFormatVersion {
                            found: local.format_version,
                            expected: 6,
                        });
                    }
                    local.format_version == shared.format_version
                } else {
                    crate::ensure_supported_format_version(&local)?;
                    revision == Some(current_revision)
                };
                let next = match (stage.as_deref(), activated) {
                    (None, true) => return Ok(()),
                    (None, false) => 1,
                    (Some([1]), false) => 2,
                    (Some([2]), false) => {
                        if let Some(shared) = shared {
                            header["format_version"] = shared.format_version.into();
                        } else {
                            header[crate::LOCAL_REDB_REVISION] = current_revision.into();
                        }
                        let bytes = serde_json::to_vec(&header)
                            .map_err(|error| crate::invalid_format_info_json(&error))?;
                        table.insert("format", bytes.as_slice())?;
                        3
                    }
                    (Some([3]), true) => {
                        checkpoint(4)?;
                        table.remove(stage_key)?;
                        0
                    }
                    _ => {
                        return Err(MetaError::RepairRequired(
                            "invalid local redb upgrade stage".into(),
                        ));
                    }
                };
                if next != 0 {
                    table.insert(stage_key, [next].as_slice())?;
                }
                next
            };
            txn.commit()
                .map_err(|error| MetaError::Storage(error.to_string()))?;
            if next == 0 {
                return Ok(());
            }
            checkpoint(next)?;
        }
    }

    /// Finish a stopped local cache's header upgrade after shared authority was
    /// upgraded. No journal, accepted payload state, inode or counter is reset.
    /// The caller must supply the format fetched from upgraded shared authority.
    pub fn upgrade_local_format5(&self, shared: &FormatInfo) -> MetaResult<()> {
        if shared.format_version != 6 {
            return Err(MetaError::UnsupportedFormatVersion {
                found: shared.format_version,
                expected: 6,
            });
        }
        shared.validate_format_contract()?;
        let txn = self.begin_write_txn()?;
        {
            let mut table = txn
                .open_table(SETTINGS_TABLE)
                .map_err(|error| MetaError::Storage(error.to_string()))?;
            let (mut local, previous) = {
                let bytes = table.get("format")?.ok_or(MetaError::NotFormatted)?;
                let version: crate::FormatVersionOnly = serde_json::from_slice(bytes.value())
                    .map_err(|error| crate::invalid_format_info_json(&error))?;
                let local: FormatInfo = if matches!(version.format_version, 5 | 6) {
                    serde_json::from_slice(bytes.value())
                        .map_err(crate::format_info_decode_error)?
                } else {
                    crate::decode_local_format_info(bytes.value())?
                };
                (local, bytes.value().to_vec())
            };
            if !matches!(local.format_version, 5 | 6) {
                return Err(MetaError::UnsupportedFormatVersion {
                    found: local.format_version,
                    expected: 5,
                });
            }
            local.format_version = 6;
            verify_shared_header(&local, shared)?;
            let bytes = local_header(&local, Some(&previous))?;
            table.insert("format", bytes.as_slice())?;
        }
        txn.commit()
            .map_err(|error| MetaError::Storage(error.to_string()))
    }

    pub(super) fn read_format_info_from_read_txn(
        txn: &redb::ReadTransaction,
    ) -> MetaResult<FormatInfo> {
        let table = match txn.open_table(SETTINGS_TABLE) {
            Ok(table) => table,
            Err(redb::TableError::TableDoesNotExist(_)) => return Err(MetaError::NotFormatted),
            Err(error) => return Err(MetaError::Storage(error.to_string())),
        };
        if table.get(LOCAL_ADOPTION_STAGE)?.is_some() {
            return Err(MetaError::LocalAdoptionPending);
        }
        if cfg!(feature = "test-successor") && table.get(LOCAL_UPGRADE_STAGE)?.is_some() {
            return Err(MetaError::UpgradeRequired {
                reason: crate::UpgradeRequiredReason::LocalRedbUpgradePending,
            });
        }
        let entry = table
            .get("format")
            .map_err(|e| MetaError::Storage(e.to_string()))?
            .ok_or(MetaError::NotFormatted)?;
        crate::decode_local_format_info(entry.value())
    }

    /// Read persisted format metadata from a redb file without opening the full engine.
    pub fn read_format_info_readonly(path: impl AsRef<Path>) -> MetaResult<FormatInfo> {
        let txn = Self::open_readonly(path)?
            .begin_read()
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Self::read_format_info_from_read_txn(&txn)
    }

    /// Read the actual persisted layout revision of a closed, formatted redb store.
    pub fn read_local_revision(path: impl AsRef<Path>) -> MetaResult<u16> {
        let txn = Self::open_readonly(path)?
            .begin_read()
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Self::read_format_info_from_read_txn(&txn)?;
        let settings = txn
            .open_table(SETTINGS_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let entry = settings.get("format")?.ok_or(MetaError::NotFormatted)?;
        let header: serde_json::Value = serde_json::from_slice(entry.value())
            .map_err(|error| crate::invalid_format_info_json(&error))?;
        header.get(crate::LOCAL_REDB_REVISION).map_or(
            Ok(crate::version::LOCAL_METADATA_LAYOUT.min_supported),
            |revision| {
                serde_json::from_value(revision.clone())
                    .map_err(|error| crate::invalid_format_info_json(&error))
            },
        )
    }

    /// Like [`Self::format_info_for_upgrade`], read-only and without
    /// creating tables, for `studiofs mupdate --dry-run`.
    pub fn read_format_info_for_upgrade_readonly(path: impl AsRef<Path>) -> MetaResult<FormatInfo> {
        let txn = Self::open_readonly(path)?
            .begin_read()
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Self::read_format_info_for_upgrade_from_read_txn(&txn)
    }

    /// Reads both the volume format header and local cutover readiness state
    /// (`unpublished_events`, `local_version`) from one read-only snapshot.
    pub fn read_upgrade_and_cutover_state_readonly(
        path: impl AsRef<Path>,
    ) -> MetaResult<(FormatInfo, crate::volume_protocol::CutoverLocalState)> {
        let txn = Self::open_readonly(path)?
            .begin_read()
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Self::upgrade_and_cutover_state_from_read_txn(&txn)
    }

    /// Read the format and local cutover facts while keeping this database handle open.
    pub fn upgrade_and_cutover_state(
        &self,
    ) -> MetaResult<(FormatInfo, crate::volume_protocol::CutoverLocalState)> {
        let txn = self.begin_read_txn()?;
        Self::upgrade_and_cutover_state_from_read_txn(&txn)
    }

    fn upgrade_and_cutover_state_from_read_txn(
        txn: &ReadTransaction,
    ) -> MetaResult<(FormatInfo, crate::volume_protocol::CutoverLocalState)> {
        let format = Self::read_format_info_for_upgrade_from_read_txn(txn)?;
        let local_state = match txn.open_table(COUNTERS_TABLE) {
            Ok(_) => {
                let (local_event_end, durable_cursor) =
                    Self::local_outbound_ack_positions_from_read_txn(txn)?;
                let unpublished_events = local_event_end.saturating_sub(durable_cursor);
                let version = Self::read_counter_from_read_txn(
                    txn,
                    crate::shared_metadata::replication::local_state::LOCAL_PG_VERSION_COUNTER,
                )?;
                crate::volume_protocol::CutoverLocalState {
                    unpublished_events,
                    local_version: Some(i64::try_from(version).map_err(|_| {
                        MetaError::Storage(format!(
                            "local PostgreSQL version {version} exceeds i64"
                        ))
                    })?),
                }
            }
            Err(redb::TableError::TableDoesNotExist(_)) => {
                crate::volume_protocol::CutoverLocalState::default()
            }
            Err(error) => return Err(MetaError::Storage(error.to_string())),
        };
        Ok((format, local_state))
    }

    pub(super) fn open_readonly(path: impl AsRef<Path>) -> MetaResult<ReadOnlyDatabase> {
        match ReadOnlyDatabase::open(path.as_ref()) {
            Ok(db) => Ok(db),
            Err(redb::DatabaseError::Storage(redb::StorageError::Io(err)))
                if err.kind() == ErrorKind::NotFound =>
            {
                Err(MetaError::NotFormatted)
            }
            Err(error) => Err(redb_open_error(error)),
        }
    }

    pub(super) fn format_info_from_write_txn(
        txn: &redb::WriteTransaction,
    ) -> MetaResult<FormatInfo> {
        let table = txn
            .open_table(SETTINGS_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let entry = table
            .get("format")
            .map_err(|e| MetaError::Storage(e.to_string()))?
            .ok_or(MetaError::NotFormatted)?;
        crate::decode_local_format_info(entry.value())
    }
}

fn decode_upgrade_header(header: &serde_json::Value) -> MetaResult<FormatInfo> {
    let mut header = header.clone();
    if let Some(object) = header.as_object_mut()
        && let Some(revision) = object.remove(crate::LOCAL_REDB_REVISION)
    {
        let revision = serde_json::from_value(revision)
            .map_err(|error| crate::invalid_format_info_json(&error))?;
        crate::version::LOCAL_METADATA_LAYOUT.check(revision)?;
    }
    let info: FormatInfo =
        serde_json::from_value(header).map_err(crate::format_info_decode_error)?;
    info.validate_format_contract()?;
    Ok(info)
}

fn verify_shared_header(local: &FormatInfo, shared: &FormatInfo) -> MetaResult<()> {
    // Fields that legitimately differ are not identity: `discover` stores this
    // client's own DSN, and shared S3 settings may change while this cache is
    // stopped (the PostgreSQL engine refreshes them on open). Only this
    // comparison copy takes the shared values; the stored local header keeps its own.
    let mut local = local.clone();
    local.endpoint.clone_from(&shared.endpoint);
    local.bucket.clone_from(&shared.bucket);
    local.access_key.clone_from(&shared.access_key);
    local.secret_key.clone_from(&shared.secret_key);
    local.region.clone_from(&shared.region);
    if let (Some(local), Some(shared)) = (
        local.metadata.postgres.as_mut(),
        shared.metadata.postgres.as_ref(),
    ) {
        local.url.clone_from(&shared.url);
    }
    if let (Some(local), Some(shared)) = (
        local.metadata.redis.as_mut(),
        shared.metadata.redis.as_ref(),
    ) {
        local.url.clone_from(&shared.url);
    }
    let as_json = |format: &FormatInfo| {
        serde_json::to_value(format).map_err(|error| crate::invalid_format_info_json(&error))
    };
    if as_json(&local)? != as_json(shared)? {
        return Err(MetaError::Storage(
            "local and shared format identity differ; cache was not changed".into(),
        ));
    }
    Ok(())
}

impl MetaFormat for RedbMetaEngine {
    fn set_format_info(&self, info: &FormatInfo) -> MetaResult<()> {
        info.validate_format_contract()?;
        let txn = self.begin_write_txn()?;
        {
            let mut table = txn
                .open_table(SETTINGS_TABLE)
                .map_err(|e| MetaError::Storage(e.to_string()))?;
            let json = {
                let previous = table.get("format")?;
                local_header(info, previous.as_ref().map(|value| value.value()))?
            };
            table
                .insert("format", json.as_slice())
                .map_err(|e| MetaError::Storage(e.to_string()))?;
        }
        txn.commit()
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Ok(())
    }

    fn get_format_info(&self) -> MetaResult<FormatInfo> {
        let txn = self.begin_read_txn()?;
        Self::read_format_info_from_read_txn(&txn)
    }
}
