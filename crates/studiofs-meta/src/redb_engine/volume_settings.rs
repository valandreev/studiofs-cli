use super::*;
use crate::trash::{MetaVolumeSettings, VolumeSettings};

pub(super) const VOLUME_SETTINGS_KEY: &str = "volume_settings";
pub(super) const BASE_VOLUME_SETTINGS_KEY: &str = "base_volume_settings";

#[cfg(test)]
type SettingsReadHook = fn(&RedbMetaEngine);

#[cfg(test)]
type SettingsCommitHook = Box<dyn FnOnce() -> MetaResult<()>>;

#[cfg(test)]
thread_local! {
    pub(super) static BEFORE_SETTINGS_COMMIT: Cell<Option<SettingsCommitHook>> = const { Cell::new(None) };
    static AFTER_SETTINGS_READ: Cell<Option<SettingsReadHook>> = const { Cell::new(None) };
}

#[derive(Default)]
pub(super) struct SettingsCache {
    generation: u64,
    committing: bool,
    value: Option<VolumeSettings>,
}

// The writer guard serializes settings commits, including bypass cleanup.
pub(super) struct SettingsCommit<'a>(&'a Mutex<SettingsCache>);

impl<'a> SettingsCommit<'a> {
    pub(super) fn begin(cache: &'a Mutex<SettingsCache>) -> Self {
        let mut state = cache.lock().unwrap_or_else(|e| e.into_inner());
        state.invalidate();
        state.committing = true;
        Self(cache)
    }
}

impl Drop for SettingsCommit<'_> {
    fn drop(&mut self) {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).committing = false;
    }
}

impl SettingsCache {
    pub(super) fn invalidate(&mut self) {
        self.generation = self.generation.wrapping_add(1);
        self.value = None;
    }
}

impl RedbMetaEngine {
    pub(super) fn apply_volume_settings_in_txn(
        txn: &RedbWriteTransaction<'_>,
        key: &str,
        settings: &VolumeSettings,
    ) -> MetaResult<()> {
        let mut table = txn
            .open_table(SETTINGS_TABLE)
            .map_err(|error| MetaError::Storage(error.to_string()))?;
        if let Some(format) = table.get("format")? {
            crate::decode_local_format_info(format.value())?;
        }
        let current = table
            .get(key)?
            .map(|entry| VolumeSettings::decode_json(entry.value()))
            .transpose()?
            .unwrap_or_default();
        if !current.is_superseded_by(settings)? {
            return Ok(());
        }
        if current.logical_quota_bytes.is_none() && settings.logical_quota_bytes.is_some() {
            txn.invalidate(InvalidationIntent::Reset);
        }
        let bytes = serde_json::to_vec(settings)
            .map_err(|error| MetaError::Serialization(error.to_string()))?;
        table.insert(key, bytes.as_slice())?;
        txn.settings_changed.set(true);
        Ok(())
    }
}

impl MetaVolumeSettings for RedbMetaEngine {
    fn volume_settings(&self) -> MetaResult<VolumeSettings> {
        loop {
            let generation = {
                let cache = self
                    .settings_cache
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if cache.committing {
                    // A snapshot opened during commit must never populate the cache.
                    drop(cache);
                    return self.read_volume_settings();
                }
                if let Some(settings) = cache.value {
                    return Ok(settings);
                }
                cache.generation
            };
            // Open redb outside the cache lock to preserve database-before-cache lock order.
            let value = self.read_volume_settings();
            #[cfg(test)]
            if let Some(hook) = AFTER_SETTINGS_READ.take() {
                hook(self);
            }
            let settings = value?;
            let mut cache = self
                .settings_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if cache.generation == generation {
                cache.value = Some(settings);
                return Ok(settings);
            }
        }
    }

    fn invalidate_volume_settings_cache(&self) {
        self.settings_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .invalidate();
    }

    fn compare_and_set_trash_days(
        &self,
        expected_revision: u64,
        days: u32,
    ) -> MetaResult<Option<VolumeSettings>> {
        self.update_settings(expected_revision, |settings| settings.trash.set_days(days))
    }

    fn compare_and_set_logical_quota_bytes(
        &self,
        expected_revision: u64,
        bytes: Option<u64>,
    ) -> MetaResult<Option<VolumeSettings>> {
        self.update_settings(expected_revision, |settings| {
            settings.logical_quota_bytes = bytes
        })
    }

    fn compare_and_set_compression(
        &self,
        expected_revision: u64,
        compression: crate::trash::CompressionPolicy,
    ) -> MetaResult<Option<VolumeSettings>> {
        self.update_settings(expected_revision, |settings| {
            settings.compression = compression
        })
    }
}

impl RedbMetaEngine {
    fn read_volume_settings(&self) -> MetaResult<VolumeSettings> {
        let txn = self.begin_read_txn()?;
        let table = txn
            .open_table(SETTINGS_TABLE)
            .map_err(|error| MetaError::Storage(error.to_string()))?;
        table
            .get(VOLUME_SETTINGS_KEY)?
            .or(table.get(BASE_VOLUME_SETTINGS_KEY)?)
            .map(|entry| VolumeSettings::decode_json(entry.value()))
            .transpose()
            .map(Option::unwrap_or_default)
    }

    fn update_settings(
        &self,
        expected_revision: u64,
        update: impl FnOnce(&mut VolumeSettings),
    ) -> MetaResult<Option<VolumeSettings>> {
        let txn = self.begin_write_txn()?;
        let mut settings = {
            let table = txn
                .open_table(SETTINGS_TABLE)
                .map_err(|e| MetaError::Storage(e.to_string()))?;
            if let Some(format) = table.get("format")? {
                crate::decode_local_format_info(format.value())?;
            }
            table
                .get(VOLUME_SETTINGS_KEY)?
                .or(table.get(BASE_VOLUME_SETTINGS_KEY)?)
                .map(|entry| VolumeSettings::decode_json(entry.value()))
                .transpose()?
                .unwrap_or_default()
        };
        if settings.revision != expected_revision {
            return Ok(None);
        }
        settings.revision = settings
            .revision
            .checked_add(1)
            .ok_or_else(|| MetaError::Storage("volume settings revision overflow".into()))?;
        let previous_limit = settings.logical_quota_bytes;
        update(&mut settings);
        if previous_limit.is_none() && settings.logical_quota_bytes.is_some() {
            txn.invalidate(InvalidationIntent::Reset);
        }
        let encoded =
            serde_json::to_vec(&settings).map_err(|e| MetaError::Serialization(e.to_string()))?;
        txn.open_table(SETTINGS_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?
            .insert(VOLUME_SETTINGS_KEY, encoded.as_slice())?;
        txn.settings_changed.set(true);
        Self::append_event_in_txn(&txn, &crate::MetaEvent::SetVolumeSettings { settings })?;
        txn.commit()
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Ok(Some(settings))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_header_blocks_settings_event_and_checkpoint3_before_upgrade() {
        let temp = studiofs_test_support::workspace_target_tempdir("trash-legacy-fence-");
        let engine = RedbMetaEngine::open(temp.path().join("meta.redb")).unwrap();
        let mut format = FormatInfo::new(
            "legacy".into(),
            "legacy-test".into(),
            FormatInfoDataStore {
                endpoint: "http://127.0.0.1:9".into(),
                bucket: "test".into(),
                access_key: "test".into(),
                secret_key: "test".into(),
                region: "test".into(),
            },
            4,
        )
        .unwrap();
        format.format_version = 5;
        engine.set_format_info(&format).unwrap();
        assert!(matches!(
            engine.compare_and_set_trash_days(0, 7),
            Err(MetaError::NeedsMigration { found: 5 })
        ));
        assert!(engine.read_events_range(0, u64::MAX).unwrap().is_empty());
        assert!(matches!(
            engine.export_serving_checkpoint_bytes(),
            Err(MetaError::NeedsMigration { found: 5 })
        ));
        assert_eq!(engine.volume_settings().unwrap(), VolumeSettings::default());
        engine.init_root(0, 0).unwrap();
        let attr = engine
            .create_file(ROOT_INO, b"offline-accepted", 0, 0, 0o600)
            .unwrap();
        let journal = engine.read_events_range(0, u64::MAX).unwrap();
        let mut upgraded = format.clone();
        upgraded.format_version = 6;
        engine.upgrade_local_format5(&upgraded).unwrap();
        engine.upgrade_local_format5(&upgraded).unwrap();
        upgraded.format_version = crate::schema::CURRENT_FORMAT_VERSION;
        engine.upgrade_local_format6(&upgraded).unwrap();
        assert_eq!(engine.get_attr(attr.ino).unwrap(), attr);
        assert_eq!(engine.read_events_range(0, u64::MAX).unwrap(), journal);
        assert_eq!(
            engine.get_format_info().unwrap().format_version,
            upgraded.format_version
        );
        assert!(engine.export_serving_checkpoint_bytes().is_ok());
    }

    #[test]
    fn future_volume_settings_are_not_rewritten() {
        let temp = studiofs_test_support::workspace_target_tempdir("future-volume-settings-");
        let engine = RedbMetaEngine::open(temp.path().join("meta.redb")).unwrap();
        for bytes in [
            br#"{"revision":0,"trash":{"days":0,"last_positive_days":0},"future_policy":true}"#.as_slice(),
            br#"{"revision":0,"trash":{"days":0,"last_positive_days":0,"future_policy":true}}"#.as_slice(),
            br#"{"revision":0,"trash":{"days":0,"last_positive_days":0},"compression":{"mode":"future"}}"#.as_slice(),
        ] {
            let txn = engine.begin_write_txn().unwrap();
            txn.open_table(SETTINGS_TABLE)
                .unwrap()
                .insert(VOLUME_SETTINGS_KEY, bytes)
                .unwrap();
            txn.commit().unwrap();

            assert!(matches!(
                engine.compare_and_set_trash_days(0, 7),
                Err(MetaError::UpgradeRequired {
                    reason: crate::UpgradeRequiredReason::VolumeSettingsUnknown
                })
            ));
            let txn = engine.begin_read_txn().unwrap();
            let table = txn.open_table(SETTINGS_TABLE).unwrap();
            assert_eq!(table.get(VOLUME_SETTINGS_KEY).unwrap().unwrap().value(), bytes);
            assert!(engine.read_events_range(0, u64::MAX).unwrap().is_empty());
        }
    }

    #[test]
    fn journal_failure_rolls_back_settings_cas() {
        let temp = studiofs_test_support::workspace_target_tempdir("trash-settings-rollback-");
        let engine = RedbMetaEngine::open(temp.path().join("meta.redb")).unwrap();
        engine
            .set_counter(crate::schema::counters::NEXT_EVENT_SEQ, u64::MAX)
            .unwrap();
        assert!(engine.compare_and_set_trash_days(0, 7).is_err());
        assert_eq!(engine.volume_settings().unwrap(), VolumeSettings::default());
    }

    #[test]
    fn settings_journal_replay_and_remote_checkpoint_roundtrip() {
        let temp = studiofs_test_support::workspace_target_tempdir("trash-settings-replay-");
        let source = RedbMetaEngine::open(temp.path().join("source.redb")).unwrap();
        let expected = source.compare_and_set_trash_days(0, 7).unwrap().unwrap();
        let events = source.read_events_range(0, u64::MAX).unwrap();
        assert_eq!(
            events,
            vec![crate::MetaEvent::SetVolumeSettings { settings: expected }]
        );
        let replica = RedbMetaEngine::open(temp.path().join("replica.redb")).unwrap();
        replica.apply_replica_events_to_base(&events).unwrap();
        replica.apply_replica_aux_state(&events).unwrap();
        replica.apply_replica_serving_state(&events).unwrap();
        replica
            .apply_replica_serving_state_for_pending_replay(&events)
            .unwrap();
        assert_eq!(replica.volume_settings().unwrap(), expected);
        let snapshot = replica.export_remote_snapshot().unwrap();
        let bootstrapped = RedbMetaEngine::open(temp.path().join("bootstrap.redb")).unwrap();
        bootstrapped.import_remote_snapshot(&snapshot).unwrap();
        assert_eq!(bootstrapped.volume_settings().unwrap(), expected);
    }

    #[test]
    fn base_only_replay_refreshes_cached_settings_without_overlay_or_reset() {
        let temp = studiofs_test_support::workspace_target_tempdir("quota-base-");
        let engine = RedbMetaEngine::open(temp.path().join("meta.redb")).unwrap();
        assert_eq!(engine.volume_settings().unwrap(), VolumeSettings::default());
        for (revision, limit) in [(1, 4096), (2, 512)] {
            let settings = VolumeSettings {
                revision,
                logical_quota_bytes: Some(limit),
                ..VolumeSettings::default()
            };
            engine
                .apply_replica_events_to_base(&[crate::MetaEvent::SetVolumeSettings { settings }])
                .unwrap();
            let before = READ_TXNS.get();
            assert_eq!(engine.volume_settings().unwrap(), settings);
            assert_eq!(engine.volume_settings().unwrap(), settings);
            assert_eq!(READ_TXNS.get() - before, 1);
        }
    }

    #[test]
    fn settings_read_error_survives_concurrent_repair() {
        let temp = studiofs_test_support::workspace_target_tempdir("quota-repair-");
        let engine = RedbMetaEngine::open(temp.path().join("meta.redb")).unwrap();
        let txn = engine.begin_write_txn().unwrap();
        txn.open_table(SETTINGS_TABLE)
            .unwrap()
            .insert(VOLUME_SETTINGS_KEY, b"{".as_slice())
            .unwrap();
        txn.commit().unwrap();
        AFTER_SETTINGS_READ.set(Some(|engine| {
            let txn = engine.begin_write_txn().unwrap();
            txn.open_table(SETTINGS_TABLE)
                .unwrap()
                .remove(VOLUME_SETTINGS_KEY)
                .unwrap();
            txn.invalidate(InvalidationIntent::Reset);
            txn.commit().unwrap();
        }));
        assert!(matches!(
            engine.volume_settings(),
            Err(MetaError::Serialization(_))
        ));
        assert_eq!(engine.volume_settings().unwrap(), VolumeSettings::default());
    }

    #[test]
    fn settings_readers_bypass_cache_during_commit_and_rollback() {
        let temp = studiofs_test_support::workspace_target_tempdir("quota-bypass-");
        let engine =
            std::sync::Arc::new(RedbMetaEngine::open(temp.path().join("meta.redb")).unwrap());
        let initial = engine
            .compare_and_set_logical_quota_bytes(0, Some(128))
            .unwrap()
            .unwrap();
        assert_eq!(engine.volume_settings().unwrap(), initial);
        for rollback in [true, false] {
            let reader = engine.clone();
            BEFORE_SETTINGS_COMMIT.set(Some(Box::new(move || {
                // Fail immediately instead of deadlocking if commit holds the mutex.
                assert!(reader.settings_cache.try_lock().is_ok());
                let before = READ_TXNS.get();
                for _ in 0..2 {
                    assert_eq!(reader.volume_settings().unwrap(), initial);
                }
                assert_eq!(READ_TXNS.get() - before, 2);
                if rollback {
                    return Err(MetaError::Storage("injected rollback".into()));
                }
                Ok(())
            })));
            let result = engine.compare_and_set_logical_quota_bytes(1, Some(256));
            let expected = if rollback {
                assert!(
                    result
                        .unwrap_err()
                        .to_string()
                        .contains("injected rollback")
                );
                Some(128)
            } else {
                result.unwrap().unwrap();
                Some(256)
            };
            let before = READ_TXNS.get();
            for _ in 0..2 {
                assert_eq!(
                    engine.volume_settings().unwrap().logical_quota_bytes,
                    expected
                );
            }
            assert_eq!(READ_TXNS.get() - before, 1);
        }
    }

    #[test]
    fn settings_cache_resumes_after_commit_unwinds() {
        let cache = Mutex::new(SettingsCache::default());
        let result = std::panic::catch_unwind(|| {
            let _commit = SettingsCommit::begin(&cache);
            panic!("injected unwind");
        });
        assert!(result.is_err());
        assert!(!cache.lock().unwrap().committing);
    }

    #[test]
    fn settings_fill_crossing_commit_reloads_the_new_limit() {
        let temp = studiofs_test_support::workspace_target_tempdir("quota-crossing-");
        let engine = RedbMetaEngine::open(temp.path().join("meta.redb")).unwrap();
        AFTER_SETTINGS_READ.set(Some(|engine| {
            engine
                .compare_and_set_logical_quota_bytes(0, Some(128))
                .unwrap()
                .unwrap();
        }));
        assert_eq!(
            engine.volume_settings().unwrap().logical_quota_bytes,
            Some(128)
        );
        assert_eq!(
            engine.volume_settings().unwrap().logical_quota_bytes,
            Some(128)
        );
    }

    #[test]
    fn hot_path_settings_cache_tracks_committed_limits_and_reset() {
        let temp = studiofs_test_support::workspace_target_tempdir("quota-cache-");
        let engine = RedbMetaEngine::open(temp.path().join("meta.redb")).unwrap();
        let check = |expected| {
            let before = READ_TXNS.get();
            for _ in 0..64 {
                assert_eq!(
                    engine.volume_settings().unwrap().logical_quota_bytes,
                    expected
                );
            }
            assert_eq!(READ_TXNS.get() - before, 1);
        };
        check(None);
        let mut settings = engine
            .compare_and_set_logical_quota_bytes(0, Some(4096))
            .unwrap()
            .unwrap();
        check(Some(4096));
        settings.revision += 1;
        settings.logical_quota_bytes = Some(512);
        engine
            .apply_replica_serving_state(&[crate::MetaEvent::SetVolumeSettings { settings }])
            .unwrap();
        check(Some(512));
        engine
            .compare_and_set_logical_quota_bytes(2, None)
            .unwrap()
            .unwrap();
        check(None);
        let txn = engine.begin_write_txn().unwrap();
        txn.invalidate(InvalidationIntent::Reset);
        txn.commit().unwrap();
        check(None);
    }

    #[test]
    fn logical_quota_settings_cas_roundtrips_and_rejects_stale_revision() {
        let temp = studiofs_test_support::workspace_target_tempdir("logical-quota-settings-");
        let engine = RedbMetaEngine::open(temp.path().join("meta.redb")).unwrap();
        let accepted = engine
            .compare_and_set_logical_quota_bytes(0, Some(4096))
            .unwrap()
            .unwrap();
        assert_eq!(accepted.logical_quota_bytes, Some(4096));
        assert_eq!(accepted.revision, 1);
        assert_eq!(
            engine.compare_and_set_logical_quota_bytes(0, None).unwrap(),
            None
        );
        let replay = engine.read_events_range(0, u64::MAX).unwrap();
        assert_eq!(
            replay,
            vec![crate::MetaEvent::SetVolumeSettings { settings: accepted }]
        );
        drop(engine);
        let reopened = RedbMetaEngine::open(temp.path().join("meta.redb")).unwrap();
        assert_eq!(reopened.volume_settings().unwrap(), accepted);
    }

    #[test]
    fn replay_rejects_equal_revision_conflict_and_ignores_stale_update() {
        let temp = studiofs_test_support::workspace_target_tempdir("trash-settings-conflict-");
        let engine = RedbMetaEngine::open(temp.path().join("meta.redb")).unwrap();
        let accepted = engine.compare_and_set_trash_days(0, 7).unwrap().unwrap();
        let mut conflict = accepted;
        conflict.trash.set_days(30);
        assert!(
            engine
                .apply_replica_serving_state(&[crate::MetaEvent::SetVolumeSettings {
                    settings: conflict
                }])
                .is_err()
        );
        engine
            .apply_replica_serving_state(&[crate::MetaEvent::SetVolumeSettings {
                settings: VolumeSettings::default(),
            }])
            .unwrap();
        assert_eq!(engine.volume_settings().unwrap(), accepted);
    }

    #[test]
    fn concurrent_storage_cas_has_one_winner() {
        let temp = studiofs_test_support::workspace_target_tempdir("trash-settings-race-");
        let engine = Arc::new(RedbMetaEngine::open(temp.path().join("meta.redb")).unwrap());
        let barrier = Arc::new(std::sync::Barrier::new(3));
        let threads: Vec<_> = [7, 30]
            .into_iter()
            .map(|days| {
                let engine = engine.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    engine.compare_and_set_trash_days(0, days).unwrap()
                })
            })
            .collect();
        barrier.wait();
        let results: Vec<_> = threads
            .into_iter()
            .map(|thread| thread.join().unwrap())
            .collect();
        assert_eq!(results.iter().filter(|result| result.is_some()).count(), 1);
        assert_eq!(
            engine.volume_settings().unwrap(),
            results.into_iter().flatten().next().unwrap()
        );
    }

    #[test]
    fn corrupted_policy_fails_storage_read_and_cas_without_replacement() {
        let temp = studiofs_test_support::workspace_target_tempdir("trash-settings-invalid-");
        let engine = RedbMetaEngine::open(temp.path().join("meta.redb")).unwrap();
        let bytes = br#"{"revision":1,"trash":{"days":7,"last_positive_days":1}}"#;
        let txn = engine.begin_write_txn().unwrap();
        txn.open_table(SETTINGS_TABLE)
            .unwrap()
            .insert(VOLUME_SETTINGS_KEY, bytes.as_slice())
            .unwrap();
        txn.commit().unwrap();
        assert!(matches!(
            engine.volume_settings(),
            Err(MetaError::Serialization(_))
        ));
        assert!(matches!(
            engine.compare_and_set_trash_days(1, 30),
            Err(MetaError::Serialization(_))
        ));
        let txn = engine.begin_read_txn().unwrap();
        assert_eq!(
            txn.open_table(SETTINGS_TABLE)
                .unwrap()
                .get(VOLUME_SETTINGS_KEY)
                .unwrap()
                .unwrap()
                .value(),
            bytes
        );
    }

    #[test]
    fn storage_cas_rejects_stale_revision_and_survives_reopen() {
        let temp = studiofs_test_support::workspace_target_tempdir("trash-settings-");
        let path = temp.path().join("meta.redb");
        let engine = RedbMetaEngine::open(&path).unwrap();
        assert_eq!(engine.volume_settings().unwrap(), VolumeSettings::default());
        let first = engine.compare_and_set_trash_days(0, 7).unwrap().unwrap();
        assert_eq!(first.revision, 1);
        assert!(engine.compare_and_set_trash_days(0, 1).unwrap().is_none());
        assert_eq!(engine.volume_settings().unwrap(), first);
        let disabled = engine.compare_and_set_trash_days(1, 0).unwrap().unwrap();
        drop(engine);
        let reopened = RedbMetaEngine::open(&path).unwrap();
        assert_eq!(reopened.volume_settings().unwrap(), disabled);
        assert_eq!(disabled.trash.existing_entry_days(), 7);
        assert!(!disabled.trash.enabled());
    }

    #[test]
    fn compression_settings_cas_replay_conflict_and_checkpoint_roundtrip() {
        use crate::trash::CompressionPolicy;

        let temp = studiofs_test_support::workspace_target_tempdir("compression-settings-");
        let source = RedbMetaEngine::open(temp.path().join("source.redb")).unwrap();
        assert_eq!(
            source.volume_settings().unwrap().compression,
            CompressionPolicy::off()
        );
        let zstd9 = CompressionPolicy::zstd(9).unwrap();
        let accepted = source
            .compare_and_set_compression(0, zstd9)
            .unwrap()
            .unwrap();
        assert_eq!(accepted.revision, 1);
        assert_eq!(accepted.compression, zstd9);
        assert_eq!(
            source
                .compare_and_set_compression(0, CompressionPolicy::off())
                .unwrap(),
            None
        );

        let events = source.read_events_range(0, u64::MAX).unwrap();
        assert_eq!(
            events,
            vec![crate::MetaEvent::SetVolumeSettings { settings: accepted }]
        );

        let replica = RedbMetaEngine::open(temp.path().join("replica.redb")).unwrap();
        replica.apply_replica_events_to_base(&events).unwrap();
        replica.apply_replica_serving_state(&events).unwrap();
        assert_eq!(replica.volume_settings().unwrap(), accepted);

        // Equal revision with different compression is rejected; older revision is ignored.
        let mut conflict = accepted;
        conflict.compression = CompressionPolicy::zstd_default();
        assert!(
            replica
                .apply_replica_serving_state(&[crate::MetaEvent::SetVolumeSettings {
                    settings: conflict,
                }])
                .is_err()
        );
        replica
            .apply_replica_serving_state(&[crate::MetaEvent::SetVolumeSettings {
                settings: VolumeSettings::default(),
            }])
            .unwrap();
        assert_eq!(replica.volume_settings().unwrap(), accepted);

        // Higher revision replaces compression.
        let mut higher = accepted;
        higher.revision = 2;
        higher.compression = CompressionPolicy::off();
        replica
            .apply_replica_serving_state(&[crate::MetaEvent::SetVolumeSettings {
                settings: higher,
            }])
            .unwrap();
        assert_eq!(replica.volume_settings().unwrap(), higher);

        // Remote snapshot exports base state, which keeps the replicated compression.
        let snapshot = replica.export_remote_snapshot().unwrap();
        let bootstrapped = RedbMetaEngine::open(temp.path().join("bootstrap.redb")).unwrap();
        bootstrapped.import_remote_snapshot(&snapshot).unwrap();
        assert_eq!(bootstrapped.volume_settings().unwrap(), accepted);
    }
}
