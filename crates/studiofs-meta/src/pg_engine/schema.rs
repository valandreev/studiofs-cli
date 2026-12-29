use crate::engine::MetaResult;

/// Opt-in snapshot extension for attachment-aware installations. Apply once
/// under the schema lock before supplying projections. Ordinary databases
/// need no expansion. Source cleanup removes the manifest with its checkpoint.
pub const SNAPSHOT_ROOTS_SQL: &str = r#"
ALTER TABLE snapshot_catalog
    ADD COLUMN root_revision bigint CHECK (root_revision >= 0),
    ADD COLUMN root_volume bytea CHECK (octet_length(root_volume) = 16),
    ADD COLUMN root_proof bytea CHECK (octet_length(root_proof) = 32),
    ADD COLUMN root_request bytea CHECK (octet_length(root_request) = 16),
    ADD CONSTRAINT snapshot_root_pin CHECK (
        (root_revision IS NULL AND root_volume IS NULL AND root_proof IS NULL AND root_request IS NULL)
        OR (root_revision IS NOT NULL AND root_volume IS NOT NULL AND root_proof IS NOT NULL)
    );
CREATE UNIQUE INDEX snapshot_root_request ON snapshot_catalog(vol,root_request)
    WHERE root_request IS NOT NULL;
ALTER TABLE snapshot_source_checkpoints
    ADD COLUMN root_manifest bytea CHECK (octet_length(root_manifest) BETWEEN 1 AND 4194304);
CREATE FUNCTION studiofs_snapshot_roots_immutable() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'immutable snapshot roots';
END $$;
CREATE TRIGGER snapshot_root_pin_immutable
    BEFORE UPDATE OF root_revision,root_volume,root_proof,root_request ON snapshot_catalog
    FOR EACH ROW EXECUTE FUNCTION studiofs_snapshot_roots_immutable();
CREATE TRIGGER snapshot_root_manifest_immutable
    BEFORE UPDATE OF root_manifest ON snapshot_source_checkpoints
    FOR EACH ROW EXECUTE FUNCTION studiofs_snapshot_roots_immutable();
"#;

/// Returns the canonical fresh-install PostgreSQL DDL for StudioFS.
///
/// This is the single schema definition used by initialization, dump/load, and
/// PostgreSQL integration fixtures. Snapshot v2 is PostgreSQL-authoritative:
/// the catalog, durable creation queue, creation leases, daily policy, source
/// checkpoints, and artifacts are all represented by scalar rows. The legacy
/// thick snapshot table is intentionally not created.
///
/// The returned SQL creates objects if absent and does not copy or migrate v1
/// snapshot rows. It is frozen as `core` migration 1; add a new
/// migration in `pg_engine::migrations` instead of editing it.
pub const fn studiofs_pg_schema_sql() -> &'static str {
    r#"
        CREATE TABLE IF NOT EXISTS volumes (
            vol BIGSERIAL PRIMARY KEY,
            name TEXT NOT NULL,
            uuid TEXT NOT NULL UNIQUE,
            block_size INTEGER NOT NULL,
            encryption_enabled BOOLEAN NOT NULL DEFAULT TRUE,
            encryption_format_version SMALLINT NOT NULL DEFAULT 1,
            active_crypto_key_id INTEGER NOT NULL DEFAULT 1,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now()
        );

        ALTER TABLE volumes
            ADD COLUMN IF NOT EXISTS encryption_enabled BOOLEAN NOT NULL DEFAULT TRUE;
        ALTER TABLE volumes
            ADD COLUMN IF NOT EXISTS encryption_format_version SMALLINT NOT NULL DEFAULT 1;
        ALTER TABLE volumes
            ADD COLUMN IF NOT EXISTS active_crypto_key_id INTEGER NOT NULL DEFAULT 1;

        CREATE TABLE IF NOT EXISTS volume_crypto_keys (
            vol BIGINT NOT NULL REFERENCES volumes(vol) ON DELETE CASCADE,
            key_id INTEGER NOT NULL,
            algorithm TEXT NOT NULL,
            key_material BYTEA NOT NULL,
            state TEXT NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            PRIMARY KEY (vol, key_id)
        );

        CREATE TABLE IF NOT EXISTS counters (
            vol BIGINT NOT NULL REFERENCES volumes(vol) ON DELETE CASCADE,
            name TEXT NOT NULL,
            value BIGINT NOT NULL,
            PRIMARY KEY (vol, name)
        );

        CREATE TABLE IF NOT EXISTS event_log (
            vol BIGINT NOT NULL REFERENCES volumes(vol) ON DELETE CASCADE,
            seq_id BIGSERIAL PRIMARY KEY,
            batch_version BIGINT NOT NULL,
            event_type TEXT NOT NULL,
            event_payload BYTEA NOT NULL,
            client_id TEXT,
            client_timestamp BIGINT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now()
        );

        ALTER TABLE event_log
            ADD COLUMN IF NOT EXISTS batch_version BIGINT;
        UPDATE event_log
            SET batch_version = 0
            WHERE batch_version IS NULL;
        ALTER TABLE event_log
            ALTER COLUMN batch_version SET NOT NULL;

        CREATE TABLE IF NOT EXISTS metadata_state (
            vol BIGINT PRIMARY KEY REFERENCES volumes(vol) ON DELETE CASCADE,
            metadata_format_version SMALLINT NOT NULL,
            version BIGINT NOT NULL,
            checkpoint_version BIGINT NOT NULL DEFAULT 0,
            total_event_payload_bytes BIGINT NOT NULL DEFAULT 0
                CHECK (total_event_payload_bytes >= 0),
            checkpoint_total_event_bytes BIGINT NOT NULL DEFAULT 0
                CHECK (
                    checkpoint_total_event_bytes >= 0
                    AND checkpoint_total_event_bytes <= total_event_payload_bytes
                ),
            event_log_prune_floor BIGINT NOT NULL DEFAULT 0
                CHECK (event_log_prune_floor >= 0),
            event_log_pruned_rows BIGINT NOT NULL DEFAULT 0
                CHECK (event_log_pruned_rows >= 0),
            snapshot BYTEA NOT NULL,
            checkpoint_sha256 BYTEA NOT NULL
                CHECK (octet_length(checkpoint_sha256) = 32),
            format_info BYTEA NOT NULL DEFAULT decode('', 'hex'),
            checkpoint_publication_state TEXT NOT NULL
                CHECK (checkpoint_publication_state IN ('pending', 'published')),
            checkpoint_generation BIGINT NOT NULL
                CHECK (checkpoint_generation >= 0),
            checkpoint_updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            CONSTRAINT metadata_state_checkpoint_version_valid
                CHECK (checkpoint_version >= 0 AND checkpoint_version <= version)
        );

        ALTER TABLE metadata_state
            ADD COLUMN IF NOT EXISTS metadata_format_version SMALLINT NOT NULL DEFAULT 0;
        ALTER TABLE metadata_state
            ADD COLUMN IF NOT EXISTS checkpoint_version BIGINT NOT NULL DEFAULT 0;
        ALTER TABLE metadata_state
            ADD COLUMN IF NOT EXISTS total_event_payload_bytes BIGINT NOT NULL DEFAULT 0
                CHECK (total_event_payload_bytes >= 0);
        ALTER TABLE metadata_state
            ADD COLUMN IF NOT EXISTS checkpoint_total_event_bytes BIGINT NOT NULL DEFAULT 0
                CHECK (
                    checkpoint_total_event_bytes >= 0
                    AND checkpoint_total_event_bytes <= total_event_payload_bytes
                );
        ALTER TABLE metadata_state
            ADD COLUMN IF NOT EXISTS event_log_prune_floor BIGINT NOT NULL DEFAULT 0
                CHECK (event_log_prune_floor >= 0);
        ALTER TABLE metadata_state
            ADD COLUMN IF NOT EXISTS event_log_pruned_rows BIGINT NOT NULL DEFAULT 0
                CHECK (event_log_pruned_rows >= 0);
        ALTER TABLE metadata_state
            ADD COLUMN IF NOT EXISTS checkpoint_sha256 BYTEA NOT NULL
                DEFAULT decode('0000000000000000000000000000000000000000000000000000000000000000', 'hex')
                CHECK (octet_length(checkpoint_sha256) = 32);
        ALTER TABLE metadata_state
            ADD COLUMN IF NOT EXISTS format_info BYTEA NOT NULL DEFAULT decode('', 'hex');
        ALTER TABLE metadata_state
            ADD COLUMN IF NOT EXISTS volume_settings BYTEA;
        ALTER TABLE metadata_state
            ADD COLUMN IF NOT EXISTS checkpoint_publication_state TEXT NOT NULL DEFAULT 'published'
                CHECK (checkpoint_publication_state IN ('pending', 'published'));
        ALTER TABLE metadata_state
            ADD COLUMN IF NOT EXISTS checkpoint_generation BIGINT NOT NULL DEFAULT 0
                CHECK (checkpoint_generation >= 0);
        ALTER TABLE metadata_state
            ADD COLUMN IF NOT EXISTS checkpoint_updated_at TIMESTAMPTZ;
        UPDATE metadata_state
            SET checkpoint_updated_at = 'epoch'::timestamptz
            WHERE checkpoint_updated_at IS NULL;
        ALTER TABLE metadata_state
            ALTER COLUMN checkpoint_updated_at SET DEFAULT now();
        ALTER TABLE metadata_state
            ALTER COLUMN checkpoint_updated_at SET NOT NULL;

        DO $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1
                FROM pg_constraint
                WHERE conrelid = 'metadata_state'::regclass
                  AND conname = 'metadata_state_checkpoint_version_valid'
            ) THEN
                ALTER TABLE metadata_state
                    ADD CONSTRAINT metadata_state_checkpoint_version_valid
                    CHECK (checkpoint_version >= 0 AND checkpoint_version <= version);
            END IF;
        END
        $$;

        CREATE TABLE IF NOT EXISTS bootstrap_checkpoint_leases (
            vol BIGINT PRIMARY KEY REFERENCES volumes(vol) ON DELETE CASCADE,
            owner TEXT NOT NULL,
            lease_expires_at TIMESTAMPTZ NOT NULL,
            fencing_token BIGINT NOT NULL CHECK (fencing_token >= 0),
            acquired_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            renewed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
        );

        CREATE TABLE IF NOT EXISTS acl_rules (
            vol BIGINT NOT NULL REFERENCES volumes(vol) ON DELETE CASCADE,
            ino BIGINT NOT NULL,
            principal TEXT NOT NULL,
            access_level SMALLINT NOT NULL,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            PRIMARY KEY (vol, ino, principal)
        );

        CREATE TABLE IF NOT EXISTS trash_entry_authority (
            vol BIGINT NOT NULL REFERENCES volumes(vol) ON DELETE CASCADE,
            receipt BIGINT NOT NULL CHECK (receipt > 1),
            record BYTEA NOT NULL,
            PRIMARY KEY (vol, receipt)
        );

        CREATE TABLE IF NOT EXISTS trash_publication_receipts (
            vol BIGINT NOT NULL REFERENCES volumes(vol) ON DELETE CASCADE,
            digest BYTEA NOT NULL CHECK (octet_length(digest) = 32),
            version BIGINT NOT NULL CHECK (version >= 0),
            PRIMARY KEY (vol, digest)
        );

        CREATE TABLE IF NOT EXISTS file_lock_leases (
            vol BIGINT NOT NULL REFERENCES volumes(vol) ON DELETE CASCADE,
            ino BIGINT NOT NULL,
            kind SMALLINT NOT NULL,
            exclusive_owner TEXT,
            shared_owners TEXT[] NOT NULL DEFAULT '{}',
            lease_expires_at_unix_ms BIGINT NOT NULL,
            generation BIGINT NOT NULL DEFAULT 1,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            PRIMARY KEY (vol, ino)
        );

        CREATE TABLE IF NOT EXISTS snapshot_catalog (
            vol BIGINT NOT NULL REFERENCES volumes(vol) ON DELETE CASCADE,
            id TEXT NOT NULL,
            origin TEXT NOT NULL CHECK (origin IN ('manual', 'automatic')),
            cut_version BIGINT NOT NULL CHECK (cut_version >= 0),
            captured_at TIMESTAMPTZ NOT NULL,
            lifecycle TEXT NOT NULL CHECK (
                lifecycle IN ('creating', 'ready', 'failed', 'deleting', 'deleted')
            ),
            retention_seconds BIGINT,
            ready_at TIMESTAMPTZ,
            expires_at TIMESTAMPTZ,
            failure_code TEXT,
            failure_message TEXT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            CONSTRAINT snapshot_catalog_retention_bounds_check
                CHECK (retention_seconds IS NULL OR retention_seconds BETWEEN 1 AND 4294967295),
            PRIMARY KEY (vol, id)
        );

        DO $$
        DECLARE
            legacy_constraint_name TEXT;
        BEGIN
            IF NOT EXISTS (
                SELECT 1
                FROM pg_constraint
                WHERE conrelid = 'snapshot_catalog'::regclass
                  AND conname = 'snapshot_catalog_automatic_retention_check'
            ) THEN
                ALTER TABLE snapshot_catalog
                    ADD CONSTRAINT snapshot_catalog_automatic_retention_check
                    CHECK (origin = 'manual' OR retention_seconds IS NOT NULL);
            END IF;
            FOR legacy_constraint_name IN
                SELECT conname
                FROM pg_constraint
                WHERE conrelid = 'snapshot_catalog'::regclass
                  AND contype = 'c'
                  AND conname NOT IN (
                      'snapshot_catalog_automatic_retention_check',
                      'snapshot_catalog_retention_bounds_check'
                  )
                  AND pg_get_constraintdef(oid) LIKE '%retention_seconds%'
            LOOP
                IF EXISTS (
                    SELECT 1
                    FROM pg_constraint
                    WHERE conrelid = 'snapshot_catalog'::regclass
                      AND conname = 'snapshot_catalog_retention_bounds_check'
                ) THEN
                    EXECUTE format(
                        'ALTER TABLE snapshot_catalog DROP CONSTRAINT %I',
                        legacy_constraint_name
                    );
                ELSE
                    EXECUTE format(
                        'ALTER TABLE snapshot_catalog RENAME CONSTRAINT %I TO snapshot_catalog_retention_bounds_check',
                        legacy_constraint_name
                    );
                END IF;
            END LOOP;

            IF NOT EXISTS (
                SELECT 1
                FROM pg_constraint
                WHERE conrelid = 'snapshot_catalog'::regclass
                  AND conname = 'snapshot_catalog_retention_bounds_check'
            ) THEN
                ALTER TABLE snapshot_catalog
                    ADD CONSTRAINT snapshot_catalog_retention_bounds_check
                    CHECK (retention_seconds IS NULL OR retention_seconds BETWEEN 1 AND 4294967295);
            END IF;
        END
        $$;

        CREATE TABLE IF NOT EXISTS snapshot_creation_jobs (
            vol BIGINT NOT NULL,
            snapshot_id TEXT NOT NULL,
            state TEXT NOT NULL CHECK (
                state IN ('queued', 'running', 'retry_wait', 'completed', 'failed')
            ),
            retry_count INTEGER NOT NULL DEFAULT 0 CHECK (retry_count >= 0),
            next_retry_at TIMESTAMPTZ,
            failure_code TEXT,
            failure_message TEXT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            PRIMARY KEY (vol, snapshot_id),
            FOREIGN KEY (vol, snapshot_id)
                REFERENCES snapshot_catalog(vol, id) ON DELETE CASCADE
        );

        CREATE TABLE IF NOT EXISTS snapshot_creation_leases (
            vol BIGINT NOT NULL,
            snapshot_id TEXT NOT NULL,
            owner TEXT NOT NULL,
            lease_expires_at TIMESTAMPTZ NOT NULL,
            fencing_token BIGINT NOT NULL DEFAULT 1,
            acquired_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            renewed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            PRIMARY KEY (vol, snapshot_id),
            FOREIGN KEY (vol, snapshot_id)
                REFERENCES snapshot_creation_jobs(vol, snapshot_id) ON DELETE CASCADE
        );

        CREATE TABLE IF NOT EXISTS snapshot_cleanup_leases (
            vol BIGINT NOT NULL,
            snapshot_id TEXT NOT NULL,
            owner TEXT NOT NULL,
            lease_expires_at TIMESTAMPTZ NOT NULL,
            fencing_token BIGINT NOT NULL DEFAULT 1,
            acquired_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            renewed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            PRIMARY KEY (vol, snapshot_id),
            FOREIGN KEY (vol, snapshot_id)
                REFERENCES snapshot_catalog(vol, id) ON DELETE CASCADE
        );

        CREATE TABLE IF NOT EXISTS snapshot_source_checkpoints (
            vol BIGINT NOT NULL,
            snapshot_id TEXT NOT NULL,
            cut_version BIGINT NOT NULL CHECK (cut_version >= 0),
            checkpoint_version BIGINT NOT NULL CHECK (checkpoint_version >= 0),
            checkpoint_format_version SMALLINT NOT NULL,
            checkpoint_schema_version SMALLINT NOT NULL,
            checkpoint_bytes BYTEA NOT NULL,
            checkpoint_sha256 BYTEA NOT NULL CHECK (octet_length(checkpoint_sha256) = 32),
            event_start_seq BIGINT,
            event_end_seq BIGINT,
            event_start_version BIGINT,
            event_end_version BIGINT,
            event_row_count BIGINT NOT NULL DEFAULT 0 CHECK (event_row_count >= 0),
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            PRIMARY KEY (vol, snapshot_id),
            FOREIGN KEY (vol, snapshot_id)
                REFERENCES snapshot_catalog(vol, id)
        );

        ALTER TABLE snapshot_source_checkpoints
            ADD COLUMN IF NOT EXISTS event_start_version BIGINT;
        ALTER TABLE snapshot_source_checkpoints
            ADD COLUMN IF NOT EXISTS event_end_version BIGINT;
        ALTER TABLE snapshot_source_checkpoints
            ADD COLUMN IF NOT EXISTS event_row_count BIGINT NOT NULL DEFAULT 0;

        DO $$
        DECLARE
            constraint_name TEXT;
        BEGIN
            FOR constraint_name IN
                SELECT pg_constraint.conname
                FROM pg_constraint
                WHERE pg_constraint.conrelid = 'snapshot_source_checkpoints'::regclass
                  AND pg_constraint.confrelid = 'snapshot_catalog'::regclass
                  AND pg_constraint.contype = 'f'
                  AND pg_constraint.conname <> 'snapshot_source_checkpoints_catalog_fk'
            LOOP
                EXECUTE format(
                    'ALTER TABLE snapshot_source_checkpoints DROP CONSTRAINT %I',
                    constraint_name
                );
            END LOOP;
            IF NOT EXISTS (
                SELECT 1
                FROM pg_constraint
                WHERE conrelid = 'snapshot_source_checkpoints'::regclass
                  AND conname = 'snapshot_source_checkpoints_catalog_fk'
            ) THEN
                ALTER TABLE snapshot_source_checkpoints
                    ADD CONSTRAINT snapshot_source_checkpoints_catalog_fk
                    FOREIGN KEY (vol, snapshot_id)
                    REFERENCES snapshot_catalog(vol, id);
            END IF;
        END
        $$;

        CREATE OR REPLACE FUNCTION studiofs_reject_snapshot_source_event_prune()
        RETURNS trigger
        LANGUAGE plpgsql
        AS $$
        BEGIN
            IF TG_OP = 'TRUNCATE' THEN
                IF EXISTS (
                    SELECT 1
                    FROM snapshot_source_checkpoints AS s
                    INNER JOIN snapshot_catalog AS c
                        ON c.vol = s.vol AND c.id = s.snapshot_id
                    WHERE c.lifecycle <> 'deleted'
                      AND s.event_row_count > 0
                ) THEN
                    RAISE EXCEPTION 'event rows are retained by a snapshot'
                        USING ERRCODE = 'restrict_violation';
                END IF;
                RETURN NULL;
            END IF;
            IF EXISTS (
                SELECT 1
                FROM snapshot_source_checkpoints AS s
                INNER JOIN snapshot_catalog AS c
                    ON c.vol = s.vol AND c.id = s.snapshot_id
                WHERE c.lifecycle <> 'deleted'
                  AND s.vol = OLD.vol
                  AND s.event_row_count > 0
                  AND s.event_start_seq IS NOT NULL
                  AND s.event_end_seq IS NOT NULL
                  AND OLD.seq_id BETWEEN s.event_start_seq AND s.event_end_seq
                  AND OLD.batch_version > s.checkpoint_version
                  AND OLD.batch_version <= s.cut_version
            ) THEN
                RAISE EXCEPTION 'event row is retained by a snapshot'
                    USING ERRCODE = 'restrict_violation';
            END IF;
            RETURN OLD;
        END
        $$;

        DROP TRIGGER IF EXISTS studiofs_snapshot_source_event_prune_guard ON event_log;
        CREATE TRIGGER studiofs_snapshot_source_event_prune_guard
            BEFORE DELETE ON event_log
            FOR EACH ROW
            EXECUTE FUNCTION studiofs_reject_snapshot_source_event_prune();
        DROP TRIGGER IF EXISTS studiofs_snapshot_source_event_truncate_guard ON event_log;
        CREATE TRIGGER studiofs_snapshot_source_event_truncate_guard
            BEFORE TRUNCATE ON event_log
            FOR EACH STATEMENT
            EXECUTE FUNCTION studiofs_reject_snapshot_source_event_prune();

        CREATE OR REPLACE FUNCTION studiofs_reject_snapshot_source_prune()
        RETURNS trigger
        LANGUAGE plpgsql
        AS $$
        BEGIN
            IF TG_OP = 'TRUNCATE' THEN
                IF EXISTS (
                    SELECT 1
                    FROM snapshot_source_checkpoints AS s
                    INNER JOIN snapshot_catalog AS c
                        ON c.vol = s.vol AND c.id = s.snapshot_id
                    WHERE c.lifecycle = 'creating'
                       OR EXISTS (
                           SELECT 1
                           FROM snapshot_creation_leases AS l
                           WHERE l.vol = s.vol
                             AND l.snapshot_id = s.snapshot_id
                             AND l.owner <> ''
                             AND l.lease_expires_at > clock_timestamp()
                       )
                       OR EXISTS (
                           SELECT 1
                           FROM snapshot_mount_leases AS l
                           WHERE l.vol = s.vol
                             AND l.snapshot_id = s.snapshot_id
                             AND l.released_at IS NULL
                             AND l.lease_expires_at > clock_timestamp()
                       )
                ) THEN
                    RAISE EXCEPTION 'snapshot sources are still referenced'
                        USING ERRCODE = 'restrict_violation';
                END IF;
                RETURN NULL;
            END IF;
            IF EXISTS (
                SELECT 1
                FROM snapshot_catalog AS c
                WHERE c.vol = OLD.vol
                  AND c.id = OLD.snapshot_id
                  AND (
                      c.lifecycle = 'creating'
                      OR EXISTS (
                          SELECT 1
                          FROM snapshot_creation_leases AS l
                          WHERE l.vol = OLD.vol
                            AND l.snapshot_id = OLD.snapshot_id
                            AND l.owner <> ''
                            AND l.lease_expires_at > clock_timestamp()
                      )
                      OR EXISTS (
                          SELECT 1
                          FROM snapshot_mount_leases AS l
                          WHERE l.vol = OLD.vol
                            AND l.snapshot_id = OLD.snapshot_id
                            AND l.released_at IS NULL
                            AND l.lease_expires_at > clock_timestamp()
                      )
                  )
            ) THEN
                RAISE EXCEPTION 'snapshot source is still referenced'
                    USING ERRCODE = 'restrict_violation';
            END IF;
            RETURN OLD;
        END
        $$;

        DROP TRIGGER IF EXISTS studiofs_snapshot_source_prune_guard
            ON snapshot_source_checkpoints;
        CREATE TRIGGER studiofs_snapshot_source_prune_guard
            BEFORE DELETE ON snapshot_source_checkpoints
            FOR EACH ROW
            EXECUTE FUNCTION studiofs_reject_snapshot_source_prune();
        DROP TRIGGER IF EXISTS studiofs_snapshot_source_truncate_guard
            ON snapshot_source_checkpoints;
        CREATE TRIGGER studiofs_snapshot_source_truncate_guard
            BEFORE TRUNCATE ON snapshot_source_checkpoints
            FOR EACH STATEMENT
            EXECUTE FUNCTION studiofs_reject_snapshot_source_prune();

        CREATE TABLE IF NOT EXISTS snapshot_current_references (
            vol BIGINT NOT NULL REFERENCES volumes(vol) ON DELETE CASCADE,
            ino BIGINT NOT NULL,
            object_id BIGINT NOT NULL CHECK (object_id >= 0),
            PRIMARY KEY (vol, ino, object_id)
        );

        CREATE TABLE IF NOT EXISTS snapshot_object_reachability (
            vol BIGINT NOT NULL REFERENCES volumes(vol) ON DELETE CASCADE,
            object_id BIGINT NOT NULL CHECK (object_id >= 0),
            start_version BIGINT NOT NULL CHECK (start_version >= 0),
            end_version BIGINT,
            CHECK (end_version IS NULL OR end_version > start_version),
            PRIMARY KEY (vol, object_id, start_version)
        );

        CREATE UNIQUE INDEX IF NOT EXISTS idx_snapshot_object_reachability_open
            ON snapshot_object_reachability(vol, object_id)
            WHERE end_version IS NULL;

        CREATE TABLE IF NOT EXISTS snapshot_reachability_batches (
            vol BIGINT NOT NULL REFERENCES volumes(vol) ON DELETE CASCADE,
            batch_version BIGINT NOT NULL CHECK (batch_version >= 0),
            applied_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            PRIMARY KEY (vol, batch_version)
        );

        CREATE TABLE IF NOT EXISTS snapshot_reachability_bootstrap (
            vol BIGINT PRIMARY KEY REFERENCES volumes(vol) ON DELETE CASCADE,
            initialized_version BIGINT NOT NULL CHECK (initialized_version >= 0),
            initialized_at TIMESTAMPTZ NOT NULL DEFAULT now()
        );

        CREATE TABLE IF NOT EXISTS snapshot_payload_upload_objects (
            vol BIGINT NOT NULL REFERENCES volumes(vol) ON DELETE CASCADE,
            object_id BIGINT NOT NULL CHECK (object_id >= 0),
            state TEXT NOT NULL CHECK (
                state IN ('uploading', 'uploaded', 'published', 'delete_pending', 'retry_wait', 'deleted')
            ),
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            reconcile_owner TEXT,
            reconcile_lease_expires_at TIMESTAMPTZ,
            reconcile_fence BIGINT NOT NULL DEFAULT 0 CHECK (reconcile_fence >= 0),
            next_retry_at TIMESTAMPTZ,
            publish_batch_version BIGINT,
            closed_at TIMESTAMPTZ,
            last_error TEXT,
            PRIMARY KEY (vol, object_id)
        );

        CREATE TABLE IF NOT EXISTS snapshot_payload_gc_candidates (
            vol BIGINT NOT NULL REFERENCES volumes(vol) ON DELETE CASCADE,
            object_id BIGINT NOT NULL CHECK (object_id >= 0),
            eligible_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            next_attempt_at TIMESTAMPTZ,
            last_error TEXT,
            acknowledged_at TIMESTAMPTZ,
            PRIMARY KEY (vol, object_id)
        );
        CREATE OR REPLACE FUNCTION studiofs_fence_legacy_deletion_claim()
        RETURNS TRIGGER LANGUAGE plpgsql AS $$
        BEGIN
            IF NEW.state = 'delete_pending' AND NEW.reconcile_owner IS NOT NULL
               AND (TG_OP = 'INSERT' OR NEW.reconcile_fence IS DISTINCT FROM OLD.reconcile_fence)
               AND EXISTS (SELECT 1 FROM metadata_state WHERE vol = NEW.vol AND metadata_format_version >= 6)
               AND current_setting('studiofs.deletion_format', true) IS DISTINCT FROM '6'
            THEN
                RAISE EXCEPTION 'deletion claim requires metadata format 6 capability';
            END IF;
            RETURN NEW;
        END $$;
        DROP TRIGGER IF EXISTS studiofs_legacy_deletion_claim_fence ON snapshot_payload_upload_objects;
        CREATE TRIGGER studiofs_legacy_deletion_claim_fence
            BEFORE INSERT OR UPDATE ON snapshot_payload_upload_objects
            FOR EACH ROW EXECUTE FUNCTION studiofs_fence_legacy_deletion_claim();

        CREATE TABLE IF NOT EXISTS snapshot_payload_sweep_checkpoints (
            vol BIGINT PRIMARY KEY REFERENCES volumes(vol) ON DELETE CASCADE,
            schema_version SMALLINT NOT NULL,
            volume_uuid TEXT NOT NULL,
            endpoint TEXT NOT NULL,
            bucket TEXT NOT NULL,
            data_prefix TEXT NOT NULL,
            listing_strategy TEXT NOT NULL,
            after_key TEXT,
            pending_object_id BIGINT,
            pending_key TEXT,
            next_prefix TEXT NOT NULL DEFAULT '0'
        );

        -- Per payload namespace: the owning client never registers or publishes a
        -- new object ID whose counter is below acked_through, so fence rows there
        -- are redundant and the CLI Janitor may prune them.
        CREATE TABLE IF NOT EXISTS snapshot_payload_upload_watermarks (
            vol BIGINT NOT NULL REFERENCES volumes(vol) ON DELETE CASCADE,
            payload_namespace INTEGER NOT NULL CHECK (payload_namespace > 0),
            acked_through BIGINT NOT NULL CHECK (acked_through >= 0 AND acked_through <= 549755813888),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            PRIMARY KEY (vol, payload_namespace)
        );

        -- Lowering or deleting a watermark would unfence IDs whose fence rows were
        -- pruned; only the volume's own cascade delete may remove one.
        CREATE OR REPLACE FUNCTION studiofs_reject_payload_watermark_regression()
        RETURNS trigger
        LANGUAGE plpgsql
        AS $$
        BEGIN
            IF TG_OP = 'DELETE' THEN
                IF EXISTS (SELECT 1 FROM volumes WHERE vol = OLD.vol) THEN
                    RAISE EXCEPTION 'payload upload watermark cannot be deleted'
                        USING ERRCODE = 'restrict_violation';
                END IF;
                RETURN OLD;
            END IF;
            IF NEW.vol <> OLD.vol
                OR NEW.payload_namespace <> OLD.payload_namespace
                OR NEW.acked_through < OLD.acked_through THEN
                RAISE EXCEPTION 'payload upload watermark cannot move backwards'
                    USING ERRCODE = 'restrict_violation';
            END IF;
            RETURN NEW;
        END
        $$;

        -- Created only when missing, so a schema ensure does not re-take the table
        -- lock that DROP/CREATE TRIGGER needs; a concurrent first ensure may win.
        DO $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1 FROM pg_trigger
                WHERE tgname = 'studiofs_payload_watermark_regression_guard'
                  AND tgrelid = 'snapshot_payload_upload_watermarks'::regclass
            ) THEN
                CREATE TRIGGER studiofs_payload_watermark_regression_guard
                    BEFORE UPDATE ON snapshot_payload_upload_watermarks
                    FOR EACH ROW
                    EXECUTE FUNCTION studiofs_reject_payload_watermark_regression();
            END IF;
            IF NOT EXISTS (
                SELECT 1 FROM pg_trigger
                WHERE tgname = 'studiofs_payload_watermark_delete_guard'
                  AND tgrelid = 'snapshot_payload_upload_watermarks'::regclass
            ) THEN
                CREATE TRIGGER studiofs_payload_watermark_delete_guard
                    BEFORE DELETE ON snapshot_payload_upload_watermarks
                    FOR EACH ROW
                    EXECUTE FUNCTION studiofs_reject_payload_watermark_regression();
            END IF;
        EXCEPTION WHEN duplicate_object THEN
            NULL;
        END
        $$;

        CREATE TABLE IF NOT EXISTS snapshot_payload_upload_fragments (
            vol BIGINT NOT NULL,
            object_id BIGINT NOT NULL,
            fragment_index INTEGER NOT NULL CHECK (fragment_index >= 0),
            object_key TEXT NOT NULL,
            expected_byte_length BIGINT NOT NULL CHECK (expected_byte_length >= 0),
            expected_sha256 BYTEA NOT NULL CHECK (octet_length(expected_sha256) = 32),
            uploaded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            confirmed_at TIMESTAMPTZ,
            confirmation_state TEXT NOT NULL CHECK (confirmation_state IN ('pending', 'confirmed')),
            last_error TEXT,
            PRIMARY KEY (vol, object_id, fragment_index),
            FOREIGN KEY (vol, object_id)
                REFERENCES snapshot_payload_upload_objects(vol, object_id) ON DELETE CASCADE
        );

        CREATE TABLE IF NOT EXISTS snapshot_payload_reconcile_cursors (
            vol BIGINT PRIMARY KEY REFERENCES volumes(vol) ON DELETE CASCADE,
            object_id BIGINT NOT NULL DEFAULT 0 CHECK (object_id >= 0),
            fragment_index INTEGER NOT NULL DEFAULT 0 CHECK (fragment_index >= 0),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
        );

        CREATE TABLE IF NOT EXISTS snapshot_artifacts (
            vol BIGINT NOT NULL,
            snapshot_id TEXT NOT NULL,
            object_key TEXT NOT NULL,
            format_version SMALLINT NOT NULL,
            schema_version SMALLINT NOT NULL,
            sha256 BYTEA NOT NULL CHECK (octet_length(sha256) = 32),
            byte_length BIGINT NOT NULL CHECK (byte_length >= 0),
            verified_at TIMESTAMPTZ NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            PRIMARY KEY (vol, snapshot_id),
            FOREIGN KEY (vol, snapshot_id)
                REFERENCES snapshot_catalog(vol, id) ON DELETE CASCADE
        );

        CREATE TABLE IF NOT EXISTS snapshot_artifact_payload_proofs (
            vol BIGINT NOT NULL,
            snapshot_id TEXT NOT NULL,
            object_id BIGINT NOT NULL,
            byte_offset BIGINT NOT NULL CHECK (byte_offset >= 0),
            byte_length BIGINT NOT NULL CHECK (byte_length >= 0),
            sha256 BYTEA NOT NULL CHECK (octet_length(sha256) = 32),
            verified_at TIMESTAMPTZ NOT NULL,
            PRIMARY KEY (vol, snapshot_id, object_id, byte_offset),
            FOREIGN KEY (vol, snapshot_id)
                REFERENCES snapshot_catalog(vol, id) ON DELETE CASCADE
        );

        DO $$
        BEGIN
            IF EXISTS (
                SELECT 1
                FROM information_schema.columns
                WHERE table_schema = current_schema()
                  AND table_name = 'snapshot_artifact_payload_proofs'
                  AND column_name = 'offset'
            ) AND NOT EXISTS (
                SELECT 1
                FROM information_schema.columns
                WHERE table_schema = current_schema()
                  AND table_name = 'snapshot_artifact_payload_proofs'
                  AND column_name = 'byte_offset'
            ) THEN
                ALTER TABLE snapshot_artifact_payload_proofs
                    RENAME COLUMN "offset" TO byte_offset;
            END IF;
            IF EXISTS (
                SELECT 1
                FROM information_schema.columns
                WHERE table_schema = current_schema()
                  AND table_name = 'snapshot_artifact_payload_proofs'
                  AND column_name = 'length'
            ) AND NOT EXISTS (
                SELECT 1
                FROM information_schema.columns
                WHERE table_schema = current_schema()
                  AND table_name = 'snapshot_artifact_payload_proofs'
                  AND column_name = 'byte_length'
            ) THEN
                ALTER TABLE snapshot_artifact_payload_proofs
                    RENAME COLUMN "length" TO byte_length;
            END IF;
        END
        $$;

        ALTER TABLE snapshot_artifact_payload_proofs
            ADD COLUMN IF NOT EXISTS byte_offset BIGINT;
        UPDATE snapshot_artifact_payload_proofs
            SET byte_offset = 0
            WHERE byte_offset IS NULL;
        ALTER TABLE snapshot_artifact_payload_proofs
            ALTER COLUMN byte_offset SET NOT NULL;

        DO $$
        DECLARE
            primary_key_name TEXT;
        BEGIN
            SELECT tc.constraint_name
            INTO primary_key_name
            FROM information_schema.table_constraints AS tc
            WHERE tc.table_schema = current_schema()
              AND tc.table_name = 'snapshot_artifact_payload_proofs'
              AND tc.constraint_type = 'PRIMARY KEY'
              AND NOT EXISTS (
                  SELECT 1
                  FROM information_schema.key_column_usage
                  WHERE table_schema = current_schema()
                    AND table_name = 'snapshot_artifact_payload_proofs'
                    AND constraint_name = tc.constraint_name
                    AND column_name = 'byte_offset'
              );
            IF primary_key_name IS NOT NULL THEN
                EXECUTE format(
                    'ALTER TABLE snapshot_artifact_payload_proofs DROP CONSTRAINT %I',
                    primary_key_name
                );
                ALTER TABLE snapshot_artifact_payload_proofs
                    ADD CONSTRAINT snapshot_artifact_payload_proofs_pkey
                    PRIMARY KEY (vol, snapshot_id, object_id, byte_offset);
            END IF;
        END
        $$;

        CREATE TABLE IF NOT EXISTS snapshot_artifact_attempts (
            vol BIGINT NOT NULL,
            snapshot_id TEXT NOT NULL,
            attempt BIGINT NOT NULL CHECK (attempt > 0),
            object_key TEXT NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            completed_at TIMESTAMPTZ,
            PRIMARY KEY (vol, snapshot_id, attempt),
            FOREIGN KEY (vol, snapshot_id)
                REFERENCES snapshot_catalog(vol, id) ON DELETE CASCADE
        );

        CREATE TABLE IF NOT EXISTS snapshot_mount_leases (
            lease_id BIGSERIAL PRIMARY KEY,
            vol BIGINT NOT NULL,
            snapshot_id TEXT NOT NULL,
            owner TEXT NOT NULL,
            cache_volume_uuid TEXT NOT NULL,
            cache_sha256 BYTEA NOT NULL,
            lease_expires_at TIMESTAMPTZ NOT NULL,
            heartbeat_at TIMESTAMPTZ NOT NULL,
            fencing_token BIGINT NOT NULL DEFAULT 1,
            released_at TIMESTAMPTZ,
            FOREIGN KEY (vol, snapshot_id)
                REFERENCES snapshot_catalog(vol, id) ON DELETE CASCADE
        );

        CREATE TABLE IF NOT EXISTS snapshot_policies (
            vol BIGINT PRIMARY KEY REFERENCES volumes(vol) ON DELETE CASCADE,
            generation BIGINT NOT NULL CHECK (generation > 0),
            daily_at TIME NOT NULL,
            timezone TEXT NOT NULL DEFAULT 'UTC',
            retention_seconds BIGINT NOT NULL CHECK (retention_seconds > 0),
            latest_completed_slot TIMESTAMPTZ,
            enabled BOOLEAN NOT NULL DEFAULT TRUE,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
        );

        ALTER TABLE snapshot_policies
            ADD COLUMN IF NOT EXISTS latest_completed_slot TIMESTAMPTZ;

        CREATE TABLE IF NOT EXISTS snapshot_policy_slots (
            vol BIGINT NOT NULL REFERENCES volumes(vol) ON DELETE CASCADE,
            generation BIGINT NOT NULL CHECK (generation > 0),
            local_date DATE NOT NULL,
            daily_at TIME NOT NULL,
            slot_kind TEXT NOT NULL CHECK (slot_kind IN ('due', 'skipped_dst_gap')),
            due_at TIMESTAMPTZ,
            snapshot_id TEXT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            PRIMARY KEY (vol, generation, local_date, daily_at),
            FOREIGN KEY (vol, snapshot_id)
                REFERENCES snapshot_catalog(vol, id) ON DELETE CASCADE,
            CHECK (
                (slot_kind = 'due' AND due_at IS NOT NULL)
                OR (slot_kind = 'skipped_dst_gap' AND due_at IS NULL AND snapshot_id IS NULL)
            )
        );

        CREATE TABLE IF NOT EXISTS snapshot_policy_evaluator_leases (
            vol BIGINT PRIMARY KEY REFERENCES volumes(vol) ON DELETE CASCADE,
            owner TEXT NOT NULL,
            lease_expires_at TIMESTAMPTZ NOT NULL,
            fencing_token BIGINT NOT NULL DEFAULT 1,
            acquired_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            renewed_at TIMESTAMPTZ NOT NULL DEFAULT now()
        );

        CREATE INDEX IF NOT EXISTS idx_event_log_vol_seq
            ON event_log(vol, seq_id);
        CREATE INDEX IF NOT EXISTS idx_event_log_vol_batch_seq
            ON event_log(vol, batch_version, seq_id);
        CREATE INDEX IF NOT EXISTS idx_snapshot_catalog_vol_lifecycle
            ON snapshot_catalog(vol, lifecycle, captured_at);
        CREATE INDEX IF NOT EXISTS idx_snapshot_catalog_expiry_queue
            ON snapshot_catalog(vol, updated_at, id)
            WHERE lifecycle = 'ready' AND ready_at IS NOT NULL AND expires_at IS NOT NULL;
        CREATE INDEX IF NOT EXISTS idx_snapshot_creation_jobs_due
            ON snapshot_creation_jobs(state, next_retry_at);
        CREATE INDEX IF NOT EXISTS idx_snapshot_creation_jobs_queue
            ON snapshot_creation_jobs(vol, created_at, snapshot_id)
            WHERE state IN ('queued', 'retry_wait', 'running');
        CREATE INDEX IF NOT EXISTS idx_snapshot_policy_slots_snapshot_id
            ON snapshot_policy_slots(vol, snapshot_id)
            WHERE snapshot_id IS NOT NULL;
        CREATE INDEX IF NOT EXISTS idx_snapshot_policy_evaluator_leases_active
            ON snapshot_policy_evaluator_leases(vol, lease_expires_at)
            WHERE owner <> '';
        CREATE INDEX IF NOT EXISTS idx_snapshot_cleanup_leases_active
            ON snapshot_cleanup_leases(vol, snapshot_id, lease_expires_at)
            WHERE owner <> '';
        CREATE INDEX IF NOT EXISTS idx_snapshot_mount_leases_active
            ON snapshot_mount_leases(vol, snapshot_id, lease_expires_at)
            WHERE released_at IS NULL;
        CREATE INDEX IF NOT EXISTS idx_snapshot_current_references_object
            ON snapshot_current_references(vol, object_id);
        CREATE INDEX IF NOT EXISTS idx_snapshot_object_reachability_cut
            ON snapshot_object_reachability(vol, start_version, end_version, object_id);
        CREATE INDEX IF NOT EXISTS idx_snapshot_payload_upload_fragments_due
            ON snapshot_payload_upload_fragments(vol, uploaded_at, object_id, fragment_index);
        CREATE INDEX IF NOT EXISTS idx_snapshot_payload_upload_objects_reconcile
            ON snapshot_payload_upload_objects(vol, next_retry_at, created_at, object_id)
            WHERE state IN ('uploading', 'uploaded', 'retry_wait');
        CREATE INDEX IF NOT EXISTS idx_snapshot_payload_upload_objects_fences
            ON snapshot_payload_upload_objects(vol, object_id)
            WHERE state IN ('delete_pending', 'deleted');
        CREATE INDEX IF NOT EXISTS idx_snapshot_payload_gc_candidates_page
            ON snapshot_payload_gc_candidates(vol, eligible_at, object_id)
            INCLUDE (next_attempt_at)
            WHERE acknowledged_at IS NULL;

        -- Per-volume protocol policy (SFS-1007). Publication checks
        -- `write_requirement` in its version-bump UPDATE; Activate raises it
        -- together with the policy epoch, and never touches the
        -- `metadata_format_version` read gate. Provisioning and explicit
        -- format adoption write policy rows for individual volumes.
        ALTER TABLE metadata_state
            ADD COLUMN IF NOT EXISTS write_requirement SMALLINT NOT NULL DEFAULT 1
                CHECK (write_requirement >= 1);
        CREATE TABLE IF NOT EXISTS volume_protocol (
            vol BIGINT PRIMARY KEY REFERENCES volumes(vol) ON DELETE CASCADE,
            policy_epoch BIGINT NOT NULL CHECK (policy_epoch >= 1),
            requirements JSONB NOT NULL,
            updated_by TEXT NOT NULL,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
        );
        CREATE TABLE IF NOT EXISTS volume_protocol_history (
            vol BIGINT NOT NULL REFERENCES volumes(vol) ON DELETE CASCADE,
            policy_epoch BIGINT NOT NULL CHECK (policy_epoch >= 1),
            write_requirement SMALLINT NOT NULL CHECK (write_requirement >= 1),
            requirements JSONB NOT NULL,
            changed_by TEXT NOT NULL,
            changed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            PRIMARY KEY (vol, policy_epoch)
        );
        CREATE TABLE IF NOT EXISTS studiofs_schema_components (
            component TEXT PRIMARY KEY,
            version INTEGER NOT NULL CHECK (version > 0),
            applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
        );

        -- Kept last: the whole ensure batch is one transaction, so this marker
        -- commits only together with every statement above. It never moves
        -- backwards, so an older binary cannot relabel a newer schema.
        INSERT INTO studiofs_schema_components (component, version)
            VALUES ('payload_gc', 2)
            ON CONFLICT (component) DO UPDATE
                SET version = EXCLUDED.version, applied_at = now()
                WHERE studiofs_schema_components.version < EXCLUDED.version;
    "#
}

pub(super) const EVENT_PUBLICATION_FENCE_SQL: &str = r#"
    ALTER TABLE metadata_state
        ADD COLUMN IF NOT EXISTS publication_epoch BIGINT NOT NULL DEFAULT 0
            CHECK (publication_epoch >= 0);
    UPDATE metadata_state AS m SET publication_epoch = p.policy_epoch
        FROM volume_protocol AS p
        WHERE m.vol = p.vol AND m.publication_epoch IS DISTINCT FROM p.policy_epoch;

    -- Initialization and load can insert either row first.
    CREATE OR REPLACE FUNCTION studiofs_initialize_publication_epoch()
    RETURNS TRIGGER LANGUAGE plpgsql AS $$
    BEGIN
        NEW.publication_epoch := COALESCE(
            (SELECT policy_epoch FROM volume_protocol WHERE vol = NEW.vol), 0);
        RETURN NEW;
    END $$;
    DROP TRIGGER IF EXISTS studiofs_initialize_publication_epoch ON metadata_state;
    CREATE TRIGGER studiofs_initialize_publication_epoch
        BEFORE INSERT ON metadata_state FOR EACH ROW
        EXECUTE FUNCTION studiofs_initialize_publication_epoch();

    CREATE OR REPLACE FUNCTION studiofs_sync_publication_epoch()
    RETURNS TRIGGER LANGUAGE plpgsql AS $$
    BEGIN
        IF TG_OP = 'DELETE' THEN
            UPDATE metadata_state SET publication_epoch = 0 WHERE vol = OLD.vol;
            RETURN OLD;
        END IF;
        UPDATE metadata_state SET publication_epoch = NEW.policy_epoch
            WHERE vol = NEW.vol AND publication_epoch IS DISTINCT FROM NEW.policy_epoch;
        RETURN NEW;
    END $$;
    DROP TRIGGER IF EXISTS studiofs_sync_publication_epoch ON volume_protocol;
    CREATE TRIGGER studiofs_sync_publication_epoch
        AFTER INSERT OR UPDATE OF policy_epoch OR DELETE ON volume_protocol FOR EACH ROW
        EXECUTE FUNCTION studiofs_sync_publication_epoch();

    CREATE OR REPLACE FUNCTION studiofs_fence_event_publication()
    RETURNS TRIGGER LANGUAGE plpgsql AS $$
    DECLARE
        volume_id BIGINT;
        volume_format SMALLINT;
        epoch BIGINT;
    BEGIN
        FOR volume_id IN SELECT DISTINCT vol FROM published_events ORDER BY vol LOOP
            -- The ordinary publisher already holds this row through its bump.
            -- A direct insert also has to serialize with policy activation.
            SELECT metadata_format_version, publication_epoch INTO volume_format, epoch
                FROM metadata_state WHERE vol = volume_id FOR SHARE;
            IF NOT FOUND THEN
                SELECT policy_epoch INTO epoch FROM volume_protocol WHERE vol = volume_id;
            END IF;
            IF volume_format >= 7 OR epoch > 0 THEN
                -- The lease identifies the publisher. Event client_id identifies
                -- the author and can differ, for example during dump restore.
                PERFORM 1 FROM client_sessions
                    WHERE vol = volume_id
                      AND session_id = current_setting('studiofs.session_id', true)
                      AND policy_epoch = epoch
                      AND fencing_token::TEXT = current_setting('studiofs.session_fencing_token', true)
                      AND lease_expires_at > clock_timestamp()
                    FOR SHARE;
                IF NOT FOUND OR epoch::TEXT IS DISTINCT FROM current_setting('studiofs.policy_epoch', true) THEN
                    RAISE EXCEPTION 'event publication requires a current session and policy epoch';
                END IF;
            END IF;
        END LOOP;
        RETURN NULL;
    END $$;
    DROP TRIGGER IF EXISTS studiofs_event_publication_fence ON event_log;
    CREATE TRIGGER studiofs_event_publication_fence
        AFTER INSERT ON event_log REFERENCING NEW TABLE AS published_events
        FOR EACH STATEMENT EXECUTE FUNCTION studiofs_fence_event_publication();
"#;

pub(super) const MAINTENANCE_FENCE_SQL: &str = r#"
    CREATE OR REPLACE FUNCTION studiofs_fence_maintenance_claim()
    RETURNS TRIGGER LANGUAGE plpgsql AS $$
    DECLARE
        volumes BIGINT[];
        volume_id BIGINT;
        epoch BIGINT;
        required JSONB;
        declared JSONB;
    BEGIN
        IF TG_OP = 'DELETE' THEN
            -- Exclude cascades initiated by deletion of a volume.
            SELECT array_agg(DISTINCT p.vol ORDER BY p.vol) INTO volumes
            FROM prior_claims p JOIN volumes USING (vol);
        ELSIF TG_TABLE_NAME IN ('metadata_state', 'snapshot_catalog') THEN
            volumes := ARRAY[NEW.vol];
        ELSIF TG_TABLE_NAME = 'snapshot_cleanup_leases' THEN
            IF TG_OP = 'UPDATE' THEN
                SELECT array_agg(DISTINCT n.vol ORDER BY n.vol) INTO volumes
                FROM maintenance_claims n JOIN prior_claims o USING (vol, snapshot_id)
                WHERE n.owner <> ''
                    AND ((n.owner, n.fencing_token) IS DISTINCT FROM (o.owner, o.fencing_token)
                        OR n.lease_expires_at > o.lease_expires_at);
            ELSE
                SELECT array_agg(DISTINCT vol ORDER BY vol) INTO volumes FROM maintenance_claims
                WHERE owner <> '';
            END IF;
        ELSIF TG_OP = 'UPDATE' THEN
            SELECT array_agg(DISTINCT n.vol ORDER BY n.vol) INTO volumes
            FROM maintenance_claims n JOIN prior_claims o USING (vol, object_id)
            WHERE n.state = 'delete_pending' AND n.reconcile_owner IS NOT NULL
                AND ((n.state, n.reconcile_owner, n.reconcile_fence)
                    IS DISTINCT FROM (o.state, o.reconcile_owner, o.reconcile_fence)
                    OR n.reconcile_lease_expires_at >
                        COALESCE(o.reconcile_lease_expires_at, '-infinity'::timestamptz));
        ELSE
            SELECT array_agg(DISTINCT vol ORDER BY vol) INTO volumes FROM maintenance_claims
            WHERE state = 'delete_pending' AND reconcile_owner IS NOT NULL;
        END IF;
        FOREACH volume_id IN ARRAY COALESCE(volumes, ARRAY[]::BIGINT[]) LOOP
            SELECT publication_epoch INTO epoch
            FROM metadata_state WHERE vol = volume_id FOR SHARE;
            -- Checkpoint rows also cascade when their metadata parent is removed.
            IF TG_OP = 'DELETE' AND TG_TABLE_NAME = 'serving_checkpoint_encodings'
                AND epoch IS NULL THEN
                CONTINUE;
            END IF;
            SELECT requirements->'maintain' INTO required
            FROM volume_protocol WHERE vol = volume_id AND policy_epoch = epoch;
            declared := NULLIF(current_setting('studiofs.maintenance_capabilities', true), '')::jsonb;
            -- Pre-fence clients may still run the newly guarded operations
            -- under the baseline policy. Take the row lock even for that
            -- path so a concurrent activation sees the committed lease.
            IF TG_TABLE_NAME <> 'snapshot_payload_upload_objects' AND declared IS NULL
                AND required = '["maintenance.payload_gc.v2"]'::jsonb
            THEN
                CONTINUE;
            END IF;
            IF epoch IS NULL OR epoch::text IS DISTINCT FROM current_setting('studiofs.maintenance_epoch', true)
                OR required IS NULL OR declared IS NULL
                OR NOT (declared @> required AND declared ? 'maintenance.payload_gc.v2')
                OR (SELECT version FROM studiofs_schema_components WHERE component = 'payload_gc')
                    IS DISTINCT FROM 2
            THEN
                RAISE EXCEPTION 'maintenance_forbidden: operation requires current maintenance epoch and capabilities'
                    USING ERRCODE = 'restrict_violation';
            END IF;
        END LOOP;
        RETURN NULL;
    END $$;

    DROP TRIGGER IF EXISTS studiofs_maintenance_claim_insert_fence ON snapshot_payload_upload_objects;
    CREATE TRIGGER studiofs_maintenance_claim_insert_fence
        AFTER INSERT ON snapshot_payload_upload_objects
        REFERENCING NEW TABLE AS maintenance_claims
        FOR EACH STATEMENT EXECUTE FUNCTION studiofs_fence_maintenance_claim();
    DROP TRIGGER IF EXISTS studiofs_maintenance_claim_update_fence ON snapshot_payload_upload_objects;
    CREATE TRIGGER studiofs_maintenance_claim_update_fence
        AFTER UPDATE ON snapshot_payload_upload_objects
        REFERENCING OLD TABLE AS prior_claims NEW TABLE AS maintenance_claims
        FOR EACH STATEMENT EXECUTE FUNCTION studiofs_fence_maintenance_claim();

    DROP TRIGGER IF EXISTS studiofs_maintenance_cleanup_insert_fence ON snapshot_cleanup_leases;
    CREATE TRIGGER studiofs_maintenance_cleanup_insert_fence
        AFTER INSERT ON snapshot_cleanup_leases
        REFERENCING NEW TABLE AS maintenance_claims
        FOR EACH STATEMENT EXECUTE FUNCTION studiofs_fence_maintenance_claim();
    DROP TRIGGER IF EXISTS studiofs_maintenance_cleanup_update_fence ON snapshot_cleanup_leases;
    CREATE TRIGGER studiofs_maintenance_cleanup_update_fence
        AFTER UPDATE ON snapshot_cleanup_leases
        REFERENCING OLD TABLE AS prior_claims NEW TABLE AS maintenance_claims
        FOR EACH STATEMENT EXECUTE FUNCTION studiofs_fence_maintenance_claim();

    DROP TRIGGER IF EXISTS studiofs_maintenance_snapshot_finalize_fence ON snapshot_catalog;
    CREATE TRIGGER studiofs_maintenance_snapshot_finalize_fence
        AFTER UPDATE OF lifecycle ON snapshot_catalog
        FOR EACH ROW WHEN (OLD.lifecycle = 'deleting' AND NEW.lifecycle = 'deleted')
        EXECUTE FUNCTION studiofs_fence_maintenance_claim();

    DROP TRIGGER IF EXISTS studiofs_maintenance_event_prune_fence ON event_log;
    CREATE TRIGGER studiofs_maintenance_event_prune_fence
        AFTER DELETE ON event_log REFERENCING OLD TABLE AS prior_claims
        FOR EACH STATEMENT EXECUTE FUNCTION studiofs_fence_maintenance_claim();
    DROP TRIGGER IF EXISTS studiofs_maintenance_checkpoint_prune_fence ON serving_checkpoint_encodings;
    CREATE TRIGGER studiofs_maintenance_checkpoint_prune_fence
        AFTER DELETE ON serving_checkpoint_encodings REFERENCING OLD TABLE AS prior_claims
        FOR EACH STATEMENT EXECUTE FUNCTION studiofs_fence_maintenance_claim();
    DROP TRIGGER IF EXISTS studiofs_maintenance_prune_floor_fence ON metadata_state;
    CREATE TRIGGER studiofs_maintenance_prune_floor_fence
        AFTER UPDATE OF event_log_prune_floor ON metadata_state
        FOR EACH ROW WHEN (NEW.event_log_prune_floor > OLD.event_log_prune_floor)
        EXECUTE FUNCTION studiofs_fence_maintenance_claim();
"#;

/// Version of the payload GC queue, sweep-checkpoint and upload-fence schema
/// that this binary creates and that the CLI Janitor requires before deleting.
pub const PAYLOAD_GC_SCHEMA_VERSION: i32 =
    crate::version::POSTGRES_PAYLOAD_GC_SCHEMA.current as i32;

/// Ensures the canonical schema through the migration registry: applies the
/// pending additive migrations of this binary and refuses newer, drifted or
/// non-additive state. See
/// [`super::migrations::ensure_registered_schema`].
///
/// The caller owns the transaction: schema creation becomes part of it, and
/// the schema lock is held until it ends.
///
/// # Errors
///
/// Typed refusals from the registry, or a redacted error when PostgreSQL
/// rejects the DDL.
pub async fn ensure_studiofs_pg_schema(tx: &tokio_postgres::Transaction<'_>) -> MetaResult<()> {
    super::migrations::ensure_registered_schema(tx).await
}

/// [`ensure_studiofs_pg_schema`] in its own committed transaction, for
/// callers that have no transaction of their own.
///
/// # Errors
///
/// As [`ensure_studiofs_pg_schema`], or a redacted error when the transaction
/// cannot start or commit.
pub async fn ensure_studiofs_pg_schema_committed(
    client: &mut tokio_postgres::Client,
) -> MetaResult<()> {
    let failed = |_| {
        crate::engine::MetaError::RemoteUnavailable("postgres schema transaction failed".to_owned())
    };
    let tx = client.transaction().await.map_err(failed)?;
    ensure_studiofs_pg_schema(&tx).await?;
    tx.commit().await.map_err(failed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schema_declares_policy_tables_without_adopting_volumes() {
        let sql = studiofs_pg_schema_sql();
        for table in ["volume_protocol", "volume_protocol_history"] {
            assert!(sql.contains(&format!("CREATE TABLE IF NOT EXISTS {table} (")));
            assert!(!sql.contains(&format!("INSERT INTO {table} ")));
        }
    }

    #[test]
    fn payload_gc_version_marker_is_the_last_statement_and_never_downgrades() {
        let sql = studiofs_pg_schema_sql();
        let marker = format!("VALUES ('payload_gc', {PAYLOAD_GC_SCHEMA_VERSION})");
        let marker_at = sql
            .find(&marker)
            .expect("schema records the payload GC version");
        let tail = &sql[marker_at..];
        assert!(
            !tail.contains("CREATE ") && !tail.contains("ALTER "),
            "no DDL may follow the version marker"
        );
        assert!(tail.contains("WHERE studiofs_schema_components.version < EXCLUDED.version"));
    }

    #[test]
    fn schema_declares_incompatible_sync_boundary_and_checkpoint_descriptor() {
        let sql = studiofs_pg_schema_sql();
        for fragment in [
            "metadata_format_version SMALLINT NOT NULL",
            "total_event_payload_bytes BIGINT NOT NULL",
            "checkpoint_total_event_bytes BIGINT NOT NULL",
            "event_log_prune_floor BIGINT NOT NULL",
            "event_log_pruned_rows BIGINT NOT NULL",
            "checkpoint_sha256 BYTEA NOT NULL",
            "checkpoint_publication_state TEXT NOT NULL",
            "checkpoint_generation BIGINT NOT NULL",
            "checkpoint_updated_at TIMESTAMPTZ NOT NULL",
        ] {
            assert!(sql.contains(fragment), "schema is missing {fragment}");
        }
        assert!(sql.contains("WHERE c.lifecycle <> 'deleted'"));
        assert!(sql.contains("event rows are retained by a snapshot"));
        assert!(sql.contains("event row is retained by a snapshot"));
        assert!(sql.contains("octet_length(checkpoint_sha256) = 32"));
        assert!(sql.contains("checkpoint_publication_state IN ('pending', 'published')"));
        assert!(sql.contains("checkpoint_generation >= 0"));
        assert!(sql.contains("total_event_payload_bytes >= 0"));
        assert!(sql.contains("checkpoint_total_event_bytes >= 0"));
        assert!(sql.contains("checkpoint_version >= 0 AND checkpoint_version <= version"));
        assert!(sql.contains("CREATE TABLE IF NOT EXISTS bootstrap_checkpoint_leases"));
        assert!(sql.contains("lease_expires_at TIMESTAMPTZ NOT NULL"));
        assert!(sql.contains("fencing_token BIGINT NOT NULL CHECK (fencing_token >= 0)"));
        assert!(sql.contains("REFERENCES volumes(vol) ON DELETE CASCADE"));
        assert!(sql.contains("ADD COLUMN IF NOT EXISTS checkpoint_updated_at TIMESTAMPTZ;"));
        assert!(sql.contains("SET checkpoint_updated_at = 'epoch'::timestamptz"));
        assert!(sql.contains("ALTER COLUMN checkpoint_updated_at SET DEFAULT now()"));
        assert!(sql.contains("ALTER COLUMN checkpoint_updated_at SET NOT NULL"));
        let stale_backfill = sql
            .find("SET checkpoint_updated_at = 'epoch'::timestamptz")
            .expect("checkpoint migration must conservatively backfill old rows");
        let default_after_backfill = sql
            .find("ALTER COLUMN checkpoint_updated_at SET DEFAULT now()")
            .expect("checkpoint migration must set the default for new rows");
        let not_null_after_default = sql
            .find("ALTER COLUMN checkpoint_updated_at SET NOT NULL")
            .expect("checkpoint migration must restore the non-null invariant");
        assert!(stale_backfill < default_after_backfill);
        assert!(default_after_backfill < not_null_after_default);
        assert!(
            sql.matches("CHECK (octet_length(checkpoint_sha256) = 32)")
                .count()
                >= 2
        );
        assert!(
            sql.matches("CHECK (checkpoint_publication_state IN ('pending', 'published'))")
                .count()
                >= 2
        );
        assert!(sql.matches("CHECK (checkpoint_generation >= 0)").count() >= 2);

        let fresh_metadata_state = sql
            .split("ALTER TABLE metadata_state")
            .next()
            .expect("fresh metadata_state DDL");
        assert!(
            !fresh_metadata_state
                .contains("checkpoint_sha256 BYTEA NOT NULL\n                DEFAULT")
        );
        assert!(
            !fresh_metadata_state.contains("checkpoint_publication_state TEXT NOT NULL DEFAULT")
        );
        assert!(!fresh_metadata_state.contains("checkpoint_generation BIGINT NOT NULL DEFAULT"));
    }
}
