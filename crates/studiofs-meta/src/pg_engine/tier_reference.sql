-- Restrict admission to the first open interval. Refuse all trash authority
-- until the controller can resolve individual retained receipt membership.
SELECT EXISTS (
 SELECT 1 FROM metadata_state m JOIN volumes v USING(vol)
 JOIN snapshot_reachability_bootstrap b USING(vol)
 JOIN snapshot_object_reachability r USING(vol)
 WHERE m.vol=$1 AND v.uuid=$2 AND m.version=$3 AND m.checkpoint_publication_state='published'
 AND b.initialized_version BETWEEN 0 AND m.version
 AND r.object_id=$5 AND r.end_version IS NULL AND r.start_version<=m.version
 AND EXISTS (SELECT 1 FROM snapshot_current_references WHERE vol=$1 AND ino=$4 AND object_id=$5)
 AND NOT EXISTS (SELECT 1 FROM snapshot_current_references WHERE vol=$1 AND ino<>$4 AND object_id=$5)
 AND NOT EXISTS (SELECT 1 FROM snapshot_object_reachability WHERE vol=$1 AND object_id=$5 AND end_version IS NOT NULL)
 AND NOT EXISTS (SELECT 1 FROM snapshot_catalog WHERE vol=$1 AND cut_version>=r.start_version)
 AND NOT EXISTS (SELECT 1 FROM trash_entry_authority WHERE vol=$1)
 AND NOT EXISTS (SELECT 1 FROM snapshot_payload_upload_objects WHERE vol=$1 AND object_id=$5
                 AND (state<>'published' OR reconcile_owner IS NOT NULL))
 AND NOT EXISTS (SELECT 1 FROM snapshot_payload_gc_candidates WHERE vol=$1 AND object_id=$5)
)
