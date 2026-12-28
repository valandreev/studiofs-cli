-- Keyset cursors follow the primary keys of the two reachability tables.
-- Each statement repeats authority checks, even for the final empty page.
SELECT 0::bigint,0::bigint,0::bigint FROM metadata_state m JOIN volumes v USING(vol)
 JOIN snapshot_reachability_bootstrap b USING(vol)
 WHERE m.vol=$1 AND v.uuid=$2 AND m.version=$3 AND m.checkpoint_publication_state='published'
 AND b.initialized_version BETWEEN 0 AND m.version
 AND NOT EXISTS (SELECT 1 FROM trash_entry_authority WHERE vol=$1)
UNION ALL
(SELECT ino,object_id,0::bigint FROM snapshot_current_references
 WHERE vol=$1 AND $4::bigint=0 AND (ino,object_id)>($5,$6)
 ORDER BY ino,object_id LIMIT 32)
UNION ALL
(SELECT CASE WHEN end_version IS NULL THEN -1 ELSE -2 END, object_id,start_version
 FROM snapshot_object_reachability WHERE vol=$1 AND $4=1 AND (object_id,start_version)>($5,$6)
 ORDER BY object_id,start_version LIMIT 32)
