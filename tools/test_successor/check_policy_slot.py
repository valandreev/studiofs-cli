"""Read a single-volume PostgreSQL E2E controller while the expected evaluator is mounted."""

import argparse
import json
import subprocess
from datetime import datetime


def observe(container):
    query = """
        SELECT json_build_array(extract(epoch FROM clock_timestamp())::bigint,
            p.generation, CASE WHEN l.lease_expires_at > clock_timestamp() THEN l.owner END,
            l.fencing_token, extract(epoch FROM p.latest_completed_slot),
            (SELECT json_agg(json_build_array(extract(epoch FROM s.due_at),
                s.snapshot_id, j.state, c.lifecycle) ORDER BY s.due_at)
             FROM snapshot_policy_slots s
             LEFT JOIN snapshot_creation_jobs j USING (vol, snapshot_id)
             LEFT JOIN snapshot_catalog c ON c.vol=s.vol AND c.id=s.snapshot_id
             WHERE s.vol=p.vol AND s.generation=p.generation),
            (SELECT count(*) FROM snapshot_creation_jobs),
            (SELECT count(*) FROM snapshot_catalog))
        FROM snapshot_policies p LEFT JOIN snapshot_policy_evaluator_leases l USING (vol)
        WHERE p.enabled AND p.timezone='America/Vancouver'
    """
    return json.loads(subprocess.check_output(
        ["docker", "exec", container, "sh", "-c",
         'psql -XAt -U "$POSTGRES_USER" -d studiofs -c "$1"', "sh", query],
        text=True, timeout=10,
    ))


def check(sample, pid, generation, expected):
    _, actual, owner, _, latest, rows, jobs, catalog = sample
    if actual != generation or not (owner or "").startswith(f"vfs-policy-{pid}-"):
        raise ValueError("unexpected generation or evaluator")
    if not rows or [row[0] for row in rows] != expected or latest != expected[-1]:
        raise ValueError("missing, extra or incorrectly timed slot")
    ids = {row[1] for row in rows}
    if not (jobs == catalog == len(ids) == len(expected)) or None in ids:
        raise ValueError("expected one distinct job and snapshot per slot")
    if any(row[2:] != ["completed", "ready"] for row in rows):
        raise ValueError("slot has not completed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("container")
    parser.add_argument("pid", type=int)
    parser.add_argument("generation", type=int)
    parser.add_argument("utc", nargs="+", help="all expected slot times in order, ending in Z")
    args = parser.parse_args()
    if any(not value.endswith("Z") for value in args.utc):
        parser.error("expected UTC instants ending in Z")
    sample = observe(args.container)
    print(json.dumps(sample))
    check(sample, args.pid, args.generation, [datetime.fromisoformat(t).timestamp() for t in args.utc])
