"""Read a single-volume E2E controller while the expected evaluator is mounted."""

import argparse
import json
import subprocess
from datetime import datetime


def observe(container, backend):
    def query(*args):
        if backend == "postgres":
            command = 'psql -XAt -U "$POSTGRES_USER" -d studiofs -c "$1"'
        else:
            command = ('VALKEYCLI_AUTH=$STUDIOFS_VALKEY_PASSWORD '
                       'valkey-cli --user "$STUDIOFS_VALKEY_USER" --raw "$@"')
        return subprocess.check_output(
            ["docker", "exec", container, "sh", "-c", command, "sh", *args],
            text=True, timeout=10,
        ).strip()

    if backend == "postgres":
        return json.loads(query("""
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
        """))

    key, = query("--scan", "--pattern", "*:snap:policy").splitlines()

    def fields(name):
        values = query("HGETALL", key.removesuffix("policy") + name).splitlines()
        return dict(zip(values[::2], values[1::2], strict=True))

    policy = fields("policy")
    if policy["timezone"] != "America/Vancouver" or policy["enabled"] != "1":
        raise ValueError("expected an enabled Vancouver policy")
    jobs, catalog = fields("jobs"), fields("cat")
    rows = []
    for field, raw in sorted(fields("policy:slots").items()):
        if field.split(":")[0] != policy["generation"]:
            raise ValueError("unexpected policy generation")
        slot = json.loads(raw)
        sid = slot["snapshot_id"]
        rows.append([int(slot["due_ms"]) / 1000, sid, json.loads(jobs[sid])["state"],
                     json.loads(catalog[sid])["lifecycle"]])
    seconds, micros = map(int, query("TIME").splitlines())
    now_ms = seconds * 1000 + micros // 1000
    owner = policy.get("owner") if int(policy.get("expires_at_ms", 0)) > now_ms else None
    return [seconds, int(policy["generation"]), owner,
            policy.get("fencing_token"), int(policy.get("latest_completed_ms", 0)) / 1000,
            rows, len(jobs), len(catalog)]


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
    parser.add_argument("backend", choices=["postgres", "valkey"])
    parser.add_argument("pid", type=int)
    parser.add_argument("generation", type=int)
    parser.add_argument("utc", nargs="+", help="all expected slot times in order, ending in Z")
    args = parser.parse_args()
    if any(not value.endswith("Z") for value in args.utc):
        parser.error("expected UTC instants ending in Z")
    sample = observe(args.container, args.backend)
    print(json.dumps(sample))
    check(sample, args.pid, args.generation, [datetime.fromisoformat(t).timestamp() for t in args.utc])
