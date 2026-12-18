"""Linux debug CLI handoff on disposable, single-volume Docker controllers."""

import argparse
import hashlib
import json
import os
import secrets
import signal
import subprocess as sp
import tempfile
import time
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from urllib.request import urlopen


def wait(description, probe):
    deadline = time.monotonic() + 85
    while time.monotonic() < deadline:
        result = probe()
        if result:
            return result
        time.sleep(0.25)
    raise RuntimeError(description)


def docker(*args, env=None):
    return sp.check_output(["docker", *args], text=True, timeout=60, env=env).strip()


@contextmanager
def service(image, port, **settings):
    flags = [arg for key in settings for arg in ("-e", key)]
    command = []
    if port == 6379:
        command = ["sh", "-ec", 'exec valkey-server --appendonly yes --appendfsync always '
                   '--maxmemory-policy noeviction --requirepass "$VALKEYCLI_AUTH"']
    cid = docker("run", "--rm", "-d", "-p", f"127.0.0.1::{port}", *flags, image, *command,
                 env={**os.environ, **settings})
    try:
        yield cid, docker("port", cid, f"{port}/tcp").split(":")[-1]
    finally:
        docker("stop", "-t", "5", cid)


def millis(instant):
    return int(datetime.fromisoformat(instant).timestamp() * 1000)


def postgres(cid):
    query = """
        SELECT json_build_array(p.generation, l.owner, l.fencing_token,
          extract(epoch FROM p.latest_completed_slot)*1000,
          (SELECT json_agg(json_build_array(s.generation||':'||s.local_date||':'||s.daily_at,
             extract(epoch FROM s.due_at)*1000, s.snapshot_id, j.state, c.lifecycle)
             ORDER BY s.local_date)
           FROM snapshot_policy_slots s
           LEFT JOIN snapshot_creation_jobs j USING (vol, snapshot_id)
           LEFT JOIN snapshot_catalog c ON c.vol=s.vol AND c.id=s.snapshot_id
           WHERE s.vol=p.vol),
          (SELECT count(*) FROM snapshot_creation_jobs),
          (SELECT count(*) FROM snapshot_catalog))
        FROM snapshot_policies p JOIN snapshot_policy_evaluator_leases l USING (vol)
        WHERE p.enabled AND p.timezone='America/Vancouver'
          AND l.lease_expires_at > clock_timestamp()
    """
    return json.loads(docker("exec", cid, "psql", "-XAt", "-U", "postgres",
                             "-d", "studiofs", "-c", query) or "null")


def valkey(cid):
    def command(*args):
        return json.loads(docker("exec", cid, "valkey-cli", "--json", *args))

    key, = command("KEYS", "*:snap:policy")
    policy = command("HGETALL", key)
    if (policy.get("activation_generation") != "1" or
            int(policy["activation_ms"]) != millis("2026-12-14T12:00:00Z")):
        raise RuntimeError("activation changed")
    seconds, micros = command("TIME")
    if int(policy.get("expires_at_ms", 0)) <= int(seconds) * 1000 + int(micros) // 1000:
        return None
    slots = command("HGETALL", key + ":slots")
    jobs = command("HGETALL", key.removesuffix("policy") + "jobs")
    catalog = command("HGETALL", key.removesuffix("policy") + "cat")
    rows = []
    for field, raw in sorted(slots.items()):
        slot = json.loads(raw)
        sid = slot["snapshot_id"]
        rows.append([field, int(slot["due_ms"]), sid, json.loads(jobs[sid])["state"],
                     json.loads(catalog[sid])["lifecycle"]])
    return [int(policy["generation"]), policy["owner"], int(policy["fencing_token"]),
            int(policy.get("latest_completed_ms", 0)), rows, len(jobs), len(catalog)]


@contextmanager
def mount(binary, env, point):
    process = sp.Popen([binary, "mount", "winter", point], env=env,
                       stdout=sp.DEVNULL, stderr=sp.DEVNULL)
    try:
        def mounted():
            if process.poll() is not None:
                raise RuntimeError("mount exited before readiness")
            return point.is_mount()
        wait("mount not ready", mounted)
        yield process.pid
    finally:
        process.send_signal(signal.SIGINT)
        try:
            status = process.wait(timeout=45)
        finally:
            if point.is_mount():
                sp.run(["fusermount3", "-u", point], check=True, timeout=10)
            if process.poll() is None:
                process.kill()
                process.wait(timeout=10)
        if status or point.is_mount():
            raise RuntimeError("unclean mount teardown")


def exercise(root, first, second, backend, cid, env):
    clock = root / "clock"
    point = root / "winter"
    point.mkdir()
    env.update(STUDIOFS_CLIENT_ROOT=str(root / "client"),
               STUDIOFS_SNAPSHOT_TEST_CLOCK=str(clock))

    def tick(instant):
        tmp = root / "tmp"
        tmp.write_text(instant)
        tmp.replace(clock)

    tick("2026-12-14T12:00:00Z")
    for command in (["init", "winter", "--endpoint", env["ENDPOINT"], "--bucket", "winter",
                     "--access-key", env["ACCESS"], "--secret-key", env["SECRET"],
                     "--meta", env["META"]],
                    ["snapshot", "winter", "policy", "set", "--daily-at", "01:01",
                     "--timezone", "America/Vancouver", "--retention", "14d"]):
        try:
            result = sp.run([first[0], *command], env=env, capture_output=True, timeout=90)
        except sp.TimeoutExpired:
            raise RuntimeError(f"{command[0]} timed out") from None
        if result.returncode:
            raise RuntimeError(f"{command[0]} failed")

    ids = []

    def check(pid, instant, expected, previous=0):
        tick(instant)

        def observed():
            # Read the backend after the evaluator committed this tick.
            markers = set(root.glob(f"clock.*-{millis(instant)}"))
            if not markers:
                return None
            state = backend(cid)
            if not state:
                return None
            generation, owner, token, latest, rows, jobs, catalog = state
            marker = clock.with_suffix(f".{token}-{millis(instant)}")
            if (not owner.startswith(f"vfs-policy-{pid}-") or token <= previous
                    or marker not in markers):
                return None
            if len(rows or []) != len(expected):
                raise RuntimeError(f"missing or extra slot at {instant}")
            if latest != millis(expected[-1]):
                return None
            if generation != 1 or jobs != len(expected) or catalog != jobs or len(rows) != jobs:
                raise RuntimeError("wrong generation or slot/job/catalog counts")
            for row, due in zip(rows, expected, strict=True):
                if (row[:2] != [f"1:{due[:10]}:01:01:00", millis(due)]
                        or not row[2] or row[3:] != ["completed", "ready"]):
                    raise RuntimeError("wrong local slot, UTC instant or completion state")
            current = [row[2] for row in rows]
            if len(set(current)) != jobs or current[:len(ids)] != ids:
                raise RuntimeError("snapshot identity changed")
            ids[:] = current
            print(json.dumps([backend.__name__, instant, token, expected, rows]), flush=True)
            return token

        return wait(f"evaluation or completion missing at {instant}", observed)

    day_one = f"2026-12-15T{first[1]}:01:00Z"
    day_two = f"2026-12-16T{second[1]}:01:00Z"
    tick(day_one)
    with mount(first[0], env, point) as pid:
        token = check(pid, day_one, [day_one])
    tick("2026-12-15T09:02:00Z")
    with mount(second[0], env, point) as pid:
        check(pid, "2026-12-15T09:02:00Z", [day_one], token)
        check(pid, day_two.replace(":01:", ":00:"), [day_one], token)
        check(pid, day_two, [day_one, day_two], token)


def run(first, second, backend, image):
    access, secret = secrets.token_hex(8), secrets.token_hex(16)
    password = secrets.token_hex(16)
    settings = {"POSTGRES_PASSWORD": password} if backend == postgres else {"VALKEYCLI_AUTH": password}
    with (tempfile.TemporaryDirectory(dir="target") as directory,
          service("rustfs/rustfs:1.0.7", 9000, RUSTFS_ACCESS_KEY=access,
                  RUSTFS_SECRET_KEY=secret) as (_, port),
          service(image, 5432 if backend == postgres else 6379, **settings) as (cid, db_port)):
        endpoint = f"http://127.0.0.1:{port}"

        def ready():
            try:
                with urlopen(endpoint + "/health", timeout=2) as response:
                    return response.status == 200
            except OSError:
                return False

        wait("RustFS unavailable", ready)
        if backend == postgres:
            wait("PostgreSQL unavailable", lambda: sp.run(
                ["docker", "exec", cid, "pg_isready", "-h", "127.0.0.1", "-U", "postgres"],
                capture_output=True, timeout=5).returncode == 0)
            meta = f"postgres://postgres:{password}@127.0.0.1:{db_port}"
        else:
            wait("Valkey unavailable", lambda: docker("exec", cid, "valkey-cli", "ping") == "PONG")
            meta = f"redis://:{password}@127.0.0.1:{db_port}"
        exercise(Path(directory).resolve(), first, second, backend, cid,
                 dict(os.environ, ENDPOINT=endpoint, ACCESS=access, SECRET=secret, META=meta))
    print("teardown complete", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("--valkey-image", default=(
        "valkey/valkey:9.2.1@sha256:"
        "1b0f8bddc9e92cfb06880738844dcfab84133c7b6a4825f5379cfcd7b8d53c70"
    ))
    args = parser.parse_args()
    old, new = (args.baseline.resolve(), "09"), (args.candidate.resolve(), "08")
    for binary, hour in (old, new):
        with binary.open("rb") as stream:
            print(hour, hashlib.file_digest(stream, "sha256").hexdigest(), flush=True)
    for observer, image in ((valkey, args.valkey_image), (postgres, "postgres:18-alpine")):
        run(old, new, observer, image)
        run(new, old, observer, image)
