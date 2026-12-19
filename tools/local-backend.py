#!/usr/bin/env python3
"""Local test backend: Valkey 9 + PostgreSQL 18 + RustFS (plain and TLS) in Docker.

    python tools/local-backend.py          # wipe .backend, (re)start everything, update .env
    python tools/local-backend.py down     # stop and remove the containers (data is kept)

Everything lives in `.backend/` (gitignored): docker-compose.yml, certs/, data/.
Exception: on Docker Desktop (Windows/macOS) RustFS objects live in the Compose
volumes studiofs-local_rustfs-data and studiofs-local_rustfs-tls-data, because
RustFS does not work on shared host folders there.
Each `up` stops the old stack, deletes the old data and certificates, pulls the
images, checks their major versions, starts the services, creates the test
bucket, and rewrites only the managed block of `.env`. When that changes the
file, the old copy goes to `.env.bak`; an unchanged `.env` and `.env.bak` stay as they are.
All ports bind to 127.0.0.1. Credentials are fixed local-test values.
"""

from __future__ import annotations

import datetime
import hashlib
import hmac
import json
import os
import shutil
import socket
import ssl
import subprocess
import sys
import tempfile
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
BACKEND = ROOT / ".backend"
CERTS = BACKEND / "certs"
DATA = BACKEND / "data"
COMPOSE = BACKEND / "docker-compose.yml"
ENV_FILE = ROOT / ".env"

PG_IMAGE, PG_MAJOR = "postgres:18", "18"
VALKEY_IMAGE, VALKEY_VERSION = "valkey/valkey:9.2.1@sha256:1b0f8bddc9e92cfb06880738844dcfab84133c7b6a4825f5379cfcd7b8d53c70", "9.2.1"
RUSTFS_IMAGE = "rustfs/rustfs:latest"
SERVICES = ("postgres", "valkey", "rustfs", "rustfs-tls")

PG_PORT, VALKEY_PORT, VALKEY_TLS_PORT, S3_PORT, S3_TLS_PORT = 15432, 16379, 16380, 19000, 19443
# The password must differ from the user name: secret-leak tests search error text for it.
USER, PASSWORD = "studiofs", "local-test-pw"
S3_ACCESS_KEY, S3_SECRET_KEY, S3_BUCKET, S3_REGION = "studiofs", "studiofs123", "studiofs-test", "us-east-1"

BEGIN, END = "# >>> local-backend (managed by tools/local-backend.py) >>>", "# <<< local-backend <<<"
DISABLED = "# [local-backend] "

SERVER_EXT = """\
basicConstraints = critical, CA:FALSE
keyUsage = critical, digitalSignature, keyEncipherment
extendedKeyUsage = serverAuth
subjectAltName = DNS:localhost, IP:127.0.0.1, IP:::1
subjectKeyIdentifier = hash
authorityKeyIdentifier = keyid
"""

# One `openssl` run inside the postgres image, so the host needs nothing but Docker.
CERT_SCRIPT = """\
set -e
cd /certs
# RustFS can start with a clock just behind the signing container on Docker Desktop.
start=$(date -u -d '5 minutes ago' +%Y%m%d%H%M%SZ)
openssl req -x509 -newkey rsa:2048 -nodes -not_before "$start" -days 3650 -subj /CN=studiofs-local-ca -addext keyUsage=critical,keyCertSign,cRLSign -keyout ca.key -out ca.crt
openssl req -new -newkey rsa:2048 -nodes -subj /CN=localhost -keyout server.key -out server.csr
openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial -not_before "$start" -days 825 -extfile server.ext -out server.crt
mkdir rustfs
cp server.crt rustfs/rustfs_cert.pem
cp server.key rustfs/rustfs_key.pem
# The CA key is never needed again (each `up` makes a new CA); keeping it in the
# mounted directory would let any service mint certificates the clients trust.
rm server.csr ca.srl ca.key
# Check the whole chain from the perspective of a slightly slower service clock.
openssl verify -attime "$(date -u -d '1 minute ago' +%s)" -CAfile ca.crt server.crt
# Throwaway local server keys; every service image runs as a different uid.
chmod 644 server.key rustfs/rustfs_key.pem
"""

VALKEY_CONF = f"""\
port 6379
tls-port 6380
tls-cert-file /certs/server.crt
tls-key-file /certs/server.key
tls-ca-cert-file /certs/ca.crt
tls-auth-clients no
dir /data
appendonly yes
appendfsync always
no-appendfsync-on-rewrite no
maxmemory-policy noeviction
protected-mode no
user default off
"""
# The test user (with its password) comes from the compose `command`, so the only file that
# holds local-test credentials is docker-compose.yml.


def is_rootless(options: list[str]) -> bool:
    return sys.platform.startswith("linux") and "name=rootless" in options


def bind_user(options: list[str]) -> str | None:
    # Rootless Docker maps container root to the host user and other IDs to subordinate IDs.
    if is_rootless(options):
        return "0:0"
    if hasattr(os, "getuid"):
        return f"{os.getuid()}:{os.getgid()}"
    return None


def compose_yaml(identity: str | None) -> str:
    # Linux: run as the invoking user so bind-mounted data stays deletable by `up`.
    # Docker Desktop (Windows/macOS) maps ownership itself, so the image default user is kept.
    linux = sys.platform.startswith("linux")
    user = f'\n    user: "{identity}"' if linux else ""
    # Docker Desktop shares host folders over 9p/virtiofs: case-insensitive, and RustFS's
    # renames fail there (it logs "Unsupported filesystem"). So RustFS keeps its objects in
    # Compose volumes on the VM's ext4; `up` deletes them, `down` keeps them.
    s3_data, s3_tls_data = ("./data/rustfs", "./data/rustfs-tls") if linux else ("rustfs-data", "rustfs-tls-data")
    named_volumes = "" if linux else "\nvolumes:\n  rustfs-data:\n  rustfs-tls-data:\n"
    # The postgres key must be 0600 and owned by the server user; bind mounts cannot promise that.
    pg_cmd = (
        "cp /certs/server.key /tmp/server.key && chmod 600 /tmp/server.key"
        ' && if [ "$$(id -u)" = 0 ]; then chown postgres /tmp/server.key; fi'
        " && exec docker-entrypoint.sh postgres -c ssl=on"
        " -c ssl_cert_file=/certs/server.crt -c ssl_key_file=/tmp/server.key"
    )
    rustfs_env = f"""
      RUSTFS_ADDRESS: ":9000"
      RUSTFS_ACCESS_KEY: {S3_ACCESS_KEY}
      RUSTFS_SECRET_KEY: {S3_SECRET_KEY}"""
    return f"""\
# Generated by tools/local-backend.py; rerun the script instead of editing.
name: studiofs-local

services:
  postgres:
    image: {PG_IMAGE}{user}
    entrypoint: ["sh", "-c", '{pg_cmd}']
    environment:
      POSTGRES_USER: {USER}
      POSTGRES_PASSWORD: {PASSWORD}
      POSTGRES_DB: {USER}
    ports: ["127.0.0.1:{PG_PORT}:5432"]
    volumes:
      - ./data/postgres:/var/lib/postgresql
      - ./certs:/certs:ro
    healthcheck:
      test: ["CMD-SHELL", "grep -qx postgres /proc/1/comm && pg_isready -U {USER} -d {USER}"]
      interval: 2s
      retries: 60

  valkey:
    image: {VALKEY_IMAGE}{user}
    command: ["valkey-server", "/etc/valkey/valkey.conf", "--user", "{USER}", "on", ">{PASSWORD}", "~*", "&*", "+@all"]
    ports: ["127.0.0.1:{VALKEY_PORT}:6379", "127.0.0.1:{VALKEY_TLS_PORT}:6380"]
    volumes:
      - ./data/valkey:/data
      - ./valkey.conf:/etc/valkey/valkey.conf:ro
      - ./certs:/certs:ro
    healthcheck:
      test: ["CMD", "valkey-cli", "--user", "{USER}", "--pass", "{PASSWORD}", "--no-auth-warning", "ping"]
      interval: 2s
      retries: 60

  rustfs:
    image: {RUSTFS_IMAGE}{user}
    environment:{rustfs_env}
    ports: ["127.0.0.1:{S3_PORT}:9000"]
    volumes:
      - {s3_data}:/data
    healthcheck:
      test: ["CMD-SHELL", "curl -fsS http://localhost:9000/health >/dev/null"]
      interval: 2s
      retries: 60

  rustfs-tls:
    image: {RUSTFS_IMAGE}{user}
    environment:{rustfs_env}
      RUSTFS_TLS_PATH: /certs/rustfs
    ports: ["127.0.0.1:{S3_TLS_PORT}:9000"]
    volumes:
      - {s3_tls_data}:/data
      - ./certs:/certs:ro
    healthcheck:
      test: ["CMD-SHELL", "curl -fsSk https://localhost:9000/health >/dev/null"]
      interval: 2s
      retries: 60
{named_volumes}"""


def run(*args: str, capture: bool = False) -> str:
    print("+", " ".join(args), flush=True)
    result = subprocess.run(args, check=True, text=True, stdout=subprocess.PIPE if capture else None)
    return result.stdout or ""


def compose(*args: str, capture: bool = False) -> str:
    return run("docker", "compose", "-f", str(COMPOSE), *args, capture=capture)


def check_tools() -> list[str]:
    if shutil.which("docker") is None:
        sys.exit("docker not found on PATH")
    try:
        subprocess.run(["docker", "compose", "version"], check=True, capture_output=True)
        info = subprocess.run(
            ["docker", "info", "--format", "{{json .SecurityOptions}}"], check=True, capture_output=True
        )
        return json.loads(info.stdout) or []
    except subprocess.CalledProcessError:
        sys.exit("docker compose is missing or the Docker daemon is not running")


def stop(delete_volumes: bool = False) -> None:
    """`down` keeps all data; only `up` passes delete_volumes to start from scratch."""
    if COMPOSE.exists():
        compose("down", "--remove-orphans", *(["--volumes"] if delete_volumes else []))


def wipe(rootless: bool) -> None:
    """Deletes old data and certificates under .backend."""
    # PostgreSQL and Valkey drop privileges and leave private directories owned by
    # subordinate IDs. Only container root can traverse them on the next startup.
    if rootless and DATA.exists():
        run(
            "docker", "run", "--rm", "--user", "0:0", "-v", f"{DATA}:/wipe",
            "--entrypoint", "rm", PG_IMAGE, "-rf", *(f"/wipe/{name}" for name in SERVICES),
        )
    for name in SERVICES:
        if (DATA / name).exists():
            shutil.rmtree(DATA / name)
        (DATA / name).mkdir(parents=True)
    if CERTS.exists():
        shutil.rmtree(CERTS)
    CERTS.mkdir(parents=True)


def make_certs(identity: str | None) -> None:
    (CERTS / "server.ext").write_text(SERVER_EXT)
    user = ["--user", identity] if identity else []
    run("docker", "run", "--rm", *user, "-v", f"{CERTS}:/certs", "--entrypoint", "sh", PG_IMAGE, "-c", CERT_SCRIPT)


def check_versions() -> None:
    pg = compose("exec", "-T", "postgres", "postgres", "--version", capture=True)
    valkey = compose("exec", "-T", "valkey", "valkey-server", "--version", capture=True)
    if f"PostgreSQL) {PG_MAJOR}." not in pg:
        sys.exit(f"expected PostgreSQL {PG_MAJOR}, got: {pg.strip()}")
    if f"v={VALKEY_VERSION} " not in valkey:
        sys.exit(f"expected Valkey {VALKEY_VERSION}, got: {valkey.strip()}")
    print(pg.strip(), "|", valkey.strip())


def tls_context(ca: Path) -> ssl.SSLContext:
    context = ssl.create_default_context(cafile=str(ca))
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    return context


def check_valkey_tls(ca: Path) -> None:
    # Proves the CA and SAN work for a verifying client before the tests depend on them.
    context = tls_context(ca)
    with socket.create_connection(("localhost", VALKEY_TLS_PORT), timeout=10) as raw:
        with context.wrap_socket(raw, server_hostname="localhost") as tls:
            tls.sendall(f"AUTH {USER} {PASSWORD}\r\nPING\r\n".encode())
            reply = b""
            while reply.count(b"\r\n") < 2:
                chunk = tls.recv(64)
                if not chunk:
                    break
                reply += chunk
    assert reply == b"+OK\r\n+PONG\r\n", reply


def create_bucket(endpoint: str, context: ssl.SSLContext | None = None) -> None:
    """PUT Bucket with a minimal SigV4 signature (stdlib only)."""
    host = endpoint.split("://", 1)[1]
    now = datetime.datetime.now(datetime.timezone.utc)
    amz_date, day = now.strftime("%Y%m%dT%H%M%SZ"), now.strftime("%Y%m%d")
    empty = hashlib.sha256(b"").hexdigest()
    signed = "host;x-amz-content-sha256;x-amz-date"
    canonical = f"PUT\n/{S3_BUCKET}\n\nhost:{host}\nx-amz-content-sha256:{empty}\nx-amz-date:{amz_date}\n\n{signed}\n{empty}"
    scope = f"{day}/{S3_REGION}/s3/aws4_request"
    to_sign = f"AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{hashlib.sha256(canonical.encode()).hexdigest()}"
    key = f"AWS4{S3_SECRET_KEY}".encode()
    for part in (day, S3_REGION, "s3", "aws4_request"):
        key = hmac.new(key, part.encode(), hashlib.sha256).digest()
    signature = hmac.new(key, to_sign.encode(), hashlib.sha256).hexdigest()
    request = urllib.request.Request(f"{endpoint}/{S3_BUCKET}", method="PUT", headers={
        "x-amz-date": amz_date,
        "x-amz-content-sha256": empty,
        "Authorization": f"AWS4-HMAC-SHA256 Credential={S3_ACCESS_KEY}/{scope}, SignedHeaders={signed}, Signature={signature}",
    })
    try:
        urllib.request.urlopen(request, context=context, timeout=30).close()
    except urllib.error.HTTPError as error:
        sys.exit(f"creating bucket on {endpoint} failed: {error.code} {error.read()[:300]!r}")


def env_values(ca: Path) -> dict[str, str]:
    ca_path = ca.as_posix()
    pg = f"port={PG_PORT} user={USER} password={PASSWORD} dbname={USER}"
    return {
        "STUDIOFS_S3_ENDPOINT": f"http://127.0.0.1:{S3_PORT}",
        "STUDIOFS_S3_HTTPS_ENDPOINT": f"https://localhost:{S3_TLS_PORT}",
        "STUDIOFS_S3_ACCESS_KEY": S3_ACCESS_KEY,
        "STUDIOFS_S3_SECRET_KEY": S3_SECRET_KEY,
        "STUDIOFS_S3_BUCKET": S3_BUCKET,
        "STUDIOFS_S3_REGION": S3_REGION,
        "STUDIOFS_TEST_PG_DSN": f"host=127.0.0.1 {pg} sslmode=disable",
        "STUDIOFS_TEST_PG_TLS_DSN": f"host=localhost {pg} sslmode=require",
        "STUDIOFS_TEST_REDIS_URL": f"redis://{USER}:{PASSWORD}@127.0.0.1:{VALKEY_PORT}/0",
        # RedisEndpoint splits the query on `&` and percent-decodes the value.
        "STUDIOFS_TEST_REDIS_TLS_URL": f"rediss://{USER}:{PASSWORD}@localhost:{VALKEY_TLS_PORT}/0"
        f"?tls_ca_file={urllib.parse.quote(ca_path, safe='/:')}",
        "STUDIOFS_TLS_CA_FILE": ca_path,
    }


def render_env(old: str, values: dict[str, str]) -> str:
    """Replace the managed block; comment out other active lines for the same keys (first one wins in dotenvy)."""
    kept, inside = [], False
    for line in old.splitlines():
        if line.strip() == BEGIN:
            inside = True
        elif line.strip() == END:
            inside = False
        elif not inside:
            key = line.split("=", 1)[0].strip().removeprefix("export ").strip()
            kept.append(DISABLED + line if "=" in line and key in values else line)
    while kept and not kept[-1].strip():
        kept.pop()
    # dotenvy stops parsing at an unquoted value with spaces (the keyword DSNs).
    block = [BEGIN, *(f'{k}="{v}"' for k, v in values.items()), END]
    return "\n".join([*kept, "", *block]).lstrip("\n") + "\n"


def write_env(values: dict[str, str], env_file: Path = ENV_FILE) -> bool:
    """Rewrites `.env` only when its content changes; only then saves the old copy to `.env.bak`."""
    old = env_file.read_text() if env_file.exists() else ""
    new = render_env(old, values)
    if new == old:
        return False
    if old:
        # .env may hold real credentials, so the backup is owner-only (copyfile keeps no mode).
        # A fresh O_EXCL create applies 0600; an existing file would keep its old mode.
        bak = env_file.with_name(".env.bak")
        bak.unlink(missing_ok=True)
        with os.fdopen(os.open(bak, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as out:
            out.write(old)
    env_file.write_text(new)
    return True


def up() -> None:
    options = check_tools()
    identity = bind_user(options)
    stop(delete_volumes=True)
    wipe(is_rootless(options))
    COMPOSE.write_text(compose_yaml(identity))
    (BACKEND / "valkey.conf").write_text(VALKEY_CONF)
    compose("pull")
    make_certs(identity)
    compose("up", "-d", "--wait", "--wait-timeout", "180")
    check_versions()
    ca = CERTS / "ca.crt"
    check_valkey_tls(ca)
    create_bucket(f"http://127.0.0.1:{S3_PORT}")
    create_bucket(f"https://localhost:{S3_TLS_PORT}", tls_context(ca))
    if write_env(env_values(ca)):
        print(f"Local backend is up; updated {ENV_FILE} (previous copy: .env.bak).")
    else:
        print(f"Local backend is up; {ENV_FILE} is already current (.env.bak untouched).")


def self_test() -> None:
    if sys.platform.startswith("linux"):
        assert bind_user(["name=seccomp"]) == f"{os.getuid()}:{os.getgid()}"
        identity = bind_user(["name=seccomp,profile=builtin", "name=rootless"])
        assert identity == "0:0", identity
        assert compose_yaml(identity).count('user: "0:0"') == len(SERVICES)
    else:
        assert "    user:" not in compose_yaml(bind_user([]))

    values = {"A": "1", "B": "2"}
    once = render_env("X=0\nA=old\n# A=comment\n", values)
    assert once == f'X=0\n{DISABLED}A=old\n# A=comment\n\n{BEGIN}\nA="1"\nB="2"\n{END}\n', once
    assert render_env(once, values) == once, "re-render must be stable"
    with tempfile.TemporaryDirectory() as tmp:
        env, bak = Path(tmp) / ".env", Path(tmp) / ".env.bak"
        env.write_text("X=0\n")
        assert write_env(values, env) and bak.read_text() == "X=0\n"
        assert not write_env(values, env), "unchanged .env must not be rewritten"
        assert bak.read_text() == "X=0\n", "an unchanged run must keep the original .env.bak"
        assert write_env({"A": "9"}, env) and bak.read_text() != "X=0\n"
        if os.name == "posix":
            # .env can hold real credentials: the backup must be owner-only even when an
            # older, wider .env.bak already exists and the umask would allow more.
            bak.chmod(0o644)
            assert write_env({"A": "10"}, env)
            assert bak.stat().st_mode & 0o777 == 0o600, oct(bak.stat().st_mode)
    url = env_values(Path("C:/a&b %/ca.crt"))["STUDIOFS_TEST_REDIS_TLS_URL"]
    assert url.endswith("/0?tls_ca_file=C:/a%26b%20%25/ca.crt"), url


if __name__ == "__main__":
    command = sys.argv[1] if len(sys.argv) > 1 else "up"
    {"up": up, "down": lambda: (check_tools(), stop()), "self-test": self_test}.get(
        command, lambda: sys.exit("usage: local-backend.py [up|down|self-test]")
    )()
