"""Verify one exact archive in a stock runtime container, without Cargo."""
import hashlib
import json
import os
import platform
import re
import subprocess
import sys
import tarfile
import tempfile
from pathlib import Path


def require(condition, message):
    if not condition:
        raise ValueError(message)


def run(*args):
    output = subprocess.check_output(args, text=True, env=dict(os.environ, LC_ALL="C", LD_BIND_NOW="1"))
    print(output.strip())
    return output.strip()


def check_elf(header, dynamic, versions, arch, requirements):
    machine = {"x86_64": "Advanced Micro Devices X86-64", "aarch64": "AArch64"}[arch]
    require(machine in header, "wrong ELF architecture")
    libraries = re.findall(r"Shared library: \[(.*?)\]", dynamic)
    require([lib for lib in libraries if lib.startswith("libfuse")] == [requirements["fuse_soname"]],
            "wrong or missing libfuse3 SONAME")
    require(not any(lib.startswith(("libgtk-", "libgdk-", "libglib-", "libgobject-", "libgio-",
                                    "libappindicator", "libayatana-appindicator", "libxdo.")) for lib in libraries),
            "unexpected graphical dependencies")
    for namespace in ("GLIBC", "FUSE"):
        names = re.findall(r"Name: " + namespace + r"_(\S*)", versions)
        limit = requirements[namespace.lower() + "_min"]
        require(names and max(map(version_tuple, names)) <= version_tuple(limit),
                f"missing or incompatible {namespace} requirements for {limit}")
        if namespace == "FUSE":
            require(((3, 12, 0) in map(version_tuple, names)) == requirements["hard_worker_limit"],
                    "unexpected worker API")


def version_tuple(value):
    require(re.fullmatch(r"[0-9]+(?:\.[0-9]+){1,2}", value), f"invalid Linux version {value}")
    parts = tuple(map(int, value.split(".")))
    require(max(parts) <= 0xffffffff, f"invalid Linux version {value}")
    return parts + (0,) * (3 - len(parts))


def extract(directory, arch, variant, version, commit):
    root = f"studiofs-{version}-{arch}-linux-gnu{variant['suffix']}"
    archive = directory / (root + ".tar.gz")
    digest = hashlib.sha256(archive.read_bytes()).hexdigest()
    print(digest, archive)
    require(Path(str(archive) + ".sha256").read_text().strip() == f"{digest}  {archive.name}",
            "archive checksum or filename mismatch")
    with tarfile.open(archive, "r:gz") as tar:
        def member(name):
            entries = [m for m in tar if m.name == root + "/" + name]
            require(len(entries) == 1 and entries[0].isfile(), "bad archive member " + name)
            return tar.extractfile(entries[0]).read()

        info = json.loads(member("BUILD-INFO.json"))
        data = member("studiofs")
    for key, expected in dict(version=version, target=arch + "-unknown-linux-gnu",
                              linux=variant["linux"], source_commit=commit,
                              binary_sha256=hashlib.sha256(data).hexdigest()).items():
        require(info[key] == expected, "BUILD-INFO mismatch for " + key)
    return data


def check_os(image, distro, version):
    if image == "rockylinux:9":
        require(distro == "rocky" and re.fullmatch(r"9\.[0-9]+", version)
                and version_tuple(version) >= (9, 4, 0), "expected supported Rocky 9.x")
    elif image == "rockylinux/rockylinux:9.4":
        require((distro, version) == ("rocky", "9.4"), "expected Rocky 9.4")
    else:
        require(image == f"ubuntu:{version}" and distro == "ubuntu", "wrong Ubuntu runtime")


def main(directory, arch, abi, version, commit, ref_type, image):
    os_release = Path("/etc/os-release").read_text()
    print(os_release, platform.machine())
    release = dict(line.split("=", 1) for line in os_release.splitlines()
                   if "=" in line)
    check_os(image, release["ID"].strip('"'), release["VERSION_ID"].strip('"'))
    require(platform.machine() == arch, "wrong runtime architecture")
    variant = json.loads(Path(__file__).with_name("linux-packages.json").read_text())[abi]
    data = extract(Path(directory), arch, variant, version, commit)
    with tempfile.TemporaryDirectory() as tmp:
        binary = Path(tmp) / "studiofs"
        binary.write_bytes(data)
        binary.chmod(0o755)
        run("sha256sum", binary)
        header = run("readelf", "-h", binary)
        dynamic = run("readelf", "-dW", binary)
        versions = subprocess.check_output(["readelf", "-VW", binary], text=True)
        print("\n".join(line for line in versions.splitlines() if "Name:" in line))
        check_elf(header, dynamic, versions, arch, variant["linux"])
        run("getconf", "GNU_LIBC_VERSION")
        run("ldd", binary)
        reported = run(binary, "--version")
        exact = "studiofs " + version
        require(reported == exact or (ref_type != "tag" and reported.startswith(exact + "-dev.")
                                       and reported.endswith(f"({commit[:8]})")), "wrong CLI version")
        run(binary, "--help")
        print("PASS startup", arch, abi, commit)


if __name__ == "__main__":
    main(*sys.argv[1:])
