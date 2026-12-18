"""User-local StudioFS installer. Requires only native Python 3.9+ and platform runtimes."""
import argparse
import ctypes
import hashlib
import io
import json
import os
import platform
import re
import shutil
import stat
import subprocess
import sys
import sysconfig
import tarfile
import tempfile
import urllib.request
import zipfile
from contextlib import contextmanager
from pathlib import Path

if __package__:
    from .linux_runtime import check_elf, require, version_tuple
else:
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    from linux_runtime import check_elf, require, version_tuple

MATRIX = json.loads(Path(__file__).with_name("linux-packages.json").read_text())
MAX = 256 * 1024 * 1024
REPO = "valandreev/studiofs-cli"
NUMBER = r"(?:0|[1-9][0-9]*)"
VERSION = rf"{NUMBER}\.{NUMBER}\.{NUMBER}"
SEPARATE = "Keep the existing executable and use --dir with a separate empty folder for a fresh install."
LINUX_HELP = "Install fuse3 and binutils (also fuse3-libs on Rocky). Never alias FUSE ABIs."


class ReleaseRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        require(req.host == "github.com" and re.match(
            r"https://(?:release-assets|objects)\.githubusercontent\.com/github-production-release-asset/",
            newurl), "unexpected GitHub redirect")
        return super().redirect_request(req, fp, code, msg, headers, newurl)


def limited(stream, limit):
    data = stream.read(limit + 1)
    require(len(data) <= limit, "release file too large")
    return data


def fetch(url, limit):
    with urllib.request.build_opener(ReleaseRedirect).open(url, timeout=60) as response:
        return limited(response, limit)


def latest():
    stable = {}
    page = 1
    while True:
        releases = json.loads(fetch(f"https://api.github.com/repos/{REPO}/releases?per_page=100&page={page}",
                                    16 * 1024 * 1024))
        for release in releases:
            tag = release["tag_name"]
            if not release["draft"] and not release["prerelease"] and re.fullmatch("v" + VERSION, tag):
                stable[tuple(map(int, tag[1:].split(".")))] = release
        if len(releases) < 100:
            break
        page += 1
    require(stable, "No stable StudioFS release found")
    return stable[max(stable)]


def select_abi(distro, version, needed):
    if needed is not None:
        libs = re.findall(r"\[(libfuse[^\]]*)\]", needed)
        for abi, variant in MATRIX.items():
            if libs == [variant["linux"]["fuse_soname"]]:
                return abi
        raise ValueError("Cannot identify a single supported FUSE ABI in the existing executable")
    if distro == "ubuntu" and version in ("24.04", "26.04"):
        return "4" if version == "26.04" else "3"
    if distro == "rocky" and re.fullmatch(r"9\.[0-9]+", version) and version_tuple(version) >= (9, 4, 0):
        return "3"
    raise ValueError("Fresh Linux installs require Ubuntu 24.04/26.04 or Rocky 9.4+ (9.x)")


def output(*args):
    try:
        return subprocess.check_output(args, text=True, timeout=30,
                                       env=dict(os.environ, LC_ALL="C", LD_BIND_NOW="1")).strip()
    except subprocess.CalledProcessError as error:
        if platform.system() == "Windows" and error.returncode & 0xffffffff == 0xc0000135:
            raise ValueError("Missing DLL. Check native Visual C++ Redistributable and WinFsp 2026+") from None
        raise


def windows_arch():
    kernel = ctypes.windll.kernel32
    process, native = ctypes.c_ushort(), ctypes.c_ushort()
    require(hasattr(kernel, "IsWow64Process2") and
            kernel.IsWow64Process2(ctypes.c_void_p(-1), ctypes.byref(process), ctypes.byref(native))
            and not process.value and sys.maxsize > 2**32
            and sysconfig.get_platform() == {0x8664: "win-amd64", 0xaa64: "win-arm64"}.get(native.value),
            "Use native x64 or ARM64 Python on supported Windows")
    return "x86_64" if native.value == 0x8664 else "aarch64"


def windows_system_directory():
    buffer = ctypes.create_unicode_buffer(32768)
    size = ctypes.windll.kernel32.GetSystemDirectoryW(buffer, len(buffer))
    require(0 < size < len(buffer), "Cannot locate Windows system directory")
    return Path(buffer.value)


def windows_requirements(arch):
    dll = "winfsp-x64.dll" if arch == "x86_64" else "winfsp-a64.dll"
    roots = [os.environ.get(k) for k in ("ProgramFiles(x86)", "ProgramFiles")]
    paths = [Path(root) / "WinFsp/bin" / dll for root in roots if root]
    try:
        ctypes.WinDLL(str(windows_system_directory() / "vcruntime140.dll"), winmode=0x800)  # LOAD_LIBRARY_SEARCH_SYSTEM32
    except OSError:
        raise ValueError(f"Install Microsoft's Visual C++ Redistributable for {arch}") from None
    try:
        ctypes.WinDLL(str(next(p for p in paths if p.is_file())))
    except (StopIteration, OSError):
        raise ValueError(f"Install WinFsp 2026+ for {arch} from https://winfsp.dev/ and restart") from None


def check_fuse(req):
    try:
        version = ctypes.CDLL(req["fuse_soname"]).fuse_pkgversion
        version.restype = ctypes.c_char_p
        require(version_tuple(version().decode()) >= version_tuple(req["fuse_min"]),
                "Need FUSE >= " + req["fuse_min"] + ". " + LINUX_HELP)
    except (AttributeError, OSError):
        raise ValueError(req["fuse_soname"] + " unavailable. " + LINUX_HELP) from None


def host(existing):
    system = platform.system()
    machine = platform.machine().lower()
    arch = windows_arch() if system == "Windows" else {"amd64": "x86_64", "arm64": "aarch64"}.get(machine, machine)
    require(arch in ("x86_64", "aarch64"), "Use native x64 or ARM64 Python and OS")
    abi = None
    if system == "Windows":
        windows_requirements(arch)
    elif system == "Darwin":
        require(arch == "aarch64", "Use Apple Silicon with native Python. Intel macOS is unsupported")
        require(Path("/usr/local/lib/libfuse.2.dylib").is_file() and
                Path("/Library/Filesystems/macfuse.fs").is_dir(),
                "Install macFUSE from https://macfuse.github.io/ and complete system approval")
    elif system == "Linux":
        require(shutil.which("fusermount3") and Path("/usr/bin/readelf").is_file(), LINUX_HELP)
        release = dict(line.split("=", 1) for line in Path("/etc/os-release").read_text().splitlines()
                       if "=" in line)
        distro = release["ID"].strip('"')
        version = release["VERSION_ID"].strip('"')
        if existing:
            try:
                dynamic = output("/usr/bin/readelf", "-dW", existing)
                needed = "\n".join(line for line in dynamic.splitlines() if "(NEEDED)" in line)
                abi = select_abi(distro, version, needed)
            except (OSError, ValueError, subprocess.SubprocessError) as error:
                raise ValueError(f"{error}. {SEPARATE}") from error
        else:
            abi = select_abi(distro, version, None)
        req = MATRIX[abi]["linux"]
        libc = os.confstr("CS_GNU_LIBC_VERSION") or ""
        require(libc.startswith("glibc ") and version_tuple(libc.split()[1]) >= version_tuple(req["glibc_min"]),
                "Use a distribution with glibc >= " + req["glibc_min"])
        try:
            check_fuse(req)
        except ValueError as error:
            if existing:
                raise ValueError(f"{error}. {SEPARATE}") from error
            raise
        if not req["hard_worker_limit"]:
            print("ABI 3 rejects STUDIOFS_LINUX_FUSE_WORKER_THREADS. Idle limits alone can raise peak memory.")
            require("STUDIOFS_LINUX_FUSE_WORKER_THREADS" not in os.environ,
                    "Keep your current build if a hard worker cap is required")
    else:
        raise ValueError("Supported systems are Windows, macOS and GNU/Linux")
    return system, arch, abi


def check_image(path, system, arch, abi):
    if system == "Linux":
        elf = output("/usr/bin/readelf", "-h", "-d", "-V", "-W", path)
        check_elf(elf, elf, elf, arch, MATRIX[abi]["linux"])
    elif system == "Windows":
        with path.open("rb") as stream:
            header = stream.read(64)
            stream.seek(int.from_bytes(header[60:64], "little"))
            machine = b"\x64\x86" if arch == "x86_64" else b"\x64\xaa"
            require(header.startswith(b"MZ") and stream.read(6) == b"PE\0\0" + machine,
                    "wrong Windows architecture")
    else:
        with path.open("rb") as stream:
            require(stream.read(8) == bytes.fromhex("cffaedfe0c000001"), "wrong Mach-O architecture")


def unpack(data, root, exe):
    def member(name, limit):
        path = root + "/" + name
        if exe.endswith(".exe"):
            matches = [m for m in archive.infolist() if m.filename == path]
            require(len(matches) == 1 and stat.S_IFMT(matches[0].external_attr >> 16) in (0, stat.S_IFREG),
                    "invalid ZIP member " + name)
            stream = archive.open(matches[0])
        else:
            matches = [m for m in archive if m.name == path]
            require(len(matches) == 1 and matches[0].isfile(), "invalid tar member " + name)
            stream = archive.extractfile(matches[0])
        with stream:
            return limited(stream, limit)

    source = io.BytesIO(data)
    with (zipfile.ZipFile(source) if exe.endswith(".exe") else tarfile.open(fileobj=source, mode="r:gz")) as archive:
        return json.loads(member("BUILD-INFO.json", 65536)), member(exe, MAX)


def digest(data):
    return hashlib.sha256(data).hexdigest()


def current(path):
    require(not path.is_symlink() and (not path.exists() or path.is_file()), "Unsafe destination")
    if path.exists():
        with path.open("rb") as stream:
            return digest(limited(stream, MAX))
    return None


@contextmanager
def activation_lock(directory):
    # Replacement changes the executable inode. Keep a stable lock identity.
    busy = "Cannot activate while another installer is running. Please retry."
    if os.name != "nt":
        import fcntl

        # Exclusive flock on NFS can require a writable file descriptor.
        # Never unlink the file here, since another process can have it open.
        flags = os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK
        fd = os.open(directory / ".studiofs-install.lock", flags, 0o600)
        try:
            require(stat.S_ISREG(os.fstat(fd).st_mode), "Invalid installer lock file")
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as error:
                raise ValueError(busy) from error
            yield
        finally:
            os.close(fd)
        return

    from ctypes import wintypes

    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.CreateMutexW.argtypes = (ctypes.c_void_p, wintypes.BOOL, wintypes.LPCWSTR)
    kernel.CreateMutexW.restype = wintypes.HANDLE
    kernel.WaitForSingleObject.argtypes = (wintypes.HANDLE, wintypes.DWORD)
    kernel.WaitForSingleObject.restype = wintypes.DWORD
    kernel.ReleaseMutex.argtypes = kernel.CloseHandle.argtypes = (wintypes.HANDLE,)
    info = directory.stat()
    name = rf"Global\StudioFS-Install-{info.st_dev}-{info.st_ino}"
    handle = kernel.CreateMutexW(None, False, name)
    if not handle:
        raise ctypes.WinError(ctypes.get_last_error())
    try:
        result = kernel.WaitForSingleObject(handle, 0)
        if result == 0xFFFFFFFF:  # WAIT_FAILED
            raise ctypes.WinError(ctypes.get_last_error())
        require(result in (0, 0x80), busy)  # Acquired or abandoned by a dead owner.
        try:
            yield
        finally:
            kernel.ReleaseMutex(handle)
    finally:
        kernel.CloseHandle(handle)


def install(directory, expected, assets, version):
    exe = "studiofs.exe" if platform.system() == "Windows" else "studiofs"
    destination = directory / exe
    old = current(destination)
    require(expected is None or expected.lower() == old, "existing file hash changed")
    system, arch, abi = host(destination if old else None)
    if not assets:
        release = latest()
        version = release["tag_name"][1:]
    require(re.fullmatch(VERSION, version), "Expected a stable version such as 0.3.1")
    suffix = {"Linux": "unknown-linux-gnu", "Darwin": "apple-darwin", "Windows": "pc-windows-msvc"}[system]
    target = arch + "-" + suffix
    root = f"studiofs-{version}-" + target.replace("-unknown-", "-").removesuffix("-msvc")
    if abi:
        root += MATRIX[abi]["suffix"]
    filename = root + (".zip" if system == "Windows" else ".tar.gz")

    def read(name, limit):
        if assets:
            with (assets / name).open("rb") as stream:
                return limited(stream, limit)
        require(name in [a["name"] for a in release["assets"]], "Release missing " + name)
        return fetch(f"https://github.com/{REPO}/releases/download/v{version}/{name}", limit)

    checksum = read(filename + ".sha256", 1024).decode().rstrip()
    data = read(filename, MAX)
    require(checksum == f"{digest(data)}  {filename}", "archive checksum or filename mismatch")
    info, binary = unpack(data, root, exe)
    wanted = dict(version=version, target=target, binary_sha256=digest(binary))
    if abi:
        wanted["linux"] = MATRIX[abi]["linux"]
    for key, value in wanted.items():
        require(json.dumps(info[key], sort_keys=True) == json.dumps(value, sort_keys=True),
                "BUILD-INFO mismatch for " + key)
    require(binary and (old is None or expected or old == digest(binary)),
            "Refusing to replace existing file. Verify its origin and supply its SHA-256 explicitly.")
    if old and old != wanted["binary_sha256"]:
        # Only run an existing file after the caller has explicitly trusted its hash.
        require(current(destination) == old, "existing executable changed")
        try:
            banner = output(destination, "--version")
        except (OSError, ValueError, subprocess.SubprocessError) as error:
            raise ValueError(f"Cannot run existing executable: {error}. {SEPARATE}") from error
        source = rf"-dev\.(?:{NUMBER}|unknown)(?:-dirty)? \((?:[0-9a-f]{{8,40}}|unknown)\)"
        previous = re.fullmatch(rf"studiofs ({VERSION})(?:{source})?", banner)
        require(previous and tuple(map(int, previous[1].split("."))) < tuple(map(int, version.split("."))),
                "Refusing to replace an unknown, same-version or newer existing executable. " + SEPARATE)
    directory.mkdir(parents=True, exist_ok=True)
    staging = tempfile.TemporaryDirectory(dir=directory, prefix=".studiofs-install-")
    tmp = staging.name
    activated = False
    try:
        stage = Path(tmp) / exe
        stage.write_bytes(binary)
        stage.chmod(0o755)
        check_image(stage, system, arch, abi)
        require(output(stage, "--version") == "studiofs " + version, "wrong executable version")
        with activation_lock(directory):
            require(current(stage) == wanted["binary_sha256"] and current(destination) == old,
                    "Executable changed during installation")
            if old is None:
                os.link(stage, destination)  # Exclusive creation, even with concurrent installers.
            elif old != wanted["binary_sha256"] or not os.access(destination, os.X_OK):
                try:
                    os.replace(stage, destination)
                except OSError as error:
                    raise ValueError(f"Cannot replace {destination}. Please unmount volumes, close StudioFS "
                                     f"and check folder permissions: {error}") from error
            require(current(destination) == wanted["binary_sha256"], "Installed executable hash mismatch")
            activated = True
    finally:
        try:
            staging.cleanup()
        except OSError as error:
            status = "Installed and verified" if activated else "Installation incomplete"
            print(f"Warning: {status}, staging cleanup failed for {tmp}: {error}", file=sys.stderr)
    print(f"studiofs {version} installed at {destination}\nSHA-256 {wanted['binary_sha256']}")
    found = shutil.which(exe)
    if not found:
        print(f"Add {directory} to your user PATH.")
    elif os.path.realpath(found) != os.path.realpath(destination):
        print(f"Warning: PATH selects {found}. Use {destination} or put {directory} first.", file=sys.stderr)


def main():
    if sys.version_info < (3, 9):
        sys.exit("Install native Python 3.9 or later.")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dir", type=Path)
    parser.add_argument("--replace-sha256", help="hash of an existing trusted StudioFS executable")
    parser.add_argument("--assets", type=Path, help="trusted local candidate folder instead of GitHub")
    parser.add_argument("--version", help="local candidate version without v")
    args = parser.parse_args()
    if bool(args.assets) != bool(args.version) or (args.assets and not args.dir):
        parser.error("Local testing requires --assets, --version and --dir together")
    try:
        install((args.dir or Path.home() / ".local/bin").absolute(), args.replace_sha256, args.assets, args.version)
    except (ValueError, KeyError, OSError, subprocess.SubprocessError, tarfile.TarError, zipfile.BadZipFile) as error:
        sys.exit(f"Installation failed: {error}. Check platform libraries and release files.")


if __name__ == "__main__":
    main()
