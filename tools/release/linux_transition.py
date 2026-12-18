"""Exercise manual replacement and prepare the updater's wrong-ABI control."""
import hashlib
import io
import json
import os
import platform
import sys
import tarfile
from pathlib import Path

import linux_runtime as runtime


def wrong_abi_archive(directory, archive, wrong):
    # Preserve the selected variant's manifest, with valid hashes for the
    # opposite ELF. Only inspection of the payload can reject this package.
    directory.mkdir(exist_ok=True)
    output = directory / archive.name
    with tarfile.open(archive) as source, tarfile.open(output, "w:gz") as dest:
        for member in source:
            data = source.extractfile(member).read() if member.isfile() else None
            if member.name.endswith("/studiofs"):
                data = wrong
            elif member.name.endswith("/BUILD-INFO.json"):
                info = json.loads(data)
                info["binary_sha256"] = hashlib.sha256(wrong).hexdigest()
                data = json.dumps(info).encode()
            if data is not None:
                member.size = len(data)
            dest.addfile(member, io.BytesIO(data) if data is not None else None)
    digest = hashlib.sha256(output.read_bytes()).hexdigest()
    Path(str(output) + ".sha256").write_text(f"{digest}  {output.name}\n")


def main(commit):
    variants = json.loads(Path(__file__).with_name("linux-packages.json").read_text())
    abi = os.environ["TRANSITION_ABI"]
    variant = variants[abi]
    version = os.environ["TRANSITION_VERSION"]
    installed = Path(os.environ["TRANSITION_CANDIDATE"])
    stage = installed.with_suffix(".new")
    assets = Path(os.environ["TRANSITION_ASSETS"])
    negative = Path(os.environ["TRANSITION_NEGATIVE"])
    arch = platform.machine()
    wrong = runtime.extract(assets, arch, variants["4" if abi == "3" else "3"], version, commit)
    archive = assets / f"studiofs-{version}-{arch}-linux-gnu{variant['suffix']}.tar.gz"
    wrong_abi_archive(negative, archive, wrong)

    def install(directory):
        data = runtime.extract(directory, arch, variant, version, commit)
        stage.write_bytes(data)
        stage.chmod(0o755)
        runtime.check_elf(runtime.run("readelf", "-h", stage),
                          runtime.run("readelf", "-dW", stage),
                          runtime.run("readelf", "-VW", stage), arch, variant["linux"])
        runtime.require(runtime.run(stage, "--version") == "studiofs " + version, "bad staged version")
        runtime.run(stage, "--help")
        stage.replace(installed)
        runtime.require(installed.read_bytes() == data, "wrong installed hash")

    original = hashlib.sha256(installed.read_bytes()).digest()
    try:
        install(negative)
    except ValueError as error:
        if str(error) != "wrong or missing libfuse3 SONAME":
            raise
    else:
        raise AssertionError("installed wrong ABI")
    runtime.require(hashlib.sha256(installed.read_bytes()).digest() == original, "changed original")
    runtime.require(runtime.run(installed, "--version") == "studiofs 0.3.0", "original cannot launch")
    install(assets)
    runtime.run("sha256sum", installed)
    runtime.require(runtime.run(installed, "--version") == "studiofs " + version, "bad installed version")


if __name__ == "__main__":
    main(sys.argv[1])
