"""Manual, one-time capture. Only tagged crates may produce these objects."""
import hashlib, json, os, subprocess, tempfile, zipfile
from pathlib import Path

repo = Path(__file__).resolve().parents[2]
dest = repo / "crates/studiofs-data/tests/fixtures/cross-release"
pins = [
    ("v0.2.0", "b615480240a7b5cdac3e2c0e9669c3ad95016f61", "dded12951cd1c32fce190f9410fdc5db0176fc7d2118eb6c7a4af1f4a08b4017"),
    ("v0.2.4", "11547be0242b1d37e40e8edcc981ccd631c1c51e", "db6e56bbd3593982e97c24bf95938f0e706b1af3654235663bc4439fcc424084"),
]
uuid = "1a4c0fe2-8550-4892-952c-5ec26c0e0d8d"
example = """
use studiofs_data::crypto::{ObjectCipher, VolumeMasterKey};
fn main() {
    let mut data = vec![42u8; 2097289];
    let mut x = 17u64;
    for chunk in [2,12] {
        for b in &mut data[chunk*131072..(chunk+1)*131072] {
            x ^= x << 13; x ^= x >> 7; x ^= x << 17; *b = x as u8;
        }
    }
    std::fs::write("plain", &data).unwrap();
    let buf = ENCODE;
    let cipher = ObjectCipher::new(&VolumeMasterKey::from_bytes([0x42;32]), "UUID").unwrap();
    std::fs::write("sealed", cipher.encrypt_object(buf, "KEY", 1, FRAME 1).unwrap().to_bytes()).unwrap();
}
"""
if dest.exists():
    raise SystemExit("refusing to replace sealed fixtures")
(repo / "target").mkdir(exist_ok=True)
objects = {}
for i, (tag, commit, lock) in enumerate(pins, 1):
    with tempfile.TemporaryDirectory(dir=repo / "target") as tmp:
        root = Path(tmp)
        if subprocess.check_output(["git", "rev-parse", tag+"^{commit}"], cwd=repo).decode().strip() != commit:
            raise ValueError(tag)
        subprocess.run(["git", "-c", "core.autocrlf=false", "archive", "--format=zip", "-o", root/"src.zip", commit], cwd=repo, check=True)
        zipfile.ZipFile(root/"src.zip").extractall(root)
        if hashlib.sha256((root/"Cargo.lock").read_bytes()).hexdigest() != lock:
            raise ValueError("lock mismatch")
        key = f"sfs985/objects/0000/{i:016x}/0"
        encode = "studiofs_data::object::create_object_buffer(data.into()).unwrap()" if i == 1 else """{
            use studiofs_data::compression::*;
            let EncodedFragment::V3(buf) = compress_fragment_blocking(data.into(),
                studiofs_meta::trash::CompressionPolicy::zstd_default(),1).unwrap().fragment else { panic!("raw fallback") };
            buf
        }"""
        src = root/"crates/studiofs-data/examples/seal.rs"
        src.parent.mkdir(exist_ok=True)
        src.write_text(example.replace("ENCODE", encode).replace("UUID", uuid).replace("KEY", key).replace("FRAME", "" if i == 1 else "65536,"), encoding="utf8")
        subprocess.run(["cargo","run","--locked","-p","studiofs-data","--example","seal"], cwd=root,
                       env=dict(os.environ, CARGO_TARGET_DIR=str(repo/"target/seal-build")), check=True)
        plain = hashlib.sha256((root/"plain").read_bytes()).hexdigest()
        if plain != "6adb4f034a1a24be255deb86503e029c04c81c7c4f05231bcd20952d362fe24a":
            raise ValueError("wrong plaintext")
        objects[tag.replace(".", "")+".bin"] = ((root/"sealed").read_bytes(),
            dict(tag=tag, commit=commit, lock=lock, key=key, uuid=uuid, dummy="0x42 repeated 32 times",
                 key_id=1, sfec=1, stfs=i+1, frame_size=1048576 if i == 1 else 65536, plaintext_sha256=plain))
dest.mkdir(parents=True)
for name, (data, info) in objects.items():
    (dest/name).write_bytes(data)
    info["sha256"] = hashlib.sha256(data).hexdigest()
(dest/"manifest.json").write_text(json.dumps({n:v[1] for n,v in objects.items()}, indent=2)+"\n", encoding="utf8")
