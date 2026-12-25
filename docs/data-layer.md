# Data Layer

`studiofs-data` handles object I/O against S3-compatible storage and object encoding/decoding.

This document follows the canonical chunk/slice/payload-object vocabulary from
[local-first-rust-contract.md](./local-first-rust-contract.md).
The transparent remote-object encryption boundary is defined in
[encryption-at-rest-contract.md](./encryption-at-rest-contract.md).
Transport requirements for S3-compatible object storage and PostgreSQL are
defined in
[transport-encryption-contract.md](./transport-encryption-contract.md).
SFEC protects remote payload confidentiality and integrity at rest; TLS protects
credentials, metadata/key-material links, and network transport. TLS does not
replace SFEC and SFEC does not replace TLS.

## Responsibilities

- PUT/GET/DELETE/HEAD object operations via `opendal`.
- Object key generation and sharding based on chunk/object IDs.
- Object payload validation (xxh64 checksums).
- Read/write connection profile separation (`IoProfile`).
- Serve as the remote object-store boundary behind the VFS `CachedStore` pipeline.
- Hybrid cloud layout for chunks: one 16 MiB chunk is stored as four 4 MiB payload objects.
- Encrypting each remote payload fragment before S3-compatible storage upload.

## S3 Key Layout

### Volume Ownership Marker
```
<volume>/.studiofs-volume
```
- One small JSON object per volume name in a bucket, shared across all metadata
  backends: `{"uuid":"<volume-uuid>","name":"<volume>","backend":"postgres"|"redis"}`.
  It never contains credentials or DSNs.
- `studiofs init` atomically claims this key with a conditional create
  (`If-None-Match: *`) before writing metadata and refuses on any backend if a
  marker already exists.
- Writable `studiofs mount`, live `studiofs janitor`, `studiofs destroy`, and
  `studiofs umeta --endpoint/--bucket` verify the marker at startup (or claim a
  missing marker automatically for legacy volumes); read-only mounts only read
  the marker and never refuse when it is missing. The marker name must match
  its bucket entry and the UUID must match the volume. A malformed marker
  stops the operation. A backend migration can retain the original backend label.
- After `studiofs init` or a mount successfully verifies or claims the marker, it
  atomically writes a local `<volume>.marker-verified.json` record
  (`{"uuid","endpoint","bucket","principal_fingerprint"}`, where
  `principal_fingerprint` is a SHA-256 hash of the storage access key, never raw
  credentials) in the volume's local metadata directory. On a later mount,
  if the startup marker probe times out or fails with an S3 error (such as
  offline storage or a 403 from stale pre-rotation credentials), read-only
  mounts and writable mounts whose local record matches the current
  `uuid`+`endpoint`+`bucket`+`principal_fingerprint` warn and continue
  local-first; writable mounts without a matching local record refuse until S3
  is reachable.
- Full `studiofs destroy` requires the effective payload prefix to be
  `<volume>/objects/` on every metadata backend. It deletes that prefix first
  and removes `<volume>/.studiofs-volume` last.

Known limit: two concurrent full destroys of the same volume, with a new
same-name volume initialized between them, can remove the new volume's marker
and its `<volume>/objects/` on either backend. Do not run concurrent destroys of
one volume; this path is deliberately not fenced.

Files in StudioFS are split into fixed-size chunks (default 16 MiB). Each chunk is assigned a globally unique, sequential 64-bit object ID.

Remote storage uses a 4x4 hybrid scheme:

### Chunk Object Base Key
```
<volume>/objects/<ab>/<cd>/<object_id>
```
- `<ab>/<cd>`: First 4 hex characters of object ID for S3 partition distribution.

### Fragment Keys (4 fragments per payload object)
```
<volume>/objects/<ab>/<cd>/<object_id>/<block_index>
```
- `block_index`: `0..3`
- Each fragment stores an independent STFS object payload (typically up to 4 MiB raw payload + 30-byte header).
- Fragment writes/retries are independent, so network failures only retry the affected piece.
- Under the encryption-at-rest contract, each fragment remains the independent
  encryption unit. Object storage receives ciphertext for the complete STFS
  fragment object, and fetch decrypts before STFS header decode and checksum
  validation.

## Encrypted Object Envelope (SFEC v1)

Encrypted remote payload fragments use an outer `SFEC` envelope around the
unchanged inner `STFS` object bytes. Upload code still builds the normal STFS
buffer first; the encryption layer wraps those bytes before object-store PUT,
and fetch unwraps/decrypts before calling the existing STFS decoder.

The `SFEC` header uses fixed little-endian fields: magic `SFEC`, version `1`,
header length, algorithm id for `xchacha20poly1305-v1`, flags, active key id,
plaintext length, frame size, frame count, wrap nonce length, data nonce prefix
length, wrapped DEK length, then the variable wrap nonce, data nonce prefix,
and wrapped DEK bytes. Encrypted frames follow the header.

The raw serialized header bytes are part of the cryptographic boundary: the
encryption layer must authenticate them as AEAD associated data when wrapping
or unwrapping the data encryption key.

Writers that already hold encrypted frame bytes as `Bytes` should use the
chunked SFEC serializer so the object-store upload buffer can prepend the
header without copying the full ciphertext payload.

The default plaintext frame size is 1 MiB. The v1 parser validates the declared
header length, zero flags, non-zero key id, frame size, derived frame count,
ciphertext length, and rejects malformed trailing data instead of falling back
to plaintext object parsing. Key resolution for non-zero historical key ids
belongs to the decryption layer rather than the wire-format parser.

In the active mounted runtime, `CachedStore` owns local cache hits, local
payload staging, upload rereads, and runtime queueing. `DataStore` is the
remote object-store edge that `CachedStore`/VFS call for object download,
range reads, and eventual upload.

## Object Format (Version 2)

Objects are immutable and content-addressable by their sequential ID, not content hash (deduplication is removed in the current VFS architecture).

Every object consists of a **fixed 30-byte wire-format header** followed by the raw payload.
In-memory Rust struct layout can be larger due to alignment, but serialized bytes on disk/S3 are exactly 30 bytes.

### Header Layout
Little-endian encoding is used for all multi-byte fields.

```text
+------------------+
| Magic "STFS"     |  4 bytes
+------------------+
| Version          |  2 bytes (value: 2)
+------------------+
| Flags            |  2 bytes (ObjectFlags)
+------------------+
| Original Size    |  4 bytes (uncompressed size)
+------------------+
| Compressed Size  |  4 bytes (excluding header)
+------------------+
| Checksum         |  8 bytes (XXH64 of original data)
+------------------+
| Reserved         |  6 bytes (future use)
+------------------+
```

On write, object upload paths use `create_object_buffer` / `create_object_buffer_with_flags`
and an `opendal::Buffer` (`header` + payload chunks) to avoid copying full
payload-object buffers when prepending the fixed header.

On read, object decode accepts `opendal::Buffer` directly, parses the fixed header from a small stack buffer, and validates checksum incrementally across buffer chunks. Payload is returned as zero-copy `Bytes` when the payload is a single contiguous chunk, with contiguous materialization only as a fallback for fragmented payloads.

### Flags

| Flag | Value | Description |
|---|---|---|
| `LEGACY_LZ4_COMPRESSED` | `0x0001` | Object uses LZ4 compression. Rejected by this build. |
| `HAS_FOOTER` | `0x0002` | Object contains footer checksums (future use). |
| `ENCRYPTED` | `0x0004` | Object is encrypted (future use). |

This build writes raw (uncompressed) payload objects to minimize CPU overhead.
LZ4-compressed objects return `LegacyCompressionUnsupported` if read.

Planned: [ADR 0015](adr/0015-adaptive-zstd-payload-compression.md) adds STFS
version 3 for compressed remote payload fragments: independent 128 KiB zstd
chunks with a seek table after the header, codec and chunk geometry in the
reserved bytes, and XXH64 still over the original payload. Uncompressed
fragments keep version 2. `LEGACY_LZ4_COMPRESSED` stays rejected.

## Storage I/O Profiles

To prevent background S3 uploads from overwhelming the connection pool and starving foreground reads, `studiofs-data` implements separate connection `IoProfile` pools via OpenDAL layers:

| Profile | Concurrency | `io_timeout` | Meta Timeout | Retries | Description |
|---------|-------------|--------------|--------------|---------|-------------|
| **Default** | 128 | 60s | 10s | 3 | Used for general-purpose/mixed I/O workloads. |
| **Read** | 512 | 30s | 3s | 0 | Dedicated pool for foreground fetches. Retries are handled by `FetchScheduler`. |
| **Write** | 256 | 90s | 10s | 0 | Dedicated pool for cached-store background writeback/uploads. Retries and backoff are handled dynamically. |

## Note on Metadata

Metadata is not stored in S3 manifests. PostgreSQL (`studiofs-meta` /
`PgMetaEngine`) carries shared metadata replication.
