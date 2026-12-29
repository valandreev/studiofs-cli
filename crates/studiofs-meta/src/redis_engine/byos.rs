//! Private ADR 0024 prototype. No activation, ordinary FCALL or registry changes.
#![cfg_attr(not(test), expect(dead_code, reason = "ADR 0024 blocks activation"))]
use super::keyspace::{RedisKeyPrefix, VolumeKeys};
use crate::shared_metadata::byos::*;
use redis::aio::MultiplexedConnection;

#[cfg(test)]
pub(crate) mod tests;

struct Valkey {
    conn: MultiplexedConnection,
    keys: VolumeKeys,
    volume: uuid::Uuid,
    state: String,
    _permit: Protection,
    seal: Box<credentials::Seal<'static>>,
}
impl Backend for Valkey {
    fn execute<'a>(&'a mut self, ctx: &'a RemoteCallContext, command: Command<'a>) -> Call<'a> {
        Box::pin(async move {
            let remaining = ctx.remaining().ok_or(Error::Unavailable)?;
            tokio::select! {
                biased;
                _ = ctx.cancel.cancelled() => Err(Error::Unavailable),
                result = tokio::time::timeout(remaining, self.run(ctx,command)) => result.map_err(|_|Error::Unavailable)?,
            }
        })
    }
}
pub(super) fn state_key(prefix: &RedisKeyPrefix, id: i64) -> String {
    format!("{prefix}:{{v:{id}}}:byos:v1")
}

pub(super) fn credential_key(state: &str, attachment: Id) -> String {
    format!("{state}:credential:{}", uuid::Uuid::from_bytes(attachment))
}

impl Valkey {
    fn new(
        conn: MultiplexedConnection,
        prefix: &RedisKeyPrefix,
        id: i64,
        volume: Id,
        permit: Protection,
        seal: Box<credentials::Seal<'static>>,
    ) -> Result<Self> {
        let keys = VolumeKeys::new(prefix, id).map_err(|_| Error::Corrupt)?;
        Ok(Self {
            conn,
            keys,
            volume: uuid::Uuid::from_bytes(volume),
            state: state_key(prefix, id),
            _permit: permit,
            seal,
        })
    }
}

// Fixed-width revision lets Lua compare counters without decoding postcard.
// The remaining fields are the checkpoint cut, shared image and ordered records.
pub(super) fn encode(stream: &Stream) -> Result<Vec<u8>> {
    let mut bytes = format!("BYV1{:016}", stream.head.revision).into_bytes();
    let checkpoint = &stream.checkpoint;
    bytes.extend(
        postcard::to_stdvec(&(
            checkpoint.cut.head,
            checkpoint.cut.revision,
            checkpoint.export()?,
            &stream.tail,
        ))
        .map_err(|_| Error::Corrupt)?,
    );
    if bytes.len() > 80 * 1024 * 1024 {
        return Err(Error::Exhausted);
    }
    Ok(bytes)
}

pub(super) fn decode(volume: Id, head: u64, bytes: &[u8]) -> Result<Stream> {
    if bytes.len() > 80 * 1024 * 1024 {
        return Err(Error::Corrupt);
    }
    let (header, body) = bytes.split_at_checked(20).ok_or(Error::Corrupt)?;
    let revision = std::str::from_utf8(header)
        .ok()
        .and_then(|s| s.strip_prefix("BYV1"))
        .and_then(|s| s.parse().ok())
        .ok_or(Error::Corrupt)?;
    let ((h, floor, data, tail), rest) =
        postcard::take_from_bytes::<(u64, u64, &[u8], Vec<Vec<u8>>)>(body)
            .map_err(|_| Error::Corrupt)?;
    if !rest.is_empty() {
        return Err(Error::Corrupt);
    }
    let checkpoint = Image::restore(
        Cut {
            volume,
            head: h,
            revision: floor,
        },
        data,
    )?;
    Ok(Stream {
        checkpoint,
        head: Cut {
            volume,
            head,
            revision,
        },
        tail,
    })
}

impl Valkey {
    fn script(&self, op: &str) -> redis::Cmd {
        self.bound_script(op, None)
    }
    fn bound_script(&self, op: &str, id: Option<Identity>) -> redis::Cmd {
        let mut cmd = redis::cmd("EVAL");
        cmd.arg(include_str!("lua/byos_v1.lua"))
            .arg(if id.is_some() { 5 } else { 4 })
            .arg(&self.keys.meta)
            .arg(&self.keys.proto)
            .arg(&self.keys.sess_data)
            .arg(&self.state);
        if let Some(id) = id {
            cmd.arg(credential_key(&self.state, id.attachment));
        }
        cmd.arg(op).arg(self.volume.to_string());
        cmd
    }

    async fn eval(&mut self, cmd: redis::Cmd) -> Result<(u64, Option<Vec<u8>>)> {
        let (status, head, bytes): (i64, u64, Option<Vec<u8>>) = cmd
            .query_async(&mut self.conn)
            .await
            .map_err(|_| Error::Storage)?;
        match status {
            0 => Ok((head, bytes)),
            1 => Err(Error::Corrupt),
            2 => Err(Error::Denied),
            3 => Err(Error::Conflict),
            _ => Err(Error::Storage),
        }
    }

    async fn run(&mut self, ctx: &RemoteCallContext, command: Command<'_>) -> Result<Reply> {
        let (head, old) = self.eval(self.script("read")).await?;
        let volume = *self.volume.as_bytes();
        let mut change = None;
        let (mut cmd, stream, reply) = if let Command::Restore(cut, baseline, data) = command {
            if old.is_some() || cut.volume != volume || cut.head != head {
                return Err(Error::Conflict);
            }
            let checkpoint = Image::import(cut, baseline, data)?;
            (
                self.script("restore"),
                Stream {
                    checkpoint,
                    head: cut,
                    tail: vec![],
                },
                Reply::Stored,
            )
        } else {
            let mut stream = decode(volume, head, old.as_deref().ok_or(Error::Unavailable)?)?;
            let mut image = stream.current()?;
            match command {
                Command::Read => return Ok(Reply::Stream(stream)),
                Command::Checkpoint => {
                    stream.checkpoint = image;
                    stream.tail.clear();
                    (self.script("checkpoint"), stream, Reply::Stored)
                }
                Command::Apply(r, a) => {
                    if let Some(id) = image.receipt(r)? {
                        return Ok(Reply::Applied(id));
                    }
                    a.validate(r)?;
                    let event = image.prepare(r)?;
                    let id = event.identity;
                    let (action, reference) = match r.op {
                        Operation::Attach { credential, .. } => ("install", credential),
                        Operation::Retire(_) => ("retire", image.credential(&r.slot, id)?),
                    };
                    let binding = bound_bytes(volume, id, reference);
                    let mut row = Vec::new();
                    if matches!(r.op, Operation::Attach { .. }) {
                        let envelope = (self.seal)(credentials::Key::new(volume, id, reference))?;
                        row.extend_from_slice(&binding);
                        row.extend(envelope.nonce);
                        row.extend(envelope.tag);
                        row.extend(envelope.body);
                    }
                    change = Some((action, binding, row));
                    image.advance(&event)?;
                    image.portable(&[])?;
                    stream.head = image.cut;
                    stream.tail.push(event.wire()?);
                    (
                        self.bound_script("apply", Some(id)),
                        stream,
                        Reply::Applied(event.identity),
                    )
                }
                Command::Restore(..) => return Err(Error::Conflict),
            }
        };
        cmd.arg(head)
            .arg(old.as_deref().unwrap_or_default())
            .arg(encode(&stream)?);
        if let Command::Apply(_, a) = command {
            let f = &a.fence;
            cmd.arg(f.expected_format_version)
                .arg(f.write_requirement)
                .arg(f.policy_epoch)
                .arg(f.session_id.to_string())
                .arg(&f.session_owner)
                .arg(f.session_fencing_token);
            let (action, binding, row) = change.ok_or(Error::Corrupt)?;
            cmd.arg(action).arg(binding.as_slice()).arg(row);
        }
        ctx.check("byos_commit").map_err(|_| Error::Unavailable)?;
        match (self.eval(cmd).await, command) {
            // Two callers can both stage a fresh identity before one wins.
            // Resolve only the original request. Never retry against a new cut.
            (Err(Error::Conflict), Command::Apply(r, _)) => {
                let (head, bytes) = self.eval(self.script("read")).await?;
                let stream = decode(volume, head, &bytes.ok_or(Error::Unavailable)?)?;
                stream
                    .current()?
                    .receipt(r)?
                    .map(Reply::Applied)
                    .ok_or(Error::Conflict)
            }
            (Err(error), _) => Err(error),
            (Ok(_), _) => Ok(reply),
        }
    }
}

// Fixed-width AAD identity, followed by nonce, authentication tag and ciphertext.
fn bound_bytes(volume: Id, id: Identity, reference: Id) -> [u8; 56] {
    let mut bytes = [0; 56];
    bytes[..16].copy_from_slice(&volume);
    bytes[16..32].copy_from_slice(&id.attachment);
    bytes[32..40].copy_from_slice(&id.generation.to_be_bytes());
    bytes[40..].copy_from_slice(&reference);
    bytes
}
impl Valkey {
    async fn fetch(
        &mut self,
        ctx: &RemoteCallContext,
        cut: Cut,
        slot: &Slot,
        id: Identity,
        access: crate::schema::AccessLevel,
    ) -> Result<credentials::Envelope> {
        if access == crate::schema::AccessLevel::NoAccess {
            return Err(Error::Denied);
        }
        let read = async {
            let (head, old) = self.eval(self.script("read")).await?;
            let old = old.ok_or(Error::Unavailable)?;
            let image = decode(*self.volume.as_bytes(), head, &old)?.current()?;
            if image.cut != cut {
                return Err(Error::Conflict);
            }
            let binding = bound_bytes(cut.volume, id, image.credential(slot, id)?);
            let mut cmd = self.bound_script("fetch", Some(id));
            cmd.arg(head).arg(old).arg(binding.as_slice());
            let (_, row) = self.eval(cmd).await?;
            let row = row.ok_or(Error::MissingCredential)?;
            if !(100..=131168).contains(&row.len()) || row[..56] != binding {
                return Err(Error::Corrupt);
            }
            Ok(credentials::Envelope {
                nonce: row[56..80].try_into().map_err(|_| Error::Corrupt)?,
                tag: row[80..96].try_into().map_err(|_| Error::Corrupt)?,
                body: row[96..].to_vec(),
            })
        };
        tokio::select! {
            biased;
            _ = ctx.cancel.cancelled() => Err(Error::Unavailable),
            result = tokio::time::timeout(ctx.remaining().ok_or(Error::Unavailable)?,read) => result.map_err(|_|Error::Unavailable)?,
        }
    }
}
