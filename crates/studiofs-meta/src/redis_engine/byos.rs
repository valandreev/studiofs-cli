//! ADR 0024 attachment stream. No ordinary FCALL, library or registry changes.
use super::RedisEventLogAdapter;
use super::keyspace::{RedisKeyPrefix, VolumeKeys};
use super::notifications::{metadata_hint_payload, publish_hint};
use super::publish::ensure_aof_barrier;
use crate::shared_metadata::byos::*;
#[cfg(test)]
use redis::aio::MultiplexedConnection;
use std::sync::Arc;

#[cfg(test)]
pub(crate) mod tests;

enum Link {
    Shared(Arc<RedisEventLogAdapter>),
    #[cfg(test)]
    Direct(MultiplexedConnection),
}
impl Link {
    // A committed change must be on disk before any peer can be told about it.
    async fn send(
        &mut self,
        cmd: redis::Cmd,
        durable: bool,
        ctx: &RemoteCallContext,
    ) -> Result<redis::Value> {
        match self {
            Self::Shared(adapter) if durable => adapter
                .transport()
                .execute_fcall_waitaof(&cmd, ctx)
                .await
                .map(|(value, _)| value)
                .map_err(|error| match error {
                    crate::redis_transport::RedisTransportError::NotDispatched(_) => {
                        Error::Unavailable
                    }
                    _ => Error::Ambiguous,
                }),
            Self::Shared(adapter) => adapter
                .transport()
                .query_value(&cmd, ctx)
                .await
                .map_err(|_| Error::Unavailable),
            #[cfg(test)]
            Self::Direct(conn) => cmd.query_async(conn).await.map_err(|_| Error::Storage),
        }
    }
}

pub(crate) struct Valkey {
    link: Link,
    keys: VolumeKeys,
    volume: uuid::Uuid,
    state: String,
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
    pub(crate) fn shared(
        adapter: Arc<RedisEventLogAdapter>,
        id: i64,
        volume: Id,
        seal: Box<credentials::Seal<'static>>,
    ) -> Result<Self> {
        let keys = adapter.volume_keys(id).map_err(|_| Error::Corrupt)?;
        let state = state_key(adapter.prefix(), id);
        Ok(Self {
            link: Link::Shared(adapter),
            keys,
            volume: uuid::Uuid::from_bytes(volume),
            state,
            seal,
        })
    }

    pub(crate) async fn revision(&mut self, ctx: &RemoteCallContext) -> Result<u64> {
        let mut cmd = redis::cmd("GETRANGE");
        cmd.arg(&self.state).arg(0).arg(19);
        let redis::Value::BulkString(bytes) = self.link.send(cmd, false, ctx).await? else {
            return Err(Error::Corrupt);
        };
        if bytes.is_empty() {
            return Err(Error::Absent);
        }
        let digits = bytes.strip_prefix(b"BYV1").ok_or(Error::Corrupt)?;
        if digits.len() != 16 || !digits.iter().all(u8::is_ascii_digit) {
            return Err(Error::Corrupt);
        }
        std::str::from_utf8(digits)
            .map_err(|_| Error::Corrupt)?
            .parse()
            .map_err(|_| Error::Corrupt)
    }

    /// Current ordinary head, for the first empty image of a volume.
    pub(crate) async fn head(&mut self, ctx: &RemoteCallContext) -> Result<u64> {
        Ok(self.eval(self.script("read"), false, ctx).await?.0)
    }

    #[cfg(test)]
    fn new(
        conn: MultiplexedConnection,
        prefix: &RedisKeyPrefix,
        id: i64,
        volume: Id,
        seal: Box<credentials::Seal<'static>>,
    ) -> Result<Self> {
        let keys = VolumeKeys::new(prefix, id).map_err(|_| Error::Corrupt)?;
        Ok(Self {
            link: Link::Direct(conn),
            keys,
            volume: uuid::Uuid::from_bytes(volume),
            state: state_key(prefix, id),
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
    // A recovered receipt may belong to a write whose fsync was never proven.
    // Only a durable commit may be reported or announced to peers.
    async fn confirm(&mut self, head: u64, recovered: bool, ctx: &RemoteCallContext) -> Result<()> {
        #[cfg(test)]
        if matches!(self.link, Link::Direct(_)) {
            return Ok(());
        }
        #[cfg_attr(
            not(test),
            expect(irrefutable_let_patterns, reason = "tests add a direct link")
        )]
        let Link::Shared(adapter) = &self.link else {
            return Ok(());
        };
        if recovered {
            ensure_aof_barrier(
                adapter.transport(),
                &self.keys,
                None,
                std::time::Duration::ZERO,
                ctx,
            )
            .await
            .map_err(|_| Error::Ambiguous)?;
        }
        let hint = metadata_hint_payload(i64::try_from(head).unwrap_or(i64::MAX));
        // The periodic poll covers a lost hint.
        let _ = publish_hint(adapter.transport(), &self.keys.ch_meta, hint, ctx).await;
        Ok(())
    }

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

    async fn eval(
        &mut self,
        cmd: redis::Cmd,
        durable: bool,
        ctx: &RemoteCallContext,
    ) -> Result<(u64, Option<Vec<u8>>)> {
        let reply = self.link.send(cmd, durable, ctx).await?;
        let (status, head, bytes): (i64, u64, Option<Vec<u8>>) =
            redis::from_redis_value(reply).map_err(|_| Error::Storage)?;
        match status {
            0 => Ok((head, bytes)),
            1 => Err(Error::Corrupt),
            2 => Err(Error::Denied),
            3 => Err(Error::Conflict),
            _ => Err(Error::Storage),
        }
    }

    async fn run(&mut self, ctx: &RemoteCallContext, command: Command<'_>) -> Result<Reply> {
        let (head, old) = self.eval(self.script("read"), false, ctx).await?;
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
            let mut stream = decode(volume, head, old.as_deref().ok_or(Error::Absent)?)?;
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
                        self.confirm(head, true, ctx).await?;
                        return Ok(Reply::Applied(id));
                    }
                    a.validate(r)?;
                    let event = image.prepare(r)?;
                    let id = event.identity;
                    let (action, reference) = match &r.op {
                        Operation::Attach { credential, .. } => ("install", *credential),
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
        match (self.eval(cmd, true, ctx).await, command) {
            // Two callers can both stage a fresh identity before one wins.
            // Resolve only the original request. Never retry against a new cut.
            (Err(Error::Conflict), Command::Apply(r, _)) => {
                let (head, bytes) = self.eval(self.script("read"), false, ctx).await?;
                let stream = decode(volume, head, &bytes.ok_or(Error::Absent)?)?;
                let id = stream.current()?.receipt(r)?.ok_or(Error::Conflict)?;
                self.confirm(head, true, ctx).await?;
                Ok(Reply::Applied(id))
            }
            (Err(error), _) => Err(error),
            (Ok(_), Command::Apply(..)) => {
                self.confirm(head, false, ctx).await?;
                Ok(reply)
            }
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
    pub(crate) async fn fetch(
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
            let (head, old) = self.eval(self.script("read"), false, ctx).await?;
            let old = old.ok_or(Error::Absent)?;
            let image = decode(*self.volume.as_bytes(), head, &old)?.current()?;
            if image.cut != cut {
                return Err(Error::Conflict);
            }
            let binding = bound_bytes(cut.volume, id, image.credential(slot, id)?);
            let mut cmd = self.bound_script("fetch", Some(id));
            cmd.arg(head).arg(old).arg(binding.as_slice());
            let (_, row) = self.eval(cmd, false, ctx).await?;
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
