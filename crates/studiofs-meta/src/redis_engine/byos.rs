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
impl Valkey {
    fn new(
        conn: MultiplexedConnection,
        prefix: &RedisKeyPrefix,
        id: i64,
        volume: Id,
        permit: Protection,
    ) -> Result<Self> {
        let keys = VolumeKeys::new(prefix, id).map_err(|_| Error::Corrupt)?;
        Ok(Self {
            conn,
            keys,
            volume: uuid::Uuid::from_bytes(volume),
            state: format!("{prefix}:{{v:{id}}}:byos:v1"),
            _permit: permit,
        })
    }
}

// Fixed-width revision lets Lua compare counters without decoding postcard.
// The remaining fields are the checkpoint cut, shared image and ordered records.
fn encode(stream: &Stream) -> Result<Vec<u8>> {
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

fn decode(volume: Id, head: u64, bytes: &[u8]) -> Result<Stream> {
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
        let mut cmd = redis::cmd("EVAL");
        cmd.arg(include_str!("lua/byos_v1.lua"))
            .arg(4)
            .arg(&self.keys.meta)
            .arg(&self.keys.proto)
            .arg(&self.keys.sess_data)
            .arg(&self.state)
            .arg(op)
            .arg(self.volume.to_string());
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
                    image.advance(&event)?;
                    image.portable(&[])?;
                    stream.head = image.cut;
                    stream.tail.push(event.wire()?);
                    (self.script("apply"), stream, Reply::Applied(event.identity))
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
