use super::*;
use serde::de::DeserializeOwned;
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;

const MAGIC: &[u8; 4] = b"BYO1";
const ATTACH: u8 = 1;
const RETIRE: u8 = 2;
const IMAGE: u8 = 3;
const PORTABLE: u8 = 4;
const MAX: usize = 64 * 1024 * 1024;

pub(crate) fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>> {
    postcard::to_stdvec(value).map_err(|_| Error::Corrupt)
}
pub(crate) fn digest<T: Serialize>(value: &T) -> Result<[u8; 32]> {
    Ok(Sha256::digest(encode(value)?).into())
}
pub(crate) fn decode<T: DeserializeOwned + Serialize>(data: &[u8]) -> Result<T> {
    let (value, tail) = postcard::take_from_bytes(data).map_err(|_| Error::Corrupt)?;
    if !tail.is_empty() || encode(&value)? != data {
        return Err(Error::Corrupt);
    }
    Ok(value)
}
fn frame(kind: u8, value: &impl Serialize) -> Result<Vec<u8>> {
    let data = encode(value)?;
    if data.len() > MAX {
        return Err(Error::Exhausted);
    }
    let mut buf = MAGIC.to_vec();
    buf.push(kind);
    buf.extend_from_slice(&(data.len() as u32).to_be_bytes());
    buf.extend(data);
    buf.extend(Sha256::digest(&buf));
    Ok(buf)
}
fn payload(data: &[u8]) -> Result<(u8, &[u8])> {
    if data.len() < 41 || data.len() > MAX + 41 || !data.starts_with(MAGIC) {
        return Err(Error::Corrupt);
    }
    let (body, hash) = data.split_at(data.len() - 32);
    if body[5..9] != ((body.len() - 9) as u32).to_be_bytes() || Sha256::digest(body)[..] != *hash {
        return Err(Error::Corrupt);
    }
    Ok((body[4], &body[9..]))
}
impl Record {
    fn kind(&self) -> u8 {
        match self.request.op {
            Operation::Attach { .. } => ATTACH,
            Operation::Retire(_) => RETIRE,
        }
    }
    pub(crate) fn wire(&self) -> Result<Vec<u8>> {
        frame(self.kind(), self)
    }
    fn read(bytes: &[u8]) -> Result<Self> {
        let (kind, data) = payload(bytes)?;
        let record: Self = decode(data)?;
        if record.kind() != kind {
            return Err(Error::Corrupt);
        }
        Ok(record)
    }
}
impl Image {
    pub(crate) fn export(&self) -> Result<Vec<u8>> {
        self.validate()?;
        frame(IMAGE, self)
    }
    pub(crate) fn restore(cut: Cut, data: &[u8]) -> Result<Self> {
        let (kind, bytes) = payload(data)?;
        if kind != IMAGE {
            return Err(Error::Corrupt);
        }
        let image: Self = decode(bytes)?;
        if cut != image.cut {
            return Err(Error::Corrupt);
        }
        image.validate()?;
        Ok(image)
    }
    pub(crate) fn validate(&self) -> Result<()> {
        if self.cut.volume == [0; 16]
            || self.receipts.len() as u64 != self.cut.revision
            || self.receipts.contains_key(&[0; 16])
        {
            return Err(Error::Corrupt);
        }
        let mut ids = BTreeSet::new();
        let mut active: BTreeMap<Id, (Identity, Id, &Receipt)> = BTreeMap::new();
        let mut retired = BTreeMap::new();
        let mut receipts: Vec<_> = self.receipts.iter().collect();
        receipts.sort_by_key(|(_, r)| r.revision);
        let mut generation = 0;
        let mut head = 0;
        for (i, (request_id, r)) in receipts.into_iter().enumerate() {
            let id = r.identity;
            if r.revision != i as u64 + 1 || r.head < head || r.head > self.cut.head {
                return Err(Error::Corrupt);
            }
            head = r.head;
            if r.retired {
                if active.remove(&id.attachment).map(|entry| entry.0) != Some(id) {
                    return Err(Error::Corrupt);
                }
                retired.insert(id.attachment, id);
            } else {
                generation += 1;
                if generation != id.generation
                    || !ids.insert(id.attachment)
                    || !ids.insert(id.root)
                    || ids.contains(&[0; 16])
                {
                    return Err(Error::Corrupt);
                }
                active.insert(id.attachment, (id, *request_id, r));
            }
        }
        if generation != self.generation || retired != self.retired {
            return Err(Error::Corrupt);
        }
        for (slot, d) in &self.active {
            let (identity, id, receipt) = active
                .remove(&d.identity.attachment)
                .ok_or(Error::Corrupt)?;
            let request = Request {
                id,
                slot: slot.clone(),
                expected: Cut {
                    volume: self.cut.volume,
                    head: receipt.head,
                    revision: receipt.revision - 1,
                },
                op: Operation::Attach {
                    config: d.config,
                    credential: d.credential,
                },
            };
            if digest(&request)? != receipt.digest
                || slot != &d.slot
                || !slot.valid()
                || d.config == [0; 16]
                || d.credential == [0; 16]
                || identity != d.identity
            {
                return Err(Error::Corrupt);
            }
        }
        if !active.is_empty() {
            return Err(Error::Corrupt);
        }
        Ok(())
    }
}

// H is the last ordinary batch already applied. Drain all extension records
// at H before advancing the ordinary cursor. Only expose the verified result.
impl Image {
    pub(crate) fn replay(&self, target: Cut, events: &[Vec<u8>]) -> Result<Self> {
        let mut image = self.clone();
        if target.volume != self.cut.volume || target.head < self.cut.head {
            return Err(Error::Corrupt);
        }
        for bytes in events {
            let record = Record::read(bytes)?;
            let head = record.request.expected.head;
            if head < image.cut.head || head > target.head {
                return Err(Error::Corrupt);
            }
            image.cut.head = head;
            image.advance(&record).map_err(|_| Error::Corrupt)?;
        }
        image.cut.head = target.head;
        if image.cut != target {
            return Err(Error::Corrupt);
        }
        Ok(image)
    }
}

// The caller supplies the exact ordinary archive from the same consistent
// export. Bind it by digest without copying its contents into this extension.
impl Image {
    pub(crate) fn portable(&self, baseline: &[u8]) -> Result<Vec<u8>> {
        self.validate()?;
        let hash: [u8; 32] = Sha256::digest(baseline).into();
        frame(PORTABLE, &(hash, self))
    }
    pub(crate) fn import(cut: Cut, baseline: &[u8], bytes: &[u8]) -> Result<Self> {
        let (kind, data) = payload(bytes)?;
        if kind != PORTABLE {
            return Err(Error::Corrupt);
        }
        let (hash, image): ([u8; 32], Self) = decode(data)?;
        if hash[..] != Sha256::digest(baseline)[..] || image.cut != cut {
            return Err(Error::Corrupt);
        }
        image.validate()?;
        Ok(image)
    }
}
