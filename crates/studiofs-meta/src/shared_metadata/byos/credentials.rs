//! Non-serializable inputs for dedicated credential adapters.
use super::{Id, Identity, Result};
pub(crate) struct Key {
    pub(crate) volume: Id,
    pub(crate) attachment: Id,
    pub(crate) generation: u64,
    pub(crate) reference: Id,
}
pub(crate) struct Envelope {
    pub(crate) nonce: [u8; 24],
    pub(crate) body: Vec<u8>,
    pub(crate) tag: [u8; 16],
}

// The request owner supplies local sealing only. No provider or remote work
// is permitted while publication locks are held.
pub(crate) type Seal<'a> = dyn FnMut(Key) -> Result<Envelope> + Send + 'a;

impl Key {
    pub(crate) fn new(volume: Id, identity: Identity, reference: Id) -> Self {
        Self {
            volume,
            attachment: identity.attachment,
            generation: identity.generation,
            reference,
        }
    }
}
