//! Single-use bridge between the synchronous encryption port and async stores.
//! No database access or provider work happens during encryption.
use super::VolumeMasterKey;
use super::byos::{Binding, CredentialError, CredentialStore, Credentials, Sealed};

struct Stage {
    expected: Binding,
    row: Option<Sealed>,
}
impl CredentialStore for Stage {
    fn install(&mut self, binding: Binding, sealed: Sealed) -> Result<(), CredentialError> {
        if binding != self.expected || self.row.is_some() {
            return Err(CredentialError::Mismatch);
        }
        self.row = Some(sealed);
        Ok(())
    }
    fn fetch(&mut self, binding: Binding) -> Result<Sealed, CredentialError> {
        if binding != self.expected {
            return Err(CredentialError::Mismatch);
        }
        self.row.take().ok_or(CredentialError::Missing)
    }
    fn retire(&mut self, _: Binding) -> Result<(), CredentialError> {
        // Only the enclosing database transaction can retire a binding.
        Err(CredentialError::Unavailable)
    }
}
impl Binding {
    /// Encrypt for a single installation in the pending metadata transaction.
    pub fn seal_for_install(
        self,
        master: &VolumeMasterKey,
        credentials: Credentials,
    ) -> Result<Sealed, CredentialError> {
        let mut stage = Stage {
            expected: self,
            row: None,
        };
        self.seal(master, credentials, &mut stage)?;
        stage.fetch(self)
    }
    /// Authenticate a fetched record against the authorized descriptor.
    pub fn open_fetched(
        self,
        master: &VolumeMasterKey,
        row: Sealed,
    ) -> Result<Credentials, CredentialError> {
        self.fetch(
            master,
            &mut Stage {
                expected: self,
                row: Some(row),
            },
        )
    }
}
