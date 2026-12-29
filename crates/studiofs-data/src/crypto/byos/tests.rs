use super::*;
use zeroize::Zeroize;

#[test]
fn separate_from_object_wrapping() {
    let master = VolumeMasterKey::from_bytes([7; 32]);
    let volume = Uuid::new_v4();
    let object = super::super::derive_wrapping_key(&master, &volume.to_string()).unwrap();
    assert!(*derive_key(&master, volume) != *object);
}

use CredentialError::{Mismatch, Missing, Revoked};

#[derive(Default)]
struct Fixture {
    row: Option<(Binding, Sealed)>,
    retired: Option<Binding>,
}

impl CredentialStore for Fixture {
    fn install(&mut self, binding: Binding, sealed: Sealed) -> Result<(), CredentialError> {
        if self.retired == Some(binding) {
            return Err(Revoked);
        }
        if self.row.is_some() {
            return Err(Mismatch);
        }
        self.row = Some((binding, sealed));
        Ok(())
    }
    fn fetch(&mut self, binding: Binding) -> Result<Sealed, CredentialError> {
        if self.retired == Some(binding) {
            return Err(Revoked);
        }
        // Deliberately return a substituted row even for the wrong lookup.
        let (_, sealed) = self.row.as_ref().ok_or(Missing)?;
        Ok(Sealed {
            nonce: sealed.nonce,
            body: sealed.body.clone(),
            tag: sealed.tag,
        })
    }
    fn retire(&mut self, binding: Binding) -> Result<(), CredentialError> {
        if self.row.as_ref().is_some_and(|(id, _)| *id != binding) {
            return Err(Mismatch);
        }
        self.row = None;
        self.retired = Some(binding);
        Ok(())
    }
}

fn binding() -> Binding {
    Binding {
        volume_uuid: Uuid::new_v4(),
        attachment_id: Uuid::new_v4(),
        generation: NonZeroU64::MIN,
        cred_ref: Uuid::new_v4(),
    }
}
fn master() -> VolumeMasterKey {
    VolumeMasterKey::from_bytes([3; 32])
}
fn synthetic() -> Credentials {
    Credentials::new(&[4; 17], &[5; 31]).unwrap()
}

#[test]
fn independent_peer_opens_only_matching_binding() {
    let id = binding();
    let mut store = Fixture::default();
    id.seal(&master(), synthetic(), &mut store).unwrap();
    for other in [
        Binding {
            volume_uuid: Uuid::new_v4(),
            ..id
        },
        Binding {
            attachment_id: Uuid::new_v4(),
            ..id
        },
        Binding {
            generation: NonZeroU64::MAX,
            ..id
        },
        Binding {
            cred_ref: Uuid::new_v4(),
            ..id
        },
    ] {
        assert_eq!(other.fetch(&master(), &mut store).err(), Some(Mismatch));
    }
    assert_eq!(
        id.fetch(&VolumeMasterKey::from_bytes([9; 32]), &mut store)
            .err(),
        Some(Mismatch)
    );
    let opened = id.fetch(&master(), &mut store).unwrap();
    assert!(opened.parts() == synthetic().parts());
}

#[test]
fn nonce_body_and_tag_are_authenticated() {
    let id = binding();
    let mut store = Fixture::default();
    for field in 0..3 {
        store.row = None;
        id.seal(&master(), synthetic(), &mut store).unwrap();
        let (_, row) = store.row.as_mut().unwrap();
        match field {
            0 => row.nonce[0] ^= 1,
            1 => row.body[0] ^= 1,
            _ => row.tag[0] ^= 1,
        }
        assert_eq!(id.fetch(&master(), &mut store).err(), Some(Mismatch));
    }
}

#[test]
fn restored_missing_and_retired_are_distinct() {
    let id = binding();
    let mut store = Fixture::default();
    assert_eq!(id.fetch(&master(), &mut store).err(), Some(Missing));
    store.retire(id).unwrap();
    assert_eq!(id.fetch(&master(), &mut store).err(), Some(Revoked));
    assert_eq!(id.seal(&master(), synthetic(), &mut store), Err(Revoked));
}

#[test]
fn stale_retire_preserves_replacement() {
    let id = binding();
    let mut store = Fixture::default();
    id.seal(&master(), synthetic(), &mut store).unwrap();
    assert_eq!(
        store.retire(Binding {
            attachment_id: Uuid::new_v4(),
            ..id
        }),
        Err(Mismatch)
    );
    assert!(id.fetch(&master(), &mut store).is_ok());
    store.retire(id).unwrap();
    assert!(store.row.is_none());
    assert_eq!(id.fetch(&master(), &mut store).err(), Some(Revoked));
}

#[test]
fn zeroizing_owner_and_fresh_seals() {
    fn requires_drop<T: ZeroizeOnDrop>() {}
    requires_drop::<Credentials>();
    let mut value = synthetic();
    value.body.zeroize();
    assert!(value.body.is_empty());
    let id = binding();
    let mut a = Fixture::default();
    let mut b = Fixture::default();
    id.seal(&master(), synthetic(), &mut a).unwrap();
    id.seal(&master(), synthetic(), &mut b).unwrap();
    let first = a.row.unwrap().1;
    let second = b.row.unwrap().1;
    assert!(first.nonce != second.nonce && first.body != second.body);
    assert!(first.body != synthetic().body);
}

#[test]
fn malformed_inputs_and_diagnostics() {
    assert!(Credentials::new(&[1], &[2]).is_ok());
    for (access, secret) in [
        (&[][..], &[1][..]),
        (&[1][..], &[][..]),
        (&[1][..], &[2; 65536][..]),
    ] {
        assert_eq!(
            Credentials::new(access, secret).err(),
            Some(CredentialError::Invalid)
        );
    }
    assert_eq!(
        format!("{Missing:?} / {Missing}"),
        "Missing / attachment credentials missing"
    );
    assert_eq!(
        format!("{Revoked:?} / {Revoked}"),
        "Revoked / attachment credentials revoked"
    );
    assert_eq!(
        format!("{Mismatch:?} / {Mismatch}"),
        "Mismatch / attachment credential binding or authentication mismatch"
    );
}

#[test]
fn volume_salt_and_aad_are_independent() {
    let a = binding();
    let b = Binding {
        volume_uuid: Uuid::new_v4(),
        ..a
    };
    assert!(*derive_key(&master(), a.volume_uuid) != *derive_key(&master(), b.volume_uuid));
    assert!(a.aad() != b.aad());
}

// Reference HKDF-SHA256 extract/expand computed independently with Python hmac.
#[test]
fn stable_volume_key_and_binding_encoding() {
    let volume = Uuid::from_u128(0x0123456789abcdef0123456789abcdef);
    let expected = [
        232, 218, 44, 144, 139, 215, 223, 206, 142, 148, 191, 25, 90, 255, 255, 39, 254, 120, 43,
        243, 62, 198, 107, 11, 98, 125, 31, 243, 125, 78, 252, 84,
    ];
    assert!(*derive_key(&VolumeMasterKey::from_bytes([7; 32]), volume) == expected);
    let id = Binding {
        volume_uuid: volume,
        attachment_id: Uuid::from_bytes([6; 16]),
        generation: NonZeroU64::new(0x0102030405060708).unwrap(),
        cred_ref: Uuid::from_bytes([8; 16]),
    };
    let aad = id.aad();
    assert_eq!(&aad[..16], volume.as_bytes());
    assert_eq!(&aad[16..32], &[6; 16]);
    assert_eq!(&aad[32..40], &[1, 2, 3, 4, 5, 6, 7, 8]);
    assert_eq!(&aad[40..], &[8; 16]);
}
