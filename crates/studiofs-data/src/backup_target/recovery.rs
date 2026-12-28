//! The exclusive target handle serializes publication. Persist one rename
//! intent before changing names. Recovery only acknowledges the expected
//! inode and verified bytes, never an arbitrary file found at the path.
use super::*;
#[derive(Serialize, Deserialize)]
pub(super) struct Intent {
    pub record: Record,
    pub old: Option<Names>,
}
#[derive(Serialize, Deserialize)]
pub(super) struct Temporary {
    pub path: Names,
    pub name: Vec<u8>,
    pub id: Id,
    pub directory: bool,
}
impl Target {
    pub(super) fn persist<T: Serialize>(&self, k: &[u8], v: &T) -> io::Result<()> {
        let tx = self.db.begin_write().map_err(db_error)?;
        put(&tx, k, v)?;
        tx.commit().map_err(db_error)
    }
    pub(super) fn finish(&self, intent: &Intent) -> io::Result<()> {
        let tx = self.db.begin_write().map_err(db_error)?;
        if let Some(old) = &intent.old {
            let k = key(b'f', old)?;
            let prior = get::<Record>(&tx, &k)?.ok_or_else(conflict)?;
            if prior.id != intent.record.id {
                return Err(conflict());
            }
            queue::moved(&tx, &prior)?;
            remove(&tx, &k)?;
        }
        let record = &intent.record;
        let path = names(&record.binding);
        let loss = if let Some(old) = &intent.old {
            let k = key(b'z', old)?;
            let prior = get::<AttrLoss>(&tx, &k)?;
            remove(&tx, &k)?;
            prior
        } else {
            get::<AttrLoss>(&tx, b"attr-intent")?
        };
        let k = key(b'z', &path)?;
        if let Some(loss) = loss {
            put(&tx, &k, &loss)?;
        } else {
            remove(&tx, &k)?;
        }
        put(&tx, &key(b'f', &path)?, record)?;
        queue::delivered(&tx, record)?;
        remove(&tx, b"attr-intent")?;
        remove(&tx, b"intent")?;
        remove(&tx, b"temporary")?;
        tx.commit().map_err(db_error)
    }
    pub(super) fn recover(&self) -> io::Result<()> {
        #[cfg(windows)]
        if let Some((path, name)) = self.read::<(Names, Vec<u8>)>(b"creating")?
            && existing(&self.parent(&path)?, &name)?.is_some()
        {
            return Err(io::Error::other("unverified backup stage retained"));
        }
        if let Some(intent) = self.read::<Intent>(b"intent")? {
            let path = names(&intent.record.binding);
            let dir = self.parent(&path)?;
            if let Some(f) = existing(&dir, path.last().ok_or_else(conflict)?)?
                && id(&f)? == intent.record.id
            {
                verify(&f, &intent.record)?;
                platform::sync_dir(&dir)?;
                if let Some(old) = &intent.old {
                    let prior = self.parent(old)?;
                    if existing(&prior, old.last().ok_or_else(conflict)?)?.is_some() {
                        return Err(conflict());
                    }
                    platform::sync_dir(&prior)?;
                }
                return self.finish(&intent);
            }
        }
        if let Some(tmp) = self.read::<Temporary>(b"temporary")? {
            let dir = self.parent(&tmp.path)?;
            if !tmp.name.starts_with(TMP) || tmp.name.contains(&b'/') {
                return Err(conflict());
            }
            if let Some(f) = existing(&dir, &tmp.name)? {
                if id(&f)? != tmp.id {
                    return Err(conflict());
                }
                #[cfg(unix)]
                platform::unlink(&dir, &tmp.name, tmp.directory)?;
                #[cfg(windows)]
                {
                    platform::unlink(&f)?;
                    drop(f);
                    if existing(&dir, &tmp.name)?.is_some() {
                        return Err(conflict());
                    }
                }
                platform::sync_dir(&dir)?;
            }
        }
        let tx = self.db.begin_write().map_err(db_error)?;
        #[cfg(windows)]
        remove(&tx, b"creating")?;
        remove(&tx, b"attr-intent")?;
        remove(&tx, b"intent")?;
        remove(&tx, b"temporary")?;
        tx.commit().map_err(db_error)
    }
}
