use super::*;
use std::sync::atomic::AtomicBool;
/// One cycle's observed progress.
#[derive(Default, Debug)]
pub struct Progress {
    /// Successful publications or removals.
    pub delivered: usize,
    /// Deferred paths.
    pub deferred: usize,
    /// Complete authorized coverage.
    pub complete: bool,
}
use std::sync::atomic::Ordering;
const INDEX: TableDefinition<&[u8], &[u8]> = TableDefinition::new("coverage-v1");
const PAGE: usize = 128;

fn active(cancel: &AtomicBool) -> io::Result<()> {
    if cancel.load(Ordering::Acquire) {
        return Err(io::ErrorKind::Interrupted.into());
    }
    Ok(())
}
fn inode(b: &Binding) -> io::Result<[u8; 8]> {
    Ok(b.chain.last().ok_or_else(conflict)?.1.to_be_bytes())
}
fn lookup<T: DeserializeOwned>(
    table: &impl ReadableTable<&'static [u8], &'static [u8]>,
    k: &[u8],
) -> io::Result<Option<T>> {
    table
        .get(k)
        .map_err(db_error)?
        .map(|v| decode(v.value()))
        .transpose()
}
fn discard(tx: &WriteTransaction, k: &[u8]) -> io::Result<()> {
    if let Some(job) = get::<Job>(tx, k)? {
        remove(tx, &queue::order(job.sequence))?;
        remove(tx, k)?;
    }
    Ok(())
}
impl Target {
    fn intact(&self, r: &Record) -> io::Result<bool> {
        let path = names(&r.binding);
        let Some(f) = existing(&self.parent(&path)?, path.last().ok_or_else(conflict)?)? else {
            return Ok(false);
        };
        verify(&f, r)?;
        Ok(true)
    }

    // The scratch index is never itself authority. Only a successful walk and
    // the same live cut can enable destructive work. A cancelled transaction
    // leaves both the old obligations and their received cursor intact.
    fn scan(&self, source: &BackupSource, cut: i64, cancel: &AtomicBool) -> io::Result<bool> {
        let through = u64::try_from(cut).map_err(db_error)?;
        if through < self.cursor()? {
            return Err(conflict());
        }
        let read = self.db.begin_read().map_err(db_error)?;
        let inventory = read.open_table(TABLE).map_err(db_error)?;
        let tx = self.db.begin_write().map_err(db_error)?;
        tx.delete_table(INDEX).map_err(db_error)?;
        let mut index = tx.open_table(INDEX).map_err(db_error)?;
        let mut complete = true;
        let mut stack = vec![(Names::new(), Vec::new())];
        while let Some((path, after)) = stack.pop() {
            active(cancel)?;
            let page = source
                .children(cut, &path, &after, PAGE)
                .map_err(|_| conflict())?;
            complete &= !page.incomplete;
            if let Some(next) = page.resume {
                if next <= after {
                    return Err(conflict());
                }
                stack.push((path, next));
            }
            for binding in page.entries {
                active(cancel)?;
                let path = names(&binding);
                if path.len() > 256 {
                    return Err(conflict());
                }
                let action = match binding.kind {
                    FileType::Directory => {
                        stack.push((path.clone(), vec![]));
                        Work::Directory(binding)
                    }
                    FileType::RegularFile => {
                        let generation = source
                            .file(&path)
                            .map_err(|_| conflict())?
                            .generation()
                            .clone();
                        if generation.binding != binding {
                            return Err(conflict());
                        }
                        Work::Copy(generation)
                    }
                    _ => {
                        complete = false;
                        continue;
                    }
                };
                let k = key(b'f', &path)?;
                let encoded = encode(&action)?;
                if index
                    .insert(k.as_slice(), encoded.as_slice())
                    .map_err(db_error)?
                    .is_some()
                {
                    return Err(conflict());
                }
                let mut ik = vec![b'i'];
                ik.extend(inode(action.binding())?);
                index
                    .insert(ik.as_slice(), encoded.as_slice())
                    .map_err(db_error)?;
                if let Some(r) = lookup::<Record>(&inventory, &k)?
                    && action.matches(&r)
                    && self.intact(&r).unwrap_or(false)
                {
                    discard(&tx, &key(b'q', &path)?)?;
                } else {
                    queue::enqueue(&tx, &action)?;
                }
            }
        }
        if complete {
            // Remove stale work for paths which vanished before first delivery.
            for row in inventory
                .range(b"q".as_slice()..b"r".as_slice())
                .map_err(db_error)?
            {
                active(cancel)?;
                let (k, v) = row.map_err(db_error)?;
                let job: Job = decode(v.value())?;
                let fk = key(b'f', &names(job.work().binding()))?;
                if index.get(fk.as_slice()).map_err(db_error)?.is_none() {
                    discard(&tx, k.value())?
                }
            }
            // Children precede their directories. A surviving inode at another
            // name must be delivered before its last good copy can be removed.
            for row in inventory
                .range(b"f".as_slice()..b"g".as_slice())
                .map_err(db_error)?
                .rev()
            {
                active(cancel)?;
                let (k, v) = row.map_err(db_error)?;
                if index.get(k.value()).map_err(db_error)?.is_some() {
                    continue;
                }
                let r: Record = decode(v.value())?;
                if !source.vacated(&r.binding).map_err(|_| conflict())? {
                    continue;
                }
                let mut ik = vec![b'i'];
                ik.extend(inode(&r.binding)?);
                if let Some(next) = lookup::<Work>(&index, &ik)? {
                    let dest = key(b'f', &names(next.binding()))?;
                    if !lookup::<Record>(&inventory, &dest)?
                        .is_some_and(|rec| next.matches(&rec) && self.intact(&rec).unwrap_or(false))
                    {
                        if let (Some((from, _)), Work::Copy(to)) = (r.file.clone(), next)
                            && same_content(&from, &to)
                            && self.intact(&r).unwrap_or(false)
                        {
                            queue::enqueue(&tx, &Work::Move { from, to })?;
                        }
                    }
                }
                queue::enqueue(&tx, &Work::Remove(r.binding))?;
            }
            put(&tx, b"cursor", &through)?;
        }
        drop(index);
        active(cancel)?;
        self.check(0)?;
        tx.commit().map_err(db_error)?;
        Ok(complete)
    }

    fn retire(&self, source: &BackupSource, b: &Binding) -> io::Result<()> {
        self.authorize(source)?;
        let path = names(b);
        let k = key(b'f', &path)?;
        let r = self.read::<Record>(&k)?.ok_or_else(conflict)?;
        if r.binding != *b || !source.vacated(b).map_err(|_| conflict())? {
            return Err(conflict());
        }
        let read = self.db.begin_read().map_err(db_error)?;
        let index = read.open_table(INDEX).map_err(db_error)?;
        let mut ik = vec![b'i'];
        ik.extend(inode(b)?);
        if let Some(next) = lookup::<Work>(&index, &ik)? {
            let rec = self
                .read::<Record>(&key(b'f', &names(next.binding()))?)?
                .ok_or_else(conflict)?;
            if !next.matches(&rec) || !self.intact(&rec)? {
                return Err(conflict());
            }
        }
        let name = path.last().ok_or_else(conflict)?;
        let parent = self.parent(&path)?;
        if let Some(f) = existing(&parent, name)? {
            verify(&f, &r)?;
            if id(&self.parent(&path)?)? != id(&parent)?
                || id(&at(&parent, name, O::RDONLY)?)? != r.id
            {
                return Err(conflict());
            }
            let flags = if r.file.is_some() {
                fs::AtFlags::empty()
            } else {
                fs::AtFlags::REMOVEDIR
            };
            fs::unlinkat(&parent, name.as_slice(), flags)?;
        }
        parent.sync_all()?;
        let tx = self.db.begin_write().map_err(db_error)?;
        remove(&tx, &k)?;
        queue::moved(&tx, &r)?;
        tx.commit().map_err(db_error)
    }

    /// Reconcile a frozen view and dispatch a bounded slice of work.
    pub async fn sweep(
        &mut self,
        source: &mut BackupSource,
        cancel: &AtomicBool,
    ) -> Result<Progress, PublishError> {
        active(cancel)?;
        self.check(0)?;
        self.recover()?;
        let cut = source.reconcile().await.map_err(|_| CopyError::Source)?;
        self.authorize(source)?;
        let complete = self.scan(source, cut, cancel)?;
        let mut progress = Progress {
            complete,
            ..Default::default()
        };
        let current = source.reconcile().await.map_err(|_| CopyError::Source)?;
        if current != cut {
            progress.complete = false;
            return Ok(progress);
        }
        let mut refreshed = true;
        for job in self.pending(PAGE)? {
            active(cancel)?;
            if !self.current(&job)? {
                continue;
            }
            if !refreshed && matches!(job.work(), Work::Remove(_) | Work::Move { .. }) {
                if source.reconcile().await.map_err(|_| CopyError::Source)? != cut {
                    progress.complete = false;
                    break;
                }
                refreshed = true;
            }
            let result: Result<(), PublishError> = match job.work() {
                Work::Directory(b) => self.directory_at(source, b).map_err(Into::into),
                Work::Copy(g) => {
                    refreshed = false;
                    self.copy(source, &names(&g.binding)).await.map(|_| ())
                }
                Work::Move { from, to } if complete => {
                    self.move_at(source, from, to).map_err(Into::into)
                }
                Work::Remove(b) if complete => self.retire(source, b).map_err(Into::into),
                _ => {
                    self.defer(&job)?;
                    continue;
                }
            };
            match result {
                Ok(()) => progress.delivered += 1,
                Err(e) => {
                    self.check(0)?;
                    if matches!(
                        &e,
                        PublishError::Copy(CopyError::Full | CopyError::ReadOnly)
                    ) || matches!(&e,PublishError::Target(e) if matches!(e.kind(),io::ErrorKind::StorageFull|io::ErrorKind::ReadOnlyFilesystem))
                    {
                        return Err(e);
                    }
                    self.defer(&job)?;
                    progress.deferred += 1;
                }
            }
        }
        Ok(progress)
    }
}
