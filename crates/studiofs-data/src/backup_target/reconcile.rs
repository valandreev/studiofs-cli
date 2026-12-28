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
    /// Whether this iteration needed a full inventory walk.
    pub scanned: bool,
    /// First failed job, excluding names and configuration.
    pub failure: Option<PublishError>,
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
        queue::adjust(tx, job.work(), false)?;
        remove(tx, &queue::order(job.sequence))?;
        remove(tx, k)?;
    }
    Ok(())
}
#[cfg(windows)]
fn scan_key(path: &[Vec<u8>]) -> io::Result<Option<Vec<u8>>> {
    if path
        .iter()
        .enumerate()
        .any(|(depth, part)| component(depth, part).is_err())
    {
        return Ok(None);
    }
    key(b'f', path).map(Some)
}
#[cfg(windows)]
#[test]
fn backup_target_ntfs_skip_unrepresentable_in_scan() {
    for name in [MARK, b".STUDIOFS-BACKUP"] {
        assert!(scan_key(&[name.to_vec()]).unwrap().is_none());
        assert!(
            scan_key(&[b"dir".to_vec(), name.to_vec()])
                .unwrap()
                .is_some()
        );
    }
    let mut keys = Vec::new();
    for name in [b"CON".as_slice(), b"a:stream", b"ok", b"\xff"] {
        if let Some(k) = scan_key(&[name.to_vec()]).unwrap() {
            keys.push(k);
        }
    }
    assert_eq!(keys, [b"fok\0".to_vec()]);
}
impl Target {
    fn intact(&self, r: &Record) -> io::Result<bool> {
        Ok(self.verified(r)?.is_some())
    }
    fn up_to_date(&self, source: &BackupSource, r: &Record) -> io::Result<bool> {
        let Some(file) = self.verified(r)? else {
            return Ok(false);
        };
        match &r.file {
            Some((g, _)) => self.attrs_match(r, FileAttrs::read(source, g)?, &file),
            None => Ok(true),
        }
    }
    // Keep the old file intact until both attributes are durable. Reuse
    // the normal intent and digest checks, without any object-store reads.
    pub(super) async fn refresh_attrs(
        &self,
        source: &mut BackupSource,
        g: &Generation,
        r: &mut Record,
        mut file: File,
    ) -> io::Result<()> {
        use std::io::Seek;
        if source
            .file(&names(&g.binding))
            .map_err(|_| conflict())?
            .generation()
            != g
        {
            return Err(conflict());
        }
        let attrs = FileAttrs::read(source, g)?;
        if !self.attrs_match(r, attrs, &file)? {
            file.rewind()?;
            let mut stage = self.stage(&names(&r.binding), false)?;
            io::copy(&mut file, &mut stage.file)?;
            #[cfg(windows)]
            drop(file);
            let loss = self
                .sync_stage(source, g, &stage.file)
                .await
                .map_err(|e| match e {
                    PublishError::Target(err) => err,
                    PublishError::Copy(_) => conflict(),
                })?;
            r.id = id(&stage.file)?;
            self.replace(&stage.parent, &stage.name, r, None, loss)?;
        } else {
            let tx = self.db.begin_write().map_err(db_error)?;
            queue::delivered(&tx, r)?;
            tx.commit().map_err(db_error)?;
        }
        Ok(())
    }
    pub(super) fn verified(&self, r: &Record) -> io::Result<Option<File>> {
        let path = names(&r.binding);
        let Some(f) = existing(&self.parent(&path)?, path.last().ok_or_else(conflict)?)? else {
            return Ok(None);
        };
        verify(&f, r)?;
        Ok(Some(f))
    }

    // The scratch index is never itself authority. Only a successful walk and
    // the same live cut can enable destructive work. A cancelled transaction
    // leaves both the old obligations and their received cursor intact.
    fn scan(
        &self,
        source: &BackupSource,
        cut: i64,
        cancel: &AtomicBool,
        mut observe: impl FnMut(),
    ) -> io::Result<bool> {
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
            observe();
            active(cancel)?;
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
                #[cfg(windows)]
                let Some(k) = scan_key(&path)? else {
                    complete = false;
                    continue;
                };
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
                #[cfg(unix)]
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
                if index
                    .insert(ik.as_slice(), encoded.as_slice())
                    .map_err(db_error)?
                    .is_some()
                {
                    // One inode can have multiple published names. A single
                    // path hint cannot cover all of them on a later update.
                    let mut alias = ik.clone();
                    alias[0] = b'a';
                    index
                        .insert(alias.as_slice(), b"".as_slice())
                        .map_err(db_error)?;
                }
                if let Some(r) = lookup::<Record>(&inventory, &k)?
                    && action.matches(&r)
                    && self.up_to_date(source, &r).unwrap_or(false)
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
                        && let (Some((from, _)), Work::Copy(to)) = (r.file.clone(), next)
                        && same_content(&from, &to)
                        && self.intact(&r).unwrap_or(false)
                    {
                        queue::enqueue(&tx, &Work::Move { from, to })?;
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
                || id(&platform::open(&parent, name)?)? != r.id
            {
                return Err(conflict());
            }
            #[cfg(unix)]
            platform::unlink(&parent, name, r.file.is_none())?;
            #[cfg(windows)]
            platform::retire(f, &parent, name)?;
        }
        platform::sync_dir(&parent)?;
        let tx = self.db.begin_write().map_err(db_error)?;
        remove(&tx, &k)?;
        remove(&tx, &key(b'z', &path)?)?;
        queue::moved(&tx, &r)?;
        tx.commit().map_err(db_error)
    }

    /// Reconcile a frozen view and dispatch a bounded slice of work.
    pub async fn sweep(
        &mut self,
        source: &mut BackupSource,
        cancel: &AtomicBool,
    ) -> Result<Progress, PublishError> {
        self.sweep_observed(source, cancel, || {}).await
    }

    /// Report progress at each local page boundary, before acknowledging it.
    pub async fn sweep_observed(
        &mut self,
        source: &mut BackupSource,
        cancel: &AtomicBool,
        observe: impl FnMut(),
    ) -> Result<Progress, PublishError> {
        self.coverage = None;
        self.iteration(source, cancel, observe).await
    }

    /// Follow one ordered replay interval and service the oldest outstanding
    /// jobs. Restart, ambiguous events and periodic checks require a full walk.
    pub async fn poll(
        &mut self,
        source: &mut BackupSource,
        cancel: &AtomicBool,
    ) -> Result<Progress, PublishError> {
        self.metrics.send_modify(|m| {
            m.active = true;
            m.source_cut = None;
            m.current_bytes = None;
            m.written_bytes = 0;
        });
        let outcome = self.iteration(source, cancel, || {}).await;
        self.metrics.send_modify(|m| {
            m.active = false;
            m.current_bytes = None;
            m.written_bytes = 0;
        });
        self.refresh_counts()?;
        outcome
    }

    /// Run on a dedicated worker runtime. Report failures and back off up to
    /// eight seconds while blocked. Dropping this future leaves no tasks.
    pub async fn follow(
        &mut self,
        source: &mut BackupSource,
        cancel: &AtomicBool,
        mut report: impl FnMut(Result<Progress, PublishError>),
    ) {
        let mut delay = 1;
        while !cancel.load(Ordering::Acquire) {
            let outcome = self.poll(source, cancel).await;
            if cancel.load(Ordering::Acquire) {
                break;
            }
            let blocked = outcome.as_ref().map_or(true, |p| {
                p.delivered == 0 && (p.deferred != 0 || !p.complete)
            });
            report(outcome);
            if !blocked {
                delay = 1
            }
            for _ in 0..delay {
                if cancel.load(Ordering::Acquire) {
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            }
            if blocked {
                delay = (delay * 2).min(8)
            }
        }
    }

    /// Limit all file transfers together. Default 100 Mbit/s.
    pub fn set_download_mbps(&self, rate: std::num::NonZeroU64) {
        self.throttle.set_limits(None, Some(rate.get()))
    }

    fn delta(
        &self,
        source: &BackupSource,
        after: i64,
        cut: i64,
        cancel: &AtomicBool,
    ) -> io::Result<bool> {
        let Some(changed) = source.changed_files(after) else {
            return Ok(false);
        };
        if after < 0 || cut < after || self.cursor()? != after as u64 {
            return Ok(false);
        }
        if cut == after {
            return Ok(true);
        }
        let tx = self.db.begin_write().map_err(db_error)?;
        let mut index = tx.open_table(INDEX).map_err(db_error)?;
        for ino in changed {
            active(cancel)?;
            let mut ik = vec![b'a'];
            ik.extend(ino.to_be_bytes());
            if index.get(ik.as_slice()).map_err(db_error)?.is_some() {
                return Ok(false);
            }
            ik[0] = b'i';
            let Some(Work::Copy(previous)) = lookup::<Work>(&index, &ik)? else {
                return Ok(false);
            };
            let path = names(&previous.binding);
            let Ok(file) = source.file(&path) else {
                return Ok(false);
            };
            if file.generation().binding != previous.binding {
                return Ok(false);
            }
            // SetAttr may leave the payload generation unchanged.
            if file.generation() != &previous
                || !get::<Record>(&tx, &key(b'f', &path)?)?
                    .is_some_and(|r| self.up_to_date(source, &r).unwrap_or(false))
            {
                let work = Work::Copy(file.generation().clone());
                let bytes = encode(&work)?;
                index
                    .insert(ik.as_slice(), bytes.as_slice())
                    .map_err(db_error)?;
                index
                    .insert(key(b'f', &path)?.as_slice(), bytes.as_slice())
                    .map_err(db_error)?;
                queue::enqueue(&tx, &work)?;
            }
        }
        drop(index);
        active(cancel)?;
        put(&tx, b"cursor", &(cut as u64))?;
        tx.commit().map_err(db_error)?;
        Ok(true)
    }

    async fn iteration(
        &mut self,
        source: &mut BackupSource,
        cancel: &AtomicBool,
        observe: impl FnMut(),
    ) -> Result<Progress, PublishError> {
        active(cancel)?;
        let prior = self.coverage.take();
        self.check(0)?;
        self.recover()?;
        let cut = source.reconcile().await.map_err(|_| CopyError::Source)?;
        self.authorize(source)?;
        self.metrics.send_modify(|m| {
            m.source_cut = u64::try_from(cut).ok();
            m.initial = m.delivered_cut.is_none();
            m.scanned = false;
        });
        let mut progress = Progress::default();
        if let Some((after, since)) = prior
            && since.elapsed() < std::time::Duration::from_secs(300)
            && self.delta(source, after, cut, cancel)?
        {
            self.coverage = Some((cut, since));
            progress.complete = true;
        } else {
            progress.scanned = true;
            self.metrics.send_modify(|m| m.scanned = true);
            progress.complete = self.scan(source, cut, cancel, observe)?;
            let current = source.reconcile().await.map_err(|_| CopyError::Source)?;
            self.metrics
                .send_modify(|m| m.source_cut = u64::try_from(current).ok());
            if current != cut {
                progress.complete = false;
            }
            if progress.complete {
                self.coverage = Some((cut, std::time::Instant::now()))
            }
        }
        self.refresh_counts()?;
        let complete = progress.complete;
        let mut refreshed = true;
        for job in self.pending(PAGE)? {
            active(cancel)?;
            if !self.current(&job)? {
                continue;
            }
            if complete && !refreshed && matches!(job.work(), Work::Remove(_) | Work::Move { .. }) {
                if source.reconcile().await.map_err(|_| CopyError::Source)? != cut {
                    progress.complete = false;
                    break;
                }
                refreshed = true;
            }
            let result: Result<(), PublishError> = match job.work() {
                Work::Directory(b) => self.directory_at(source, b).map_err(Into::into),
                Work::Copy(g) => {
                    let path = names(&g.binding);
                    if let Some(mut record) = self.read::<Record>(&key(b'f', &path)?)?
                        && job.work().matches(&record)
                        && let Some(file) = self.verified(&record).transpose()
                    {
                        refreshed = false;
                        match file {
                            Ok(file) => self
                                .refresh_attrs(source, g, &mut record, file)
                                .await
                                .map_err(Into::into),
                            Err(error) => Err(error.into()),
                        }
                    } else {
                        self.metrics
                            .send_modify(|m| m.current_bytes = Some(g.length));
                        refreshed = false;
                        self.copy(source, &path).await.map(|_| ())
                    }
                }
                Work::Move { from, to } if complete => {
                    refreshed = false;
                    self.move_at(source, from, to).await.map_err(Into::into)
                }
                Work::Remove(b) if complete => self.retire(source, b).map_err(Into::into),
                _ => {
                    self.defer(&job)?;
                    continue;
                }
            };
            self.metrics.send_modify(|m| {
                m.current_bytes = None;
                m.written_bytes = 0;
            });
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
                    progress.failure.get_or_insert(e);
                    progress.deferred += 1;
                }
            }
            self.refresh_counts()?;
        }
        if progress.complete && progress.deferred == 0 && self.backlog()?.0 == 0 {
            if progress.delivered != 0 {
                let head = source.reconcile().await.map_err(|_| CopyError::Source)?;
                self.metrics
                    .send_modify(|m| m.source_cut = u64::try_from(head).ok());
                progress.complete = head == cut;
            }
            if progress.complete && self.metrics.borrow().delivered_cut != Some(cut as u64) {
                self.check(0)?;
                self.persist(b"delivered", &(cut as u64))?;
            }
        }
        Ok(progress)
    }
}

/// Aggregate, credential-free progress for a single following worker.
#[derive(Default, Clone, Copy, Debug)]
pub struct Metrics {
    /// Most recently checked authorized controller head.
    pub source_cut: Option<u64>,
    /// Persisted intake position.
    pub received_cut: u64,
    /// Last completely delivered and verified cut.
    pub delivered_cut: Option<u64>,
    /// Outstanding operations, files and logical file bytes.
    pub pending: (u64, u64, u64),
    /// Logical length of the active staging stream.
    pub current_bytes: Option<u64>,
    /// Logical bytes written in the current attempt.
    pub written_bytes: u64,
    /// No fully delivered baseline yet.
    pub initial: bool,
    /// Walking the local replica this cycle.
    pub scanned: bool,
    /// At least one managed file has reduced timestamp or execute fidelity.
    pub attribute_loss: bool,
    /// A poll is in progress.
    pub active: bool,
}
impl Target {
    /// Observe the follow worker without opening its database again.
    pub fn metrics(&self) -> tokio::sync::watch::Receiver<Metrics> {
        self.metrics.subscribe()
    }
    pub(super) fn refresh_counts(&self) -> io::Result<()> {
        let read = self.db.begin_read().map_err(db_error)?;
        let table = read.open_table(TABLE).map_err(db_error)?;
        let loss = table
            .range(b"z".as_slice()..b"{".as_slice())
            .map_err(db_error)?
            .next()
            .transpose()
            .map_err(db_error)?
            .is_some();
        let pending = self.backlog()?;
        let received = self.cursor()?;
        let delivered = self.read::<u64>(b"delivered")?;
        self.metrics.send_modify(|m| {
            m.attribute_loss = loss;
            m.pending = pending;
            m.received_cut = received;
            m.delivered_cut = delivered;
            if m.source_cut.is_none() {
                m.initial = delivered.is_none();
            }
        });
        Ok(())
    }
}
