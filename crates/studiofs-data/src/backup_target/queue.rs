//! A single immediate redb commit covers a received cut, coalesced bindings
//! and their fair scheduling index. No independent "delivered" watermark.
use super::*;
/// One outstanding obligation. A removal is only a candidate. Consumers
/// must independently verify source authority before acting on it.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum Work {
    /// Deliver this generation.
    Copy(Generation),
    /// Materialize a directory.
    Directory(Binding),
    /// Prefer a local move when both bindings still match.
    Move {
        /// Last delivered identity.
        from: Generation,
        /// Newly published identity.
        to: Generation,
    },
    /// Reconcile a previously managed binding.
    Remove(Binding),
}
impl Work {
    pub(super) fn binding(&self) -> &Binding {
        match self {
            Self::Copy(g) | Self::Move { to: g, .. } => &g.binding,
            Self::Directory(b) | Self::Remove(b) => b,
        }
    }
    pub(super) fn matches(&self, r: &Record) -> bool {
        match self {
            Self::Copy(g) | Self::Move { to: g, .. } => {
                r.file.as_ref().is_some_and(|(prior, _)| g == prior)
            }
            Self::Directory(b) => b == &r.binding && r.file.is_none(),
            Self::Remove(_) => false,
        }
    }
}
/// A revision-specific handle. Coalescing or deferral invalidates old handles.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Job {
    pub(super) sequence: u64,
    work: Work,
}
impl Job {
    /// The pending action.
    pub fn work(&self) -> &Work {
        &self.work
    }
}
pub(super) fn order(seq: u64) -> [u8; 9] {
    let mut bytes = [b'w'; 9];
    bytes[1..].copy_from_slice(&seq.to_be_bytes());
    bytes
}
pub(super) fn enqueue(tx: &WriteTransaction, work: &Work) -> io::Result<()> {
    let k = key(b'q', &names(work.binding()))?;
    if let Some(old) = get::<Job>(tx, &k)? {
        if old.work == *work {
            return Ok(());
        }
        adjust(tx, &old.work, false)?;
        remove(tx, &order(old.sequence))?
    }
    adjust(tx, work, true)?;
    let sequence = get::<u64>(tx, b"sequence")?
        .unwrap_or(0)
        .checked_add(1)
        .ok_or_else(conflict)?;
    put(tx, b"sequence", &sequence)?;
    put(
        tx,
        &k,
        &Job {
            sequence,
            work: work.clone(),
        },
    )?;
    put(tx, &order(sequence), &k)
}
pub(super) fn moved(tx: &WriteTransaction, prior: &Record) -> io::Result<()> {
    let k = key(b'q', &names(&prior.binding))?;
    if let Some(job) = get::<Job>(tx, &k)?
        && matches!(job.work,Work::Remove(ref binding) if binding==&prior.binding)
    {
        adjust(tx, &job.work, false)?;
        remove(tx, &order(job.sequence))?;
        remove(tx, &k)?;
    }
    Ok(())
}
pub(super) fn delivered(tx: &WriteTransaction, r: &Record) -> io::Result<()> {
    let k = key(b'q', &names(&r.binding))?;
    if let Some(job) = get::<Job>(tx, &k)?
        && job.work.matches(r)
    {
        adjust(tx, &job.work, false)?;
        remove(tx, &order(job.sequence))?;
        remove(tx, &k)?;
    }
    Ok(())
}
impl Target {
    /// Last received cut, including work still awaiting publication.
    pub fn cursor(&self) -> io::Result<u64> {
        Ok(self.read(b"cursor")?.unwrap_or(0))
    }
    /// Accept one complete ordered input range. A repeated cut can enqueue
    /// reconciliation repairs. Backpressure is the caller's responsibility.
    pub fn receive(&mut self, after: u64, through: u64, work: &[Work]) -> io::Result<()> {
        self.coverage = None;
        if through < after || after != self.cursor()? || work.len() > 4096 {
            return Err(conflict());
        }
        let tx = self.db.begin_write().map_err(db_error)?;
        for item in work {
            if item.binding().volume != self.owner.volume {
                return Err(conflict());
            }
            match item {
                Work::Directory(b) if b.kind != FileType::Directory => return Err(conflict()),
                Work::Copy(g) if g.binding.kind != FileType::RegularFile => return Err(conflict()),
                Work::Move { from, to } => {
                    if !same_content(from, to) || names(&from.binding) == names(&to.binding) {
                        return Err(conflict());
                    }
                    // Keep the old name independently recoverable if a later event
                    // supersedes the destination before the move completes.
                    enqueue(&tx, item)?;
                    enqueue(&tx, &Work::Remove(from.binding.clone()))?;
                    continue;
                }
                _ => {}
            }
            enqueue(&tx, item)?;
        }
        put(&tx, b"cursor", &through)?;
        tx.commit().map_err(db_error)
    }
    /// Return the oldest obligations without claiming or losing them.
    pub fn pending(&self, limit: usize) -> io::Result<Vec<Job>> {
        if !(1..=4096).contains(&limit) {
            return Err(conflict());
        }
        let tx = self.db.begin_read().map_err(db_error)?;
        let table = tx.open_table(TABLE).map_err(db_error)?;
        let mut jobs = Vec::new();
        for row in table
            .range(b"w".as_slice()..b"x".as_slice())
            .map_err(db_error)?
            .take(limit)
        {
            let (_, value) = row.map_err(db_error)?;
            let k: Vec<u8> = decode(value.value())?;
            jobs.push(decode(
                table
                    .get(k.as_slice())
                    .map_err(db_error)?
                    .ok_or_else(conflict)?
                    .value(),
            )?);
        }
        Ok(jobs)
    }
    /// Check again before acting. This never confers source delete authority.
    pub fn current(&self, job: &Job) -> io::Result<bool> {
        Ok(self
            .read::<Job>(&key(b'q', &names(job.work.binding()))?)?
            .as_ref()
            == Some(job))
    }
    /// Move a failed item behind unrelated work without changing the cursor.
    pub fn defer(&mut self, job: &Job) -> io::Result<()> {
        if !self.current(job)? {
            return Err(conflict());
        }
        let tx = self.db.begin_write().map_err(db_error)?;
        adjust(&tx, &job.work, false)?;
        remove(&tx, &key(b'q', &names(job.work.binding()))?)?;
        remove(&tx, &order(job.sequence))?;
        enqueue(&tx, &job.work)?;
        tx.commit().map_err(db_error)
    }
    /// Last delivered file identity. Verify physical contents before reuse.
    pub fn committed(&self, path: &[Vec<u8>]) -> io::Result<Option<Generation>> {
        Ok(self
            .read::<Record>(&key(b'f', path)?)?
            .and_then(|r| r.file.map(|(g, _)| g)))
    }
}
#[test]
fn backup_target_receive() {
    let (_d, s, t) = tests::fixture();
    let mut a = Target::open(&s, &t, "vol", "a").unwrap();
    let first = Work::Copy(generation(b"a", 1));
    let second = Work::Copy(generation(b"b", 1));
    assert!(
        a.receive(0, 1, &[first.clone(), Work::Copy(generation(b"..", 1))])
            .is_err()
    );
    assert_eq!(a.cursor().unwrap(), 0);
    assert!(a.pending(2).unwrap().is_empty());
    a.receive(0, 1, &[first, second.clone()]).unwrap();
    drop(a);
    let mut a = Target::open(&s, &t, "vol", "a").unwrap();
    assert_eq!(a.cursor().unwrap(), 1);
    let jobs = a.pending(2).unwrap();
    assert_eq!(jobs.len(), 2);
    a.defer(&jobs[0]).unwrap();
    assert_eq!(a.pending(1).unwrap()[0].work, second);
    let old = generation(b"a", 1);
    a.receive(1, 2, &[Work::Remove(old.binding)]).unwrap();
    let stale = a.pending(2).unwrap().pop().unwrap();
    let new = generation(b"a", 2);
    a.receive(2, 3, &[Work::Copy(new.clone())]).unwrap();
    assert!(!a.current(&stale).unwrap());
    assert!(a.defer(&stale).is_err());
    assert!(a.receive(1, 2, &[]).is_err());
    publication_tests::install(&a, new.clone(), b"next").unwrap();
    assert_eq!(a.committed(&names(&new.binding)).unwrap(), Some(new));
    assert_eq!(a.pending(8).unwrap().len(), 1);
    assert_eq!(a.cursor().unwrap(), 3);
}

#[test]
fn backup_target_metrics() {
    let (_d, s, t) = tests::fixture();
    let mut target = Target::open(&s, &t, "vol", "a").unwrap();
    let mut new = generation(b"a", 2);
    new.length = 9;
    target
        .receive(
            0,
            4,
            &[
                Work::Copy(generation(b"a", 1)),
                Work::Copy(new.clone()),
                Work::Copy(generation(b"b", 2)),
            ],
        )
        .unwrap();
    let job = target.pending(1).unwrap().remove(0);
    target.defer(&job).unwrap();
    assert_eq!(target.backlog().unwrap(), (2, 2, 13));
    drop(target);
    let target = Target::open(&s, &t, "vol", "a").unwrap();
    publication_tests::install(&target, new, b"123456789").unwrap();
    assert_eq!(target.backlog().unwrap(), (1, 1, 4));
}
impl Target {
    /// Pending jobs, file publications and logical bytes.
    pub fn backlog(&self) -> io::Result<(u64, u64, u64)> {
        self.read(b"backlog")?.ok_or_else(conflict)
    }
}

// Keep the counters in the same transaction as the coalescing index.
// A move counts its logical file length even when it avoids a download.
type Totals = (u64, u64, u64);
fn update(total: Totals, work: &Work, add: bool) -> io::Result<Totals> {
    let length = match work {
        Work::Copy(g) | Work::Move { to: g, .. } => Some(g.length),
        _ => None,
    };
    let change = |n: u64, by: u64| {
        if add {
            n.checked_add(by)
        } else {
            n.checked_sub(by)
        }
        .ok_or_else(conflict)
    };
    Ok((
        change(total.0, 1)?,
        change(total.1, u64::from(length.is_some()))?,
        change(total.2, length.unwrap_or_default())?,
    ))
}
pub(super) fn adjust(tx: &WriteTransaction, work: &Work, add: bool) -> io::Result<()> {
    let total = get(tx, b"backlog")?.ok_or_else(conflict)?;
    put(tx, b"backlog", &update(total, work, add)?)
}
pub(super) fn initialize(tx: &WriteTransaction) -> io::Result<()> {
    if get::<Totals>(tx, b"backlog")?.is_some() {
        return Ok(());
    }
    let mut total = Totals::default();
    {
        let table = tx.open_table(TABLE).map_err(db_error)?;
        for row in table
            .range(b"q".as_slice()..b"r".as_slice())
            .map_err(db_error)?
        {
            let (_, v) = row.map_err(db_error)?;
            total = update(total, decode::<Job>(v.value())?.work(), true)?;
        }
    }
    put(tx, b"backlog", &total)
}
