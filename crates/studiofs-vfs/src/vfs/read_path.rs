#[cfg(feature = "local-demand")]
use super::demand::ReadOrigin;
use super::file_session::ReadAheadToken;
use super::overlay::PendingOverlayBlockSource;
use super::writer_stack::WriterStackReadClaim;
use super::{
    ATTR_CACHE_TTL, AccessLevel, ForegroundReadScope, PUBLISHED_READ_PLAN_CACHE_WINDOW_BLOCKS,
    PrefetchBatch, PrefetchReadContext, PublishedReadPlanCacheKey, ReadRequestContext, StudioVfs,
    SupersedeCheck, SupersedeOutcome, VfsError, VfsResult,
};
use crate::VfsMeta;
use crate::access::AccessClass;
use crate::runtime::{run_local_cache_io, run_meta};
use crate::utils::{IntervalRange, subtract_claimed_range};
use bytes::Bytes;
use futures::{StreamExt, stream};
use smallvec::{SmallVec, smallvec};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Instant;
use studiofs_meta::MetaError;
use studiofs_meta::schema::{
    DEFAULT_CHUNK_SIZE, FileType, ResolvedSliceSource, ResolvedSliceSpan,
    UploadState as MetaUploadState, chunk_start_offset,
};
use studiofs_meta::types::{Ino, InodeAttr, PayloadRef, block_index_from_offset};
use tracing::{debug, error, info, trace, warn};

type ReadRange = IntervalRange;

#[derive(Debug, Clone)]
#[cfg_attr(test, derive(PartialEq))]
enum ReadSegmentSource {
    Dirty { data: Bytes, block_offset: u64 },
    LocalPayload { object_id: u64, data_offset: u32 },
    PendingOverlay { data: Bytes, block_offset: u32 },
    PendingExtent { object_id: u64, block_offset: u32 },
    Overlay { payload: PayloadRef },
    Base { payload: PayloadRef },
    Zero,
}

#[derive(Debug, Clone)]
#[cfg_attr(test, derive(PartialEq))]
struct ReadSegment {
    range: ReadRange,
    source: ReadSegmentSource,
}

type ReadRangeList = SmallVec<[ReadRange; 8]>;
type ReadBlockList = SmallVec<[u32; 16]>;
const MAX_FOREGROUND_COLD_READ_FETCH_IN_FLIGHT: usize = 64;
/// A read fans out across committed local payload objects only when it spans at
/// least this many runs and bytes; smaller reads stay on the serial path.
const PARALLEL_LOCAL_READ_MIN_RUNS: usize = 2;
const PARALLEL_LOCAL_READ_MIN_BYTES: usize = 2 * 1024 * 1024;
const PARALLEL_LOCAL_READ_MAX_THREADS: usize = 8;

/// A run of adjacent segments backed by one local object, planned for the
/// concurrent pre-pass.
struct PlannedLocalRun {
    segments: std::ops::Range<usize>,
    /// Committed (`Base`/`Overlay`) run, as opposed to a local-dirty or
    /// pending-extent run.
    committed: bool,
    object_id: u64,
    block_offset: usize,
    dst_start: usize,
    dst_end: usize,
}

/// One local run read straight into its disjoint slice of the output.
struct LocalRunRead<'a> {
    segments: std::ops::Range<usize>,
    committed: bool,
    object_id: u64,
    block_offset: usize,
    dst: &'a mut [u8],
    read: Option<usize>,
    io_ns: u64,
}

struct ReadClaimBuffers {
    claimed: ReadRangeList,
    scratch: ReadRangeList,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RemoteFetchMode {
    ForegroundColdRead,
    BestEffortPrefetch,
}

impl ReadClaimBuffers {
    fn new() -> Self {
        Self {
            claimed: ReadRangeList::new(),
            scratch: ReadRangeList::new(),
        }
    }
}

/// The proof belongs to this immutable graph and travels with its cache entry.
/// Locally stable snapshots can share the cache but never establish this proof.
#[derive(Clone, Copy, Debug)]
pub(super) struct ReadSlices<T = Arc<[ResolvedSliceSpan]>> {
    spans: T,
    ordered_base: bool,
}

impl From<Arc<[ResolvedSliceSpan]>> for ReadSlices {
    fn from(spans: Arc<[ResolvedSliceSpan]>) -> Self {
        Self {
            spans,
            ordered_base: false,
        }
    }
}

impl ReadSlices {
    fn view(&self) -> ReadSlices<&[ResolvedSliceSpan]> {
        ReadSlices {
            spans: &self.spans,
            ordered_base: self.ordered_base,
        }
    }

    fn published(spans: Arc<[ResolvedSliceSpan]>) -> Self {
        let ordered_base = Self::is_ordered_base(&spans);
        Self {
            spans,
            ordered_base,
        }
    }

    fn is_ordered_base(spans: &[ResolvedSliceSpan]) -> bool {
        let mut previous_end = 0;
        spans.iter().all(|span| {
            let range = match span.source {
                ResolvedSliceSource::Base => validated_mapping(span).ok().map(|(range, _)| range),
                ResolvedSliceSource::Hole | ResolvedSliceSource::BaseTombstone
                    if span.payload.is_none() && span.range.end <= DEFAULT_CHUNK_SIZE =>
                {
                    span.chunk_id
                        .0
                        .checked_mul(u64::from(DEFAULT_CHUNK_SIZE))
                        .and_then(|base| {
                            ReadRange::new(
                                base.checked_add(span.range.start.into())?,
                                base.checked_add(span.range.end.into())?,
                            )
                        })
                }
                _ => None,
            };
            let Some(range) = range else { return false };
            let ordered = range.start() >= previous_end;
            previous_end = range.end();
            ordered
        })
    }
}

struct ReadDataPlanner {
    #[cfg(test)]
    span_visits: usize,
    #[cfg(test)]
    interval_visits: usize,
    requested: ReadRange,
    unresolved: ReadRangeList,
    segments: Vec<ReadSegment>,
    claim_buffers: ReadClaimBuffers,
}

/// Validate the entire resolved mapping before clipping it to a read or
/// using a local extent as a shortcut. Holes and tombstones have no mapping.
pub(super) fn validated_mapping(span: &ResolvedSliceSpan) -> VfsResult<(ReadRange, PayloadRef)> {
    let block = span.payload.as_ref().ok_or_else(|| {
        VfsError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "mapped slice has no payload reference",
        ))
    })?;
    let invalid = || {
        VfsError::Fetch(crate::fetch::FetchError::CorruptFragment {
            object_id: block.object_id,
            reason: "invalid committed payload range".into(),
        })
    };
    if span.range.end > DEFAULT_CHUNK_SIZE
        || span.range.len() != block.length
        || block.offset.checked_add(block.length).is_none()
    {
        return Err(invalid());
    }
    let chunk_base = span
        .chunk_id
        .0
        .checked_mul(u64::from(DEFAULT_CHUNK_SIZE))
        .ok_or_else(invalid)?;
    let span_range = ReadRange::new(
        chunk_base
            .checked_add(u64::from(span.range.start))
            .ok_or_else(invalid)?,
        chunk_base
            .checked_add(u64::from(span.range.end))
            .ok_or_else(invalid)?,
    )
    .ok_or_else(invalid)?;
    Ok((span_range, *block))
}

impl ReadDataPlanner {
    fn new(offset: u64, length: u64) -> Option<Self> {
        let read_end = offset.checked_add(length)?;
        let requested = ReadRange::new(offset, read_end)?;
        Some(Self {
            requested,
            #[cfg(test)]
            span_visits: 0,
            #[cfg(test)]
            interval_visits: 0,
            unresolved: smallvec![requested],
            segments: Vec::new(),
            claim_buffers: ReadClaimBuffers::new(),
        })
    }

    fn is_complete(&self) -> bool {
        self.unresolved.is_empty()
    }

    fn claim_range(&mut self, candidate: ReadRange) {
        #[cfg(test)]
        {
            self.interval_visits += self.unresolved.len();
        }
        Self::claim_unresolved_ranges(&mut self.unresolved, candidate, &mut self.claim_buffers);
    }

    #[cfg(test)]
    fn claim_resolved_metadata(mut self, resolved: &[ResolvedSliceSpan]) -> Self {
        self.claim_resolved_metadata_in_place(resolved).unwrap();
        self
    }

    fn claim_prepared(&mut self, snapshot: ReadSlices<&[ResolvedSliceSpan]>) -> VfsResult<()> {
        let resolved = snapshot.spans;
        if !snapshot.ordered_base {
            return self.claim_resolved_metadata_in_place(resolved);
        }

        // The entire window was validated before admission. Its absolute ends
        // increase, so a seek can skip the prefix, including any explicit holes.
        let Some(first_gap) = self.unresolved.first() else {
            return Ok(());
        };
        let first = resolved.partition_point(|span| {
            #[cfg(test)]
            {
                self.span_visits += 1;
            }
            chunk_start_offset(span.chunk_id, DEFAULT_CHUNK_SIZE) + u64::from(span.range.end)
                <= first_gap.start()
        });
        // Subtraction preserves ordered, disjoint gaps, even when earlier
        // sources competed for the same bytes. Never revisit their ownership.
        // Keep a mapping at the cursor if it extends across a claimed region.
        let spans = resolved[first..].iter();
        #[cfg(test)]
        let spans = spans.inspect(|_| self.span_visits += 1);
        let mut bases = spans
            .take_while(|span| {
                chunk_start_offset(span.chunk_id, DEFAULT_CHUNK_SIZE) + u64::from(span.range.start)
                    < self.requested.end()
            })
            .filter(|span| span.source == ResolvedSliceSource::Base)
            .peekable();
        for gap in self.unresolved.drain(..) {
            let mut cursor = gap.start();
            while let Some(span) = bases.peek() {
                #[cfg(test)]
                {
                    self.interval_visits += 1;
                }
                let (range, mut payload) = validated_mapping(span)?;
                if range.start() >= gap.end() {
                    break;
                }
                if range.end() <= gap.end() {
                    bases.next();
                }
                let Some(overlap) = range.intersection(gap) else {
                    continue;
                };
                if let Some(hole) = ReadRange::new(cursor, overlap.start()) {
                    self.segments.push(ReadSegment {
                        range: hole,
                        source: ReadSegmentSource::Zero,
                    });
                }
                payload.offset += (overlap.start() - range.start()) as u32;
                payload.length = (overlap.end() - overlap.start()) as u32;
                self.segments.push(ReadSegment {
                    range: overlap,
                    source: ReadSegmentSource::Base { payload },
                });
                cursor = overlap.end();
                if cursor == gap.end() {
                    break;
                }
            }
            if let Some(tail) = ReadRange::new(cursor, gap.end()) {
                self.segments.push(ReadSegment {
                    range: tail,
                    source: ReadSegmentSource::Zero,
                });
            }
        }
        Ok(())
    }

    fn claim_resolved_metadata_in_place(
        &mut self,
        resolved: &[ResolvedSliceSpan],
    ) -> VfsResult<()> {
        self.claim_meta_spans(resolved.iter(), ResolvedSliceSource::Overlay, |payload| {
            ReadSegmentSource::Overlay { payload }
        })?;
        self.claim_meta_spans(resolved.iter(), ResolvedSliceSource::Base, |payload| {
            ReadSegmentSource::Base { payload }
        })
    }

    fn claim_meta_spans<'b, I, F>(
        &mut self,
        resolved: I,
        source_filter: ResolvedSliceSource,
        source_ctor: F,
    ) -> VfsResult<()>
    where
        I: Iterator<Item = &'b ResolvedSliceSpan>,
        F: Fn(PayloadRef) -> ReadSegmentSource + Copy,
    {
        for span in resolved {
            #[cfg(test)]
            {
                self.span_visits += 1;
            }
            if self.is_complete() {
                break;
            }
            if span.source != source_filter {
                continue;
            }
            let (span_range, block) = validated_mapping(span)?;
            let Some(clipped) = span_range.intersection(self.requested) else {
                continue;
            };
            self.claim_range(clipped);
            let claim_buffers = &self.claim_buffers;
            let segments = &mut self.segments;
            for overlap in &claim_buffers.claimed {
                // Both offsets fit the validated chunk and payload ranges.
                let delta = (overlap.start() - span_range.start()) as u32;
                let mut planned_block = block;
                planned_block.offset += delta;
                planned_block.length = (overlap.end() - overlap.start()) as u32;
                segments.push(ReadSegment {
                    range: *overlap,
                    source: source_ctor(planned_block),
                });
            }
        }
        Ok(())
    }

    fn finish(mut self) -> Vec<ReadSegment> {
        for gap in self.unresolved {
            self.segments.push(ReadSegment {
                range: gap,
                source: ReadSegmentSource::Zero,
            });
        }
        self.segments
    }

    fn claim_unresolved_ranges(
        unresolved: &mut ReadRangeList,
        candidate: ReadRange,
        buffers: &mut ReadClaimBuffers,
    ) {
        buffers.claimed.clear();
        buffers.scratch.clear();
        subtract_claimed_range(
            unresolved.drain(..),
            candidate,
            &mut buffers.scratch,
            &mut buffers.claimed,
        );
        std::mem::swap(unresolved, &mut buffers.scratch);
    }
}

enum WriterClaims<'a> {
    Copied(&'a [WriterStackReadClaim]),
    Snapshot(&'a [WriterStackReadClaim]),
}

struct DataReader<'a> {
    demand_prefix: usize,
    vfs: &'a StudioVfs,
    ino: Ino,
    offset: u64,
    length: u64,
    pending_content_epoch: Option<u64>,
    resolved_regular_file_slices: Option<ReadSlices<&'a [ResolvedSliceSpan]>>,
    #[cfg(feature = "local-demand")]
    origin: ReadOrigin,
    allow_partial_remote_read: bool,
    restore_local_only: bool,
}

impl<'a> DataReader<'a> {
    fn new(
        vfs: &'a StudioVfs,
        ino: Ino,
        offset: u64,
        length: u64,
        pending_content_epoch: Option<u64>,
        resolved_regular_file_slices: Option<&'a [ResolvedSliceSpan]>,
    ) -> Self {
        Self {
            vfs,
            ino,
            offset,
            length,
            pending_content_epoch,
            resolved_regular_file_slices: resolved_regular_file_slices.map(|spans| ReadSlices {
                spans,
                ordered_base: false,
            }),
            demand_prefix: 0,
            #[cfg(feature = "local-demand")]
            origin: ReadOrigin::Maintenance,
            allow_partial_remote_read: false,
            restore_local_only: false,
        }
    }

    async fn read_into(&self, buffer: &mut [u8]) -> VfsResult<usize> {
        let length = usize::try_from(self.length)
            .map_err(|_| VfsError::Other("read length does not fit usize".into()))?;
        let buffer = buffer
            .get_mut(..length)
            .ok_or_else(|| VfsError::Other("read exceeds destination buffer".into()))?;
        let writer_stack_claims =
            self.vfs
                .state
                .writer_stack
                .copy_read_spans_into(self.ino, self.offset, buffer);
        let mut segments = self
            .build_segments_excluding(WriterClaims::Copied(&writer_stack_claims))
            .await?;
        segments.sort_by_key(|segment| segment.range.start());
        Self::log_debug_target_segments(self.vfs, self.ino, self.offset, self.length, &segments);
        // Claims are generated inside this read range; track the furthest byte
        // already satisfied by the direct writer-stack copy.
        let writer_stack_written = writer_stack_claims
            .iter()
            .filter_map(|claim| usize::try_from(claim.end.saturating_sub(self.offset)).ok())
            .max()
            .unwrap_or(0);
        if !self.restore_local_only
            && !self.allow_partial_remote_read
            && !self.vfs.is_scratch_inode(self.ino)?
        {
            Self::fetch_missing_remote_blocks(self.vfs, &segments).await?;
        }
        let written = self
            .assemble_into(&segments, buffer)
            .await?
            .max(writer_stack_written);
        if written != length {
            return Err(VfsError::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "incomplete file read",
            )));
        }
        if self.demand_prefix > 0 && self.vfs.fetch_scheduler.has_speculation() {
            let end = self.offset.saturating_add(self.demand_prefix as u64);
            for segment in &segments {
                if segment.range.start() >= end {
                    break;
                }
                if let Some(payload) = Self::committed_segment_payload(segment) {
                    let len = segment.range.end().min(end) - segment.range.start();
                    self.vfs.fetch_scheduler.consume_speculation(
                        payload.object_id,
                        u64::from(payload.offset),
                        len,
                    );
                }
            }
        }
        // Attribute only the actual caller prefix, after successful assembly.
        #[cfg(feature = "local-demand")]
        if let ReadOrigin::Mounted { caller_bytes } = self.origin
            && let Some(demand) = self.vfs.local_demand.get()
            && !self
                .vfs
                .tier_runtime
                .paused
                .load(std::sync::atomic::Ordering::Acquire)
            && !self.vfs.read_only_mount
            && let Some(segment) = segments.first()
            && segment.range.start() == self.offset
            && segment.range.end() - self.offset >= caller_bytes as u64
        {
            match &segment.source {
                ReadSegmentSource::Base { payload } => demand.record_read(
                    self.ino,
                    payload.object_id,
                    self.offset,
                    payload.offset,
                    caller_bytes as u64,
                ),
                // A serving checkpoint can also project published bytes into
                // the overlay. This hint is never classified as a local base
                // hit. The coordinator must prove the exact base mapping.
                #[cfg(feature = "shared-demand")]
                ReadSegmentSource::Overlay { payload } if self.pending_content_epoch.is_none() => {
                    demand.record_shared_read(
                        self.ino,
                        payload.object_id,
                        self.offset,
                        payload.offset,
                        caller_bytes as u64,
                    )
                }
                _ => (),
            }
        }
        Ok(written)
    }

    async fn prefetch_only(&self) -> VfsResult<bool> {
        if self.vfs.is_scratch_inode(self.ino)? {
            return Ok(false);
        }
        let writer_stack_claims =
            self.vfs
                .state
                .writer_stack
                .snapshot_read_claims(self.ino, self.offset, self.length);
        let mut segments = self
            .build_segments_excluding(WriterClaims::Snapshot(&writer_stack_claims))
            .await?;
        segments.sort_by_key(|segment| segment.range.start());
        Self::fetch_remote_blocks(self.vfs, &segments, RemoteFetchMode::BestEffortPrefetch).await
    }

    fn log_debug_target_segments(
        vfs: &StudioVfs,
        ino: Ino,
        offset: u64,
        length: u64,
        segments: &[ReadSegment],
    ) {
        let Some(path) = vfs.debug_pending_target_path(ino) else {
            return;
        };
        let mut dirty_spans = 0usize;
        let mut local_payload_spans = 0usize;
        let mut pending_overlay_spans = 0usize;
        let mut pending_extent_spans = 0usize;
        let mut overlay_spans = 0usize;
        let mut base_spans = 0usize;
        let mut zero_spans = 0usize;
        for segment in segments {
            match &segment.source {
                ReadSegmentSource::Dirty { .. } => dirty_spans += 1,
                ReadSegmentSource::LocalPayload { .. } => local_payload_spans += 1,
                ReadSegmentSource::PendingOverlay { .. } => pending_overlay_spans += 1,
                ReadSegmentSource::PendingExtent { .. } => pending_extent_spans += 1,
                ReadSegmentSource::Overlay { .. } => overlay_spans += 1,
                ReadSegmentSource::Base { .. } => base_spans += 1,
                ReadSegmentSource::Zero => zero_spans += 1,
            }
        }
        info!(
            ino,
            path = %path,
            offset,
            length,
            spans = segments.len(),
            dirty_spans,
            local_payload_spans,
            pending_overlay_spans,
            pending_extent_spans,
            overlay_spans,
            base_spans,
            zero_spans,
            "debug target data reader resolution"
        );
    }

    #[cfg(test)]
    fn collect_data_payload_refs(segments: &[ReadSegment]) -> BTreeMap<u64, PayloadRef> {
        let mut payload_refs = BTreeMap::new();
        for segment in segments {
            let payload = match &segment.source {
                ReadSegmentSource::Overlay { payload } | ReadSegmentSource::Base { payload } => {
                    payload
                }
                ReadSegmentSource::Dirty { .. }
                | ReadSegmentSource::LocalPayload { .. }
                | ReadSegmentSource::PendingOverlay { .. }
                | ReadSegmentSource::PendingExtent { .. }
                | ReadSegmentSource::Zero => continue,
            };
            payload_refs
                .entry(payload.object_id)
                .or_insert_with(|| *payload);
        }
        payload_refs
    }

    #[cfg(test)]
    async fn build_segments(&self) -> VfsResult<Vec<ReadSegment>> {
        let writer_stack_claims =
            self.vfs
                .state
                .writer_stack
                .snapshot_read_claims(self.ino, self.offset, self.length);
        self.build_segments_excluding(WriterClaims::Snapshot(&writer_stack_claims))
            .await
    }

    async fn build_segments_excluding(
        &self,
        writer_stack_claims: WriterClaims<'_>,
    ) -> VfsResult<Vec<ReadSegment>> {
        Self::build_segments_with(
            self.vfs,
            self.ino,
            self.offset,
            self.length,
            self.pending_content_epoch,
            self.resolved_regular_file_slices,
            writer_stack_claims,
        )
        .await
    }

    async fn build_segments_with(
        vfs: &StudioVfs,
        ino: Ino,
        offset: u64,
        length: u64,
        pending_content_epoch: Option<u64>,
        resolved_regular_file_slices: Option<ReadSlices<&[ResolvedSliceSpan]>>,
        writer_stack_claims: WriterClaims<'_>,
    ) -> VfsResult<Vec<ReadSegment>> {
        if length == 0 {
            return Ok(Vec::new());
        }
        let mut planner = ReadDataPlanner::new(offset, length).ok_or_else(|| {
            VfsError::Other(format!(
                "read range overflow: ino={ino}, offset={offset}, length={length}"
            ))
        })?;
        let mut pending_upload_index = None;

        let (writer_stack_claims, copied) = match writer_stack_claims {
            WriterClaims::Copied(claims) => (claims, true),
            WriterClaims::Snapshot(claims) => (claims, false),
        };
        for claim in writer_stack_claims {
            if planner.is_complete() {
                break;
            }
            let Some(dirty_range) = ReadRange::new(claim.start, claim.end) else {
                continue;
            };
            planner.claim_range(dirty_range);
        }
        // Only exact subtraction proves full coverage. Finish planning here,
        // leaving read_into's normal checks and accounting in place.
        if planner.is_complete() {
            return Ok(planner.finish());
        }

        #[cfg(test)]
        {
            vfs.state.read.read_snapshot_calls.lock().0 += 1;
        }
        let dirty_spans = vfs.snapshot_pending_dirty_slice_read_spans(ino, offset, length);
        for dirty in dirty_spans {
            if planner.is_complete() {
                break;
            }
            let Some(dirty_range) = ReadRange::new(dirty.start, dirty.end) else {
                continue;
            };
            planner.claim_range(dirty_range);
            let claim_buffers = &planner.claim_buffers;
            let segments = &mut planner.segments;
            for overlap in &claim_buffers.claimed {
                let delta = overlap.start().saturating_sub(dirty.start);
                let Some(delta_u32) = u32::try_from(delta).ok() else {
                    continue;
                };
                let Some(block_offset) = dirty.block_offset.checked_add(delta_u32) else {
                    continue;
                };
                segments.push(ReadSegment {
                    range: *overlap,
                    source: dirty.object_id.map_or_else(
                        || ReadSegmentSource::Dirty {
                            data: dirty.data.clone(),
                            block_offset: u64::from(block_offset),
                        },
                        |object_id| ReadSegmentSource::LocalPayload {
                            object_id,
                            data_offset: block_offset,
                        },
                    ),
                });
            }
        }

        #[cfg(test)]
        {
            vfs.state.read.read_snapshot_calls.lock().1 += 1;
        }
        let pending_payload_spans =
            vfs.snapshot_pending_local_dirty_block_read_spans(ino, offset, length);
        for dirty in pending_payload_spans {
            if planner.is_complete() {
                break;
            }
            let Some(dirty_range) = ReadRange::new(dirty.start, dirty.end) else {
                continue;
            };
            planner.claim_range(dirty_range);
            let claim_buffers = &planner.claim_buffers;
            let segments = &mut planner.segments;
            for overlap in &claim_buffers.claimed {
                let delta = overlap.start().saturating_sub(dirty.start);
                let Some(delta_u32) = u32::try_from(delta).ok() else {
                    continue;
                };
                let Some(block_offset) = dirty.block_offset.checked_add(delta_u32) else {
                    continue;
                };
                segments.push(ReadSegment {
                    range: *overlap,
                    source: dirty.object_id.map_or_else(
                        || ReadSegmentSource::Dirty {
                            data: dirty.data.clone(),
                            block_offset: u64::from(block_offset),
                        },
                        |object_id| ReadSegmentSource::LocalPayload {
                            object_id,
                            data_offset: block_offset,
                        },
                    ),
                });
            }
        }

        if !planner.is_complete() {
            let mut candidate_blocks = ReadBlockList::new();
            for range in &planner.unresolved {
                let start_block = block_index_from_offset(range.start(), vfs.block_size);
                let end_block =
                    block_index_from_offset(range.end().saturating_sub(1), vfs.block_size);
                for block_index in start_block..=end_block {
                    candidate_blocks.push(block_index);
                }
            }
            candidate_blocks.sort_unstable();
            candidate_blocks.dedup();
            for (position, &block_index) in candidate_blocks.iter().enumerate() {
                if planner.is_complete() {
                    break;
                }
                let source = Self::resolve_pending_overlay_block_source(
                    vfs,
                    ino,
                    &candidate_blocks[position..],
                    pending_content_epoch,
                    resolved_regular_file_slices.map(|snapshot| snapshot.spans),
                    &mut pending_upload_index,
                    planner.requested,
                );
                let Some(source) = source else { continue };
                if matches!(
                    &source,
                    PendingOverlayBlockSource::Extent(object_id)
                        if !vfs.has_local_payload(*object_id)
                ) {
                    continue;
                }
                let block_start = (block_index as u64).saturating_mul(vfs.block_size as u64);
                let block_end = block_start.saturating_add(vfs.block_size as u64);
                planner.claim_range(
                    ReadRange::new(block_start, block_end).expect("block range is non-empty"),
                );
                let claim_buffers = &planner.claim_buffers;
                let segments = &mut planner.segments;
                for overlap in &claim_buffers.claimed {
                    let delta = overlap.start().saturating_sub(block_start);
                    let Some(block_offset) = u32::try_from(delta).ok() else {
                        continue;
                    };
                    let source = match &source {
                        PendingOverlayBlockSource::Pending(data) => {
                            ReadSegmentSource::PendingOverlay {
                                data: data.clone(),
                                block_offset,
                            }
                        }
                        PendingOverlayBlockSource::Extent(object_id) => {
                            ReadSegmentSource::PendingExtent {
                                object_id: *object_id,
                                block_offset,
                            }
                        }
                    };
                    segments.push(ReadSegment {
                        range: *overlap,
                        source,
                    });
                }
            }
        }

        if !planner.is_complete() {
            if let Some(resolved) = resolved_regular_file_slices {
                planner.claim_prepared(resolved)?;
            } else {
                let is_scratch = vfs.is_scratch_inode(ino)?;
                let meta = vfs.meta.clone();
                let resolved = run_meta(meta, move |engine: Arc<dyn VfsMeta>| {
                    if is_scratch {
                        engine.lookup_scratch_slices(ino, offset, length)
                    } else {
                        engine.lookup_regular_file_slices(ino, offset, length)
                    }
                })
                .await?;
                #[cfg(test)]
                let before = planner.interval_visits;
                // Only this post-claim lookup can prove the remaining base.
                // Borrow it for this read without admitting or reusing a plan.
                let ordered_base = copied
                    && !writer_stack_claims.is_empty()
                    && !is_scratch
                    && ReadSlices::is_ordered_base(&resolved);
                planner.claim_prepared(ReadSlices {
                    spans: &resolved,
                    ordered_base,
                })?;
                #[cfg(test)]
                if !writer_stack_claims.is_empty() {
                    *vfs.state.read.fresh_plan_visits.lock() = Some((
                        resolved.len(),
                        planner.span_visits,
                        planner.interval_visits - before,
                    ));
                }
            }
        }

        Ok(planner.finish())
    }

    fn resolve_pending_overlay_block_source(
        vfs: &StudioVfs,
        ino: Ino,
        remaining: &[u32],
        pending_content_epoch: Option<u64>,
        resolved: Option<&[ResolvedSliceSpan]>,
        pending_upload_index: &mut Option<crate::vfs::overlay::PendingUploadCatalog>,
        requested: ReadRange,
    ) -> Option<PendingOverlayBlockSource> {
        let block_index = *remaining.first()?;
        // Only the prepared spans are immutable across the lazy queue lookup.
        // Recheck live ownership each time, even for a previously rejected mapping.
        let mut rejected_object = None;
        let mut resolve = |catalog: Option<&crate::vfs::overlay::PendingUploadCatalog>| {
            let (Some(epoch), Some(spans)) = (pending_content_epoch, resolved) else {
                return vfs.pending_overlay_block_source(
                    ino,
                    block_index,
                    pending_content_epoch,
                    catalog,
                );
            };
            let extent = vfs.pending_live_extent_record(ino, block_index, Some(epoch), catalog)?;
            if rejected_object == Some(extent.object_id) {
                return None;
            }
            if Self::resolved_slices_match_pending_extent(
                vfs.block_size,
                block_index,
                extent.object_id,
                spans,
                requested,
            ) {
                Some(PendingOverlayBlockSource::Extent(extent.object_id))
            } else {
                rejected_object = Some(extent.object_id);
                None
            }
        };
        let source = resolve(pending_upload_index.as_ref());
        if source.is_some()
            || pending_upload_index.is_some()
            || !vfs.cached_store.has_pending_uploads_for_ino(ino)
        {
            return source;
        }

        // Candidates are sorted and unique. Include the first block start even
        // when the requested bytes begin partway through it.
        let offset = |index: u32| u64::from(index) * u64::from(vfs.block_size);
        let offsets = offset(block_index)..=offset(*remaining.last()?);
        let ops = vfs
            .cached_store
            .snapshot_pending_uploads_in_range(ino, offsets);
        *pending_upload_index = Some(crate::vfs::overlay::PendingUploadCatalog::from_ops(ops));
        resolve(pending_upload_index.as_ref())
    }

    fn resolved_slices_match_pending_extent(
        block_size: u32,
        block_index: u32,
        object_id: u64,
        resolved: &[ResolvedSliceSpan],
        requested: ReadRange,
    ) -> bool {
        let block_start = u64::from(block_index).saturating_mul(u64::from(block_size));
        let block_end = block_start.saturating_add(u64::from(block_size));
        let Some(block_range) = ReadRange::new(block_start, block_end) else {
            return false;
        };
        let Some(target) = block_range.intersection(requested) else {
            return false;
        };
        let mut cursor = target.start();
        let start_index = resolved.partition_point(|span| {
            let chunk_base = chunk_start_offset(span.chunk_id, DEFAULT_CHUNK_SIZE);
            chunk_base.saturating_add(u64::from(span.range.end)) <= target.start()
        });
        for span in &resolved[start_index..] {
            if cursor == target.end() {
                break;
            }
            let Ok((span_range, payload)) = validated_mapping(span) else {
                return false;
            };
            if span_range.start() >= target.end() {
                break;
            }
            let Some(overlap) = span_range.intersection(target) else {
                continue;
            };
            if overlap.start() != cursor {
                return false;
            }
            if !matches!(
                span.source,
                ResolvedSliceSource::Overlay | ResolvedSliceSource::Base
            ) {
                return false;
            }
            let span_delta = overlap.start().saturating_sub(span_range.start());
            let Some(payload_offset) = u64::from(payload.offset).checked_add(span_delta) else {
                return false;
            };
            let expected_offset = overlap.start().saturating_sub(block_start);
            if payload.object_id != object_id || payload_offset != expected_offset {
                return false;
            }
            cursor = overlap.end();
        }
        cursor == target.end()
    }

    #[cfg(test)]
    fn claim_unresolved_ranges(
        unresolved: &mut ReadRangeList,
        candidate: ReadRange,
        buffers: &mut ReadClaimBuffers,
    ) {
        ReadDataPlanner::claim_unresolved_ranges(unresolved, candidate, buffers);
    }

    async fn fetch_missing_remote_blocks(
        vfs: &StudioVfs,
        segments: &[ReadSegment],
    ) -> VfsResult<()> {
        Self::fetch_remote_blocks(vfs, segments, RemoteFetchMode::ForegroundColdRead)
            .await
            .map(|_| ())
    }

    async fn fetch_remote_blocks(
        vfs: &StudioVfs,
        segments: &[ReadSegment],
        mode: RemoteFetchMode,
    ) -> VfsResult<bool> {
        let mut remote_blocks = BTreeMap::new();
        let mut local_pending = BTreeSet::new();
        for segment in segments {
            match &segment.source {
                ReadSegmentSource::Overlay { payload } | ReadSegmentSource::Base { payload } => {
                    remote_blocks
                        .entry(payload.object_id)
                        .or_insert_with(|| *payload);
                }
                ReadSegmentSource::LocalPayload { object_id, .. }
                | ReadSegmentSource::PendingExtent { object_id, .. } => {
                    local_pending.insert(*object_id);
                }
                ReadSegmentSource::Dirty { .. }
                | ReadSegmentSource::PendingOverlay { .. }
                | ReadSegmentSource::Zero => {}
            }
        }
        for object_id in local_pending {
            vfs.local_payload_backend.advise_will_need(object_id);
        }
        // Assembly handles the last demand object regardless of residency.
        // Count distinct committed objects only after issuing pending hints.
        if remote_blocks.is_empty()
            || (matches!(mode, RemoteFetchMode::ForegroundColdRead) && remote_blocks.len() == 1)
        {
            return Ok(true);
        }
        let local_io = vfs.foreground_local_io_permit(1).await?;
        remote_blocks.retain(|object_id, _| {
            if matches!(mode, RemoteFetchMode::BestEffortPrefetch)
                && run_local_cache_io(|| vfs.local_payload_backend.contains(*object_id)).0
            {
                vfs.local_payload_backend.advise_will_need(*object_id);
                return false;
            }
            !vfs.has_local_payload(*object_id)
        });
        drop(local_io);
        if remote_blocks.is_empty() {
            return Ok(true);
        }
        if matches!(mode, RemoteFetchMode::ForegroundColdRead) && remote_blocks.len() <= 1 {
            // Keep single-block foreground cold reads on the legacy assembly
            // path. The eager warmup path is only for multi-block reads where
            // parallelism can hide S3 latency without adding an extra fetch
            // stage to the common 4 MiB callback.
            return Ok(true);
        }

        let concurrency = match mode {
            RemoteFetchMode::ForegroundColdRead => Self::foreground_cold_read_concurrency(
                vfs.fetch_scheduler().effective_limit(),
                remote_blocks.len(),
            ),
            RemoteFetchMode::BestEffortPrefetch => remote_blocks.len().max(1),
        };

        let mut fetches = stream::iter(remote_blocks.into_values())
            .map(|block| async move { Self::fetch_remote_block(vfs, block, mode).await })
            .buffer_unordered(concurrency);
        // Drain every best-effort fetch even if a sibling cannot be warmed.
        let mut complete = true;
        while let Some(result) = fetches.next().await {
            complete &= result?;
        }
        Ok(complete)
    }

    fn foreground_cold_read_concurrency(fetch_limit: usize, block_count: usize) -> usize {
        if block_count == 0 {
            return 0;
        }
        fetch_limit
            .max(1)
            .min(block_count)
            .min(MAX_FOREGROUND_COLD_READ_FETCH_IN_FLIGHT)
    }

    async fn fetch_remote_block(
        vfs: &StudioVfs,
        block: PayloadRef,
        mode: RemoteFetchMode,
    ) -> VfsResult<bool> {
        let prefetch = matches!(mode, RemoteFetchMode::BestEffortPrefetch);
        let result = if prefetch {
            vfs.fetch_block_for_ref(&block, true).await
        } else {
            vfs.fetch_block_for_ref_after_local_miss(&block).await
        };
        match result {
            Ok(_) => {
                if prefetch {
                    let removed = vfs
                        .state
                        .metrics
                        .prefetched_object_remaining_bytes
                        .lock()
                        .push(block.object_id, block.length)
                        .map(|(object_id, _)| object_id);
                    if let Some(object_id) = removed
                        && object_id != block.object_id
                    {
                        vfs.state.metrics.prefetched_object_ids.remove(&object_id);
                    }
                    vfs.state
                        .metrics
                        .prefetched_object_ids
                        .insert(block.object_id);
                }
                Ok(true)
            }
            Err(error) => {
                if prefetch {
                    debug!(
                        object_id = block.object_id,
                        error = %error,
                        "data reader prefetch failed; falling back to on-demand resolution"
                    );
                    Ok(false)
                } else {
                    Err(VfsError::Fetch(error))
                }
            }
        }
    }

    async fn assemble_into(&self, segments: &[ReadSegment], buffer: &mut [u8]) -> VfsResult<usize> {
        let vfs = self.vfs;
        let offset = self.offset;
        let mut written = 0usize;
        let mut index = 0usize;
        let prefetched_runs =
            Self::read_committed_local_runs_concurrently(vfs, offset, segments, buffer).await;
        // Never retry a failed parallel run as a combined serial read.
        let mut independent_until = if prefetched_runs.is_some() {
            segments.len()
        } else {
            0
        };
        let prefetched_runs = prefetched_runs.as_deref().unwrap_or_default();
        while index < segments.len() {
            let segment = &segments[index];
            let destination_offset = |position: u64| {
                position
                    .checked_sub(offset)
                    .and_then(|delta| usize::try_from(delta).ok())
                    .filter(|&delta| delta <= buffer.len())
                    .ok_or_else(|| VfsError::Other("read segment outside destination".into()))
            };
            let dst_start = destination_offset(segment.range.start())?;
            let dst_end = destination_offset(segment.range.end())?;
            match &segment.source {
                ReadSegmentSource::Dirty { data, block_offset } => {
                    let dst = &mut buffer[dst_start..dst_end];
                    vfs.copy_payload_into_range(data.as_ref(), *block_offset, dst);
                }
                ReadSegmentSource::PendingOverlay { data, block_offset } => {
                    let dst = &mut buffer[dst_start..dst_end];
                    vfs.copy_payload_into_range(data.as_ref(), u64::from(*block_offset), dst);
                }
                ReadSegmentSource::LocalPayload {
                    object_id,
                    data_offset: block_offset,
                }
                | ReadSegmentSource::PendingExtent {
                    object_id,
                    block_offset,
                } => {
                    let block_offset = usize::try_from(*block_offset).map_err(|_| {
                        VfsError::Other(format!(
                            "pending extent offset does not fit usize: object_id={}, offset={}",
                            object_id, block_offset
                        ))
                    })?;
                    if index >= independent_until && !self.restore_local_only {
                        let (end, dst_limit) = Self::local_extent_read_run(
                            segments,
                            index,
                            offset,
                            buffer.len(),
                            true,
                        );
                        // On a miss or short read retry each segment independently.
                        // A staged copy must never replace an earlier primary hit.
                        independent_until = end;
                        if end > index + 1
                            && Self::read_primary_extent_run(
                                vfs,
                                *object_id,
                                block_offset,
                                &mut buffer[dst_start..dst_limit],
                            )
                            .await?
                        {
                            written = written.max(dst_limit);
                            index = end;
                            continue;
                        }
                    }
                    let dst = &mut buffer[dst_start..dst_end];
                    // Extents served by the concurrent pre-pass are already in `buffer`.
                    let read = if prefetched_runs.binary_search(&index).is_ok() {
                        Some(dst.len())
                    } else {
                        vfs.payload_store_read_into_async(*object_id, block_offset, dst)
                            .await?
                    };
                    match read {
                        Some(read) if read == dst.len() => {}
                        _ if self.restore_local_only => {
                            return Err(Self::incomplete_retained_payload(
                                *object_id,
                                block_offset,
                                dst.len(),
                            ));
                        }
                        _ => {
                            return Err(VfsError::Io(std::io::Error::new(
                                std::io::ErrorKind::UnexpectedEof,
                                "local payload missing or incomplete",
                            )));
                        }
                    }
                }
                ReadSegmentSource::Overlay { payload } | ReadSegmentSource::Base { payload } => {
                    let (run_end, run_dst_end) =
                        Self::committed_local_read_run(segments, index, offset, buffer.len());
                    let mut run_payload = *payload;
                    run_payload.length =
                        u32::try_from(run_dst_end.saturating_sub(dst_start)).map_err(|_| {
                            VfsError::Other(format!(
                                "committed payload read run length does not fit u32: object_id={}, len={}",
                                payload.object_id,
                                run_dst_end.saturating_sub(dst_start)
                            ))
                        })?;
                    // Runs served by the concurrent pre-pass are already in `buffer`;
                    // unresolved runs take the serial path with all its fallbacks.
                    if prefetched_runs.binary_search(&index).is_err() {
                        let dst = &mut buffer[dst_start..run_dst_end];
                        self.assemble_committed_payload_into(
                            &run_payload,
                            segment.range.start(),
                            dst,
                        )
                        .await?;
                    }
                    written = written.max(run_dst_end);
                    index = run_end;
                    continue;
                }
                ReadSegmentSource::Zero => {
                    let dst = &mut buffer[dst_start..dst_end];
                    dst.fill(0);
                }
            }
            written = written.max(dst_end);
            index += 1;
        }
        Ok(written)
    }

    async fn read_primary_extent_run(
        vfs: &StudioVfs,
        object_id: u64,
        block_offset: usize,
        dst: &mut [u8],
    ) -> VfsResult<bool> {
        if vfs.upload_hot_get(object_id).is_some() {
            return Ok(false);
        }
        let _local_io = vfs.foreground_local_io_permit(1).await?;
        let (read, timing) = run_local_cache_io(|| {
            vfs.local_payload_backend
                .read_into(object_id, block_offset, dst)
        });
        vfs.record_local_cache_io_timing(timing);
        vfs.state
            .metrics
            .io
            .direct(read, dst.len(), timing.backend_io_ns);
        if read != Some(dst.len()) {
            return Ok(false);
        }
        vfs.record_foreground_local_payload_read(dst.len() as u64, timing.backend_io_ns);
        Ok(true)
    }

    /// Local-dirty / pending-extent segments read through the same
    /// `payload_store_read_into_async` call as the serial branch.
    fn local_extent_source(segment: &ReadSegment) -> Option<(u64, u32)> {
        match &segment.source {
            ReadSegmentSource::LocalPayload {
                object_id,
                data_offset,
            } => Some((*object_id, *data_offset)),
            ReadSegmentSource::PendingExtent {
                object_id,
                block_offset,
            } => Some((*object_id, *block_offset)),
            _ => None,
        }
    }

    /// Extends a local-extent run over following segments of the same object
    /// with contiguous file, payload and destination ranges.
    fn local_extent_read_run(
        segments: &[ReadSegment],
        start_index: usize,
        read_offset: u64,
        buffer_len: usize,
        require_same_source: bool,
    ) -> (usize, usize) {
        let first = &segments[start_index];
        let (object_id, first_offset) = Self::local_extent_source(first).unwrap_or_default();
        let mut run_end = start_index + 1;
        let mut file_end = first.range.end();
        let mut dst_end = file_end.saturating_sub(read_offset) as usize;
        let mut next_offset = u64::from(first_offset)
            .saturating_add(first.range.end().saturating_sub(first.range.start()));
        while let Some(next) = segments.get(run_end) {
            let Some((next_object, next_block_offset)) = Self::local_extent_source(next) else {
                break;
            };
            let next_dst_start = next.range.start().saturating_sub(read_offset) as usize;
            let next_dst_end = next.range.end().saturating_sub(read_offset) as usize;
            if (require_same_source
                && std::mem::discriminant(&next.source) != std::mem::discriminant(&first.source))
                || next_object != object_id
                || next.range.start() != file_end
                || u64::from(next_block_offset) != next_offset
                || next_dst_start != dst_end
                || next_dst_end > buffer_len
                || next_dst_start >= next_dst_end
            {
                break;
            }
            run_end += 1;
            file_end = next.range.end();
            dst_end = next_dst_end;
            next_offset =
                next_offset.saturating_add(next.range.end().saturating_sub(next.range.start()));
        }
        (run_end, dst_end)
    }

    /// Reads distinct local runs concurrently, each directly into its own
    /// disjoint slice of `buffer`, inside one blocking section. Covers committed
    /// (`Base`/`Overlay`) runs and local-dirty / pending-extent (`LocalPayload`,
    /// `PendingExtent`) runs in one wave. Returns the segment indices of every
    /// run that was fully served (the first index for a committed run, every
    /// index for an extent run); failed, short, or upload-hot runs are left for
    /// the serial path so all fallbacks are unchanged.
    async fn read_committed_local_runs_concurrently(
        vfs: &StudioVfs,
        offset: u64,
        segments: &[ReadSegment],
        buffer: &mut [u8],
    ) -> Option<Vec<usize>> {
        // Disjoint runs cannot outnumber segments or cover more than the
        // effective destination, even before hot uploads are excluded.
        if segments.len() < PARALLEL_LOCAL_READ_MIN_RUNS
            || buffer.len() < PARALLEL_LOCAL_READ_MIN_BYTES
        {
            return None;
        }
        #[cfg(test)]
        tests::PLANS.set(tests::PLANS.get() + 1);
        let mut runs: Vec<PlannedLocalRun> = Vec::new();
        let mut total_bytes = 0usize;
        let mut index = 0usize;
        while index < segments.len() {
            let segment = &segments[index];
            let dst_start = segment.range.start().saturating_sub(offset) as usize;
            let dst_end = segment.range.end().saturating_sub(offset) as usize;
            let committed = Self::committed_segment_payload(segment);
            let extent = Self::local_extent_source(segment);
            if committed.is_none() && extent.is_none() {
                index += 1;
                continue;
            }
            if dst_start >= buffer.len() || dst_end > buffer.len() || dst_start >= dst_end {
                index += 1;
                continue;
            }
            let (object_id, payload_offset, run_end, run_dst_end) = match (committed, extent) {
                (Some(payload), _) => {
                    let (run_end, run_dst_end) =
                        Self::committed_local_read_run(segments, index, offset, buffer.len());
                    (payload.object_id, payload.offset, run_end, run_dst_end)
                }
                (None, Some((object_id, extent_offset))) => {
                    let (run_end, run_dst_end) =
                        Self::local_extent_read_run(segments, index, offset, buffer.len(), false);
                    (object_id, extent_offset, run_end, run_dst_end)
                }
                (None, None) => unreachable!("filtered above"),
            };
            let first_index = index;
            index = run_end;
            if runs.last().is_some_and(|last| dst_start < last.dst_end) {
                // Overlapping destinations cannot be split into disjoint slices.
                return Some(Vec::new());
            }
            let Ok(block_offset) = usize::try_from(payload_offset) else {
                continue;
            };
            if vfs.upload_hot_get(object_id).is_some() {
                continue;
            }
            total_bytes += run_dst_end - dst_start;
            runs.push(PlannedLocalRun {
                segments: first_index..run_end,
                committed: committed.is_some(),
                object_id,
                block_offset,
                dst_start,
                dst_end: run_dst_end,
            });
        }
        if runs.len() < PARALLEL_LOCAL_READ_MIN_RUNS || total_bytes < PARALLEL_LOCAL_READ_MIN_BYTES
        {
            return None;
        }

        // The serial path reads these runs itself, under its own permits.
        let concurrent_reads = runs.len().min(PARALLEL_LOCAL_READ_MAX_THREADS) as u32;
        let Ok(_local_io) = vfs.foreground_local_io_permit(concurrent_reads).await else {
            return Some(Vec::new());
        };
        let mut jobs = Vec::with_capacity(runs.len());
        let mut rest = &mut *buffer;
        let mut consumed = 0usize;
        for run in runs {
            let (_, tail) = std::mem::take(&mut rest).split_at_mut(run.dst_start - consumed);
            let (dst, tail) = tail.split_at_mut(run.dst_end - run.dst_start);
            rest = tail;
            consumed = run.dst_end;
            jobs.push(LocalRunRead {
                segments: run.segments,
                committed: run.committed,
                object_id: run.object_id,
                block_offset: run.block_offset,
                dst,
                read: None,
                io_ns: 0,
            });
        }

        let backend = &vfs.local_payload_backend;
        let read_job = |job: &mut LocalRunRead<'_>| {
            let started = Instant::now();
            job.read = backend.read_into(job.object_id, job.block_offset, job.dst);
            job.io_ns = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
            vfs.state
                .metrics
                .io
                .direct(job.read, job.dst.len(), job.io_ns);
        };
        // One blocking section for the whole fan-out; the calling thread reads the
        // first run of each wave itself.
        let ((), timing) = run_local_cache_io(|| {
            for wave in jobs.chunks_mut(PARALLEL_LOCAL_READ_MAX_THREADS) {
                std::thread::scope(|scope| {
                    let Some((first, others)) = wave.split_first_mut() else {
                        return;
                    };
                    for job in others {
                        // `scope.spawn` panics when the OS refuses a thread. A run
                        // that could not be spawned keeps `read: None` and is read
                        // by the serial path like any other unresolved run.
                        let _ = std::thread::Builder::new().spawn_scoped(scope, || read_job(job));
                    }
                    read_job(first);
                });
            }
        });
        // One cache-io sample for the whole fan-out (wall time), not one per run.
        vfs.record_local_cache_io_timing(timing);

        let mut resolved = Vec::with_capacity(jobs.len());
        for job in &jobs {
            // Short, oversized, or missing reads are re-run by the serial path.
            if job.read != Some(job.dst.len()) {
                continue;
            }
            vfs.record_foreground_local_payload_read(job.dst.len() as u64, job.io_ns);
            if job.committed {
                Self::note_prefetched_object_read(vfs, job.object_id, job.dst.len());
                resolved.push(job.segments.start);
            } else {
                resolved.extend(job.segments.clone());
            }
        }
        Some(resolved)
    }

    fn note_prefetched_object_read(vfs: &StudioVfs, object_id: u64, read: usize) {
        let prefetched = &vfs.state.metrics.prefetched_object_ids;
        if prefetched.contains(&object_id) {
            let mut remaining_bytes = vfs.state.metrics.prefetched_object_remaining_bytes.lock();
            let remove = if let Some(remaining) = remaining_bytes.get_mut(&object_id) {
                let read_bytes = u32::try_from(read).unwrap_or(u32::MAX);
                let useful = (*remaining).min(read_bytes);
                *remaining = (*remaining).saturating_sub(useful);
                vfs.state
                    .metrics
                    .readahead_used_bytes
                    .fetch_add(u64::from(useful), Ordering::Relaxed);
                *remaining == 0
            } else {
                true
            };
            if remove {
                remaining_bytes.pop(&object_id);
                drop(remaining_bytes);
                prefetched.remove(&object_id);
            }
        }
    }

    fn committed_segment_payload(segment: &ReadSegment) -> Option<&PayloadRef> {
        match &segment.source {
            ReadSegmentSource::Overlay { payload } | ReadSegmentSource::Base { payload } => {
                Some(payload)
            }
            ReadSegmentSource::Dirty { .. }
            | ReadSegmentSource::LocalPayload { .. }
            | ReadSegmentSource::PendingOverlay { .. }
            | ReadSegmentSource::PendingExtent { .. }
            | ReadSegmentSource::Zero => None,
        }
    }

    fn committed_local_read_run(
        segments: &[ReadSegment],
        start_index: usize,
        read_offset: u64,
        buffer_len: usize,
    ) -> (usize, usize) {
        let Some(first) = segments.get(start_index) else {
            return (start_index, 0);
        };
        let Some(first_payload) = Self::committed_segment_payload(first) else {
            let dst_end = first.range.end().saturating_sub(read_offset) as usize;
            return (start_index + 1, dst_end.min(buffer_len));
        };
        let mut run_end = start_index + 1;
        let mut file_end = first.range.end();
        let mut dst_end = file_end.saturating_sub(read_offset) as usize;
        let mut next_payload_offset = u64::from(first_payload.offset)
            .saturating_add(first.range.end().saturating_sub(first.range.start()));

        while let Some(next) = segments.get(run_end) {
            let Some(next_payload) = Self::committed_segment_payload(next) else {
                break;
            };
            let next_dst_start = next.range.start().saturating_sub(read_offset) as usize;
            let next_dst_end = next.range.end().saturating_sub(read_offset) as usize;
            if next_payload.object_id != first_payload.object_id
                || next.range.start() != file_end
                || u64::from(next_payload.offset) != next_payload_offset
                || next_dst_start != dst_end
                || next_dst_end > buffer_len
                || next_dst_start >= next_dst_end
            {
                break;
            }
            run_end += 1;
            file_end = next.range.end();
            dst_end = next_dst_end;
            next_payload_offset = next_payload_offset
                .saturating_add(next.range.end().saturating_sub(next.range.start()));
        }

        (run_end, dst_end)
    }

    fn incomplete_retained_payload(object_id: u64, offset: usize, len: usize) -> VfsError {
        VfsError::Io(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            super::io_ops::IncompleteRetainedPayload {
                object_id,
                required_len: offset.saturating_add(len) as u64,
            },
        ))
    }

    async fn assemble_committed_payload_into(
        &self,
        payload: &PayloadRef,
        file_offset: u64,
        dst: &mut [u8],
    ) -> VfsResult<()> {
        let vfs = self.vfs;
        let block_offset = usize::try_from(payload.offset).map_err(|_| {
            VfsError::Other(format!(
                "block offset does not fit usize: object_id={}, offset={}",
                payload.object_id, payload.offset
            ))
        })?;
        let mut span_resolved = false;
        if let Some(read) = vfs
            .payload_store_read_into_async(payload.object_id, block_offset, dst)
            .await?
        {
            if read == dst.len() {
                span_resolved = true;
                Self::note_prefetched_object_read(vfs, payload.object_id, read);
            }
            // A restore presence probe is not proof of readable bytes. Never
            // evict a pinned source or fetch synchronously during the copy.
            if !span_resolved && self.restore_local_only {
                return Err(Self::incomplete_retained_payload(
                    payload.object_id,
                    block_offset,
                    dst.len(),
                ));
            }
            if !span_resolved {
                error!(
                    object_id = payload.object_id,
                    file_offset,
                    block_offset = payload.offset,
                    requested = dst.len(),
                    read,
                    "data_reader: short local backend read for committed payload object; checking download"
                );
                if let Err(evict_error) = vfs
                    .evict_short_download(payload.object_id, block_offset, dst.len())
                    .await
                {
                    warn!(
                        object_id = payload.object_id,
                        error = %evict_error,
                        "data_reader: failed to evict short-read local payload before refetch"
                    );
                }
            }
        }

        if !span_resolved {
            let local_io = vfs.foreground_local_io_permit(1).await?;
            let staged = vfs.upload_stage_get_async(payload.object_id).await?;
            drop(local_io);
            if let Some(data) = staged {
                vfs.copy_committed_payload_into_range(data.as_ref(), payload, file_offset, dst)?;
                span_resolved = true;
            }
        }

        if !span_resolved {
            if self.restore_local_only {
                return Err(Self::incomplete_retained_payload(
                    payload.object_id,
                    block_offset,
                    dst.len(),
                ));
            }
            if vfs.is_scratch_inode(self.ino)? {
                return Err(VfsError::Io(std::io::Error::other(
                    "scratch payload missing or truncated in local store",
                )));
            }
            if self.allow_partial_remote_read
                && let Some(data) = vfs
                    .fetch_payload_range_for_ref_after_local_miss(payload, dst.len())
                    .await
                    .map_err(VfsError::Fetch)?
            {
                return copy_partial_committed_payload_into(data.as_ref(), payload.object_id, dst);
            }
            let data = vfs
                .fetch_block_for_ref_after_local_miss(payload)
                .await
                .map_err(VfsError::Fetch)?;
            vfs.copy_committed_payload_into_range(data.as_ref(), payload, file_offset, dst)?;
        }
        Ok(())
    }
}

struct ReadMetadata {
    attr: InodeAttr,
    /// `None` when slice resolution was deferred to the data reader.
    resolved_slices: Option<ReadSlices>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MetadataRefreshDecision {
    UseLocal,
    RefreshAuthoritative,
}

impl MetadataRefreshDecision {
    /// Decides whether a local attribute may serve a read without an
    /// authoritative refresh.
    ///
    /// `has_local_pending_state` is the single summarized observation of
    /// in-process pending state for the inode. It is evaluated at most once,
    /// and only when `attr` itself still tracks unpublished regular-file
    /// content, so fully published attributes take no shared-state locks.
    fn for_local_attr(attr: &InodeAttr, has_local_pending_state: impl FnOnce() -> bool) -> Self {
        let tracks_pending_regular_content = attr.kind == FileType::RegularFile
            && (attr.upload_state != MetaUploadState::Ready
                || attr.content_epoch != attr.committed_content_epoch);
        if !tracks_pending_regular_content || has_local_pending_state() {
            return Self::UseLocal;
        }
        Self::RefreshAuthoritative
    }
}

pub(super) struct PreparedForegroundRead {
    pub(super) ram_fill: bool,
    pub(super) restore_local_only: bool,
    pub(super) context: ReadRequestContext,
    /// `None` when the inode had local pending state during preparation.
    pub(super) resolved_slices: Option<ReadSlices>,
    pub(super) read_len: usize,
}

/// Whether slice resolution may be skipped for an inode with local pending state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SliceResolution {
    /// Always resolve slices, even when local pending state exists.
    Eager,
    /// Skip slice resolution for local pending state; the foreground executor
    /// re-checks that state and discards prepared slices for such inodes anyway.
    DeferLocalPending,
}

struct ReadMetadataResolver<'a> {
    vfs: &'a StudioVfs,
    ino: Ino,
    attr_observation: super::AttrReadObservation,
}

impl<'a> ReadMetadataResolver<'a> {
    fn new(vfs: &'a StudioVfs, ino: Ino) -> Self {
        let attr_observation = vfs.state.namespace.attr_read_cache.lock().observation(ino);
        Self {
            vfs,
            ino,
            attr_observation,
        }
    }

    fn resolve_attr_sync(&mut self) -> VfsResult<InodeAttr> {
        if let Some(attr) = self.ignored_attr() {
            return Ok(attr);
        }
        if let Some(attr) = self.dirty_attr()? {
            return Ok(attr);
        }
        if let Some(attr) = self.cached_attr()? {
            return Ok(attr);
        }
        self.load_attr_from_meta_sync()
    }

    async fn resolve_attr(&mut self) -> VfsResult<InodeAttr> {
        if let Some(attr) = self.ignored_attr() {
            return Ok(attr);
        }
        if let Some(attr) = self.dirty_attr_async().await? {
            return Ok(attr);
        }
        if let Some(attr) = self.cached_attr_async().await? {
            return Ok(attr);
        }
        self.load_attr_from_meta().await
    }

    /// Resolve the read attribute and slices. With `SliceResolution::DeferLocalPending`,
    /// an inode with local pending state skips slice resolution because the
    /// foreground executor discards prepared slices for such inodes anyway.
    async fn resolve_for_read(
        &mut self,
        offset: u64,
        buffer_len: u64,
        resolution: SliceResolution,
    ) -> VfsResult<ReadMetadata> {
        if let Some(attr) = self.ignored_attr() {
            return Ok(ReadMetadata {
                attr,
                resolved_slices: Some(ReadSlices::from(Arc::from([]))),
            });
        }
        if let Some(attr) = self.dirty_attr_async().await? {
            let resolved_slices = self
                .resolve_slices_for_read(&attr, offset, buffer_len, true, resolution)
                .await?;
            return Ok(ReadMetadata {
                attr,
                resolved_slices,
            });
        }
        if let Some(attr) = self.cached_attr_async().await? {
            let resolved_slices = self
                .resolve_slices_for_read(&attr, offset, buffer_len, false, resolution)
                .await?;
            return Ok(ReadMetadata {
                attr,
                resolved_slices,
            });
        }
        self.load_attr_and_slices_from_meta(offset, buffer_len, resolution)
            .await
    }

    async fn resolve_slices_for_read(
        &self,
        attr: &InodeAttr,
        offset: u64,
        buffer_len: u64,
        dirty_attr_present: bool,
        resolution: SliceResolution,
    ) -> VfsResult<Option<ReadSlices>> {
        if resolution == SliceResolution::DeferLocalPending
            && self
                .vfs
                .has_local_pending_regular_file_state(self.ino, attr.committed_content_epoch)
        {
            return Ok(None);
        }
        self.resolve_slices_for_attr(attr, offset, buffer_len, dirty_attr_present)
            .await
            .map(Some)
    }

    fn ignored_attr(&self) -> Option<InodeAttr> {
        self.vfs.ignored_entry_attr(self.ino)
    }

    fn dirty_attr(&self) -> VfsResult<Option<InodeAttr>> {
        let Some(dirty_attr) = self
            .vfs
            .state
            .namespace
            .dirty_attrs
            .lock()
            .get(&self.ino)
            .cloned()
        else {
            return Ok(None);
        };

        if self
            .vfs
            .prefer_dirty_attr(&dirty_attr, self.vfs.is_scratch_inode(self.ino)?)
        {
            return Ok(Some(dirty_attr));
        }

        let remote_attr = match self.vfs.sync_meta().get_attr(self.ino) {
            Ok(remote_attr) => remote_attr,
            // An unlinked-while-open inode has no authoritative row to refresh from.
            Err(MetaError::InodeNotFound(_)) => return Ok(Some(dirty_attr)),
            Err(error) => {
                warn!(
                    ino = self.ino,
                    error = %error,
                    "failed to refresh drained dirty attr from authoritative metadata"
                );
                return Ok(Some(dirty_attr));
            }
        };
        if matches!(
            self.vfs.try_supersede_local_regular_file_state(
                self.ino,
                &remote_attr,
                SupersedeCheck::ReadyAttrSupersedes,
                false,
                None,
            ),
            SupersedeOutcome::Cleared(_)
        ) {
            return Ok(Some(remote_attr));
        }

        Ok(Some(dirty_attr))
    }

    async fn dirty_attr_async(&self) -> VfsResult<Option<InodeAttr>> {
        let Some(dirty_attr) = self
            .vfs
            .state
            .namespace
            .dirty_attrs
            .lock()
            .get(&self.ino)
            .cloned()
        else {
            return Ok(None);
        };

        if self
            .vfs
            .prefer_dirty_attr(&dirty_attr, self.vfs.is_scratch_inode(self.ino)?)
        {
            return Ok(Some(dirty_attr));
        }

        let ino = self.ino;
        let meta = self.vfs.meta.clone();
        let remote_attr =
            match run_meta(meta, move |engine: Arc<dyn VfsMeta>| engine.get_attr(ino)).await {
                Ok(remote_attr) => remote_attr,
                // An unlinked-while-open inode has no authoritative row to refresh from.
                Err(VfsError::Meta(MetaError::InodeNotFound(_))) => return Ok(Some(dirty_attr)),
                Err(error) => {
                    warn!(
                        ino = self.ino,
                        error = %error,
                        "failed to refresh drained dirty attr from authoritative metadata"
                    );
                    return Ok(Some(dirty_attr));
                }
            };
        if matches!(
            self.vfs.try_supersede_local_regular_file_state(
                self.ino,
                &remote_attr,
                SupersedeCheck::ReadyAttrSupersedes,
                false,
                None,
            ),
            SupersedeOutcome::Cleared(_)
        ) {
            return Ok(Some(remote_attr));
        }

        Ok(Some(dirty_attr))
    }

    fn cached_attr(&mut self) -> VfsResult<Option<InodeAttr>> {
        let cached_attr = self
            .vfs
            .state
            .namespace
            .attr_read_cache
            .lock()
            .get(self.ino, Instant::now());
        let Some(cached_attr) = cached_attr else {
            return Ok(None);
        };

        if self.vfs.is_scratch_inode(self.ino)?
            || self.vfs.local_attr_refresh_decision(self.ino, &cached_attr)
                == MetadataRefreshDecision::UseLocal
        {
            return Ok(Some(cached_attr));
        }

        let remote_attr = match self.vfs.sync_meta().get_attr(self.ino) {
            Ok(remote_attr) => remote_attr,
            Err(MetaError::InodeNotFound(_)) => return Err(self.stale_inode_not_found()),
            Err(error) => {
                warn!(
                    ino = self.ino,
                    error = %error,
                    "failed to refresh cached pending attr from authoritative metadata"
                );
                return Ok(Some(cached_attr));
            }
        };
        if StudioVfs::is_fully_published_regular_file(&remote_attr) {
            // A write that raced the local-state check skips the clear; the
            // uncached remote attr is then only this call's answer.
            let SupersedeOutcome::Cleared(Some(observation)) =
                self.vfs.try_supersede_local_regular_file_state(
                    self.ino,
                    &remote_attr,
                    SupersedeCheck::NoNewerLocalState,
                    false,
                    Some(self.attr_observation),
                )
            else {
                return Ok(Some(remote_attr));
            };
            self.attr_observation = observation;
        }
        self.cache_attr(&remote_attr);
        Ok(Some(remote_attr))
    }

    async fn cached_attr_async(&mut self) -> VfsResult<Option<InodeAttr>> {
        let Some(cached_attr) = self
            .vfs
            .state
            .namespace
            .attr_read_cache
            .lock()
            .get(self.ino, Instant::now())
        else {
            return Ok(None);
        };

        if self.vfs.is_scratch_inode(self.ino)?
            || self.vfs.local_attr_refresh_decision(self.ino, &cached_attr)
                == MetadataRefreshDecision::UseLocal
        {
            return Ok(Some(cached_attr));
        }

        let ino = self.ino;
        let meta = self.vfs.meta.clone();
        let remote_attr =
            match run_meta(meta, move |engine: Arc<dyn VfsMeta>| engine.get_attr(ino)).await {
                Ok(remote_attr) => remote_attr,
                Err(VfsError::Meta(MetaError::InodeNotFound(_))) => {
                    return Err(self.stale_inode_not_found());
                }
                Err(error) => {
                    warn!(
                        ino = self.ino,
                        error = %error,
                        "failed to refresh cached pending attr from authoritative metadata"
                    );
                    return Ok(Some(cached_attr));
                }
            };
        if StudioVfs::is_fully_published_regular_file(&remote_attr) {
            // A write that raced the local-state check skips the clear; the
            // uncached remote attr is then only this call's answer.
            let SupersedeOutcome::Cleared(Some(observation)) =
                self.vfs.try_supersede_local_regular_file_state(
                    self.ino,
                    &remote_attr,
                    SupersedeCheck::NoNewerLocalState,
                    false,
                    Some(self.attr_observation),
                )
            else {
                return Ok(Some(remote_attr));
            };
            self.attr_observation = observation;
        }
        self.cache_attr(&remote_attr);
        Ok(Some(remote_attr))
    }

    fn cache_attr(&self, attr: &InodeAttr) {
        if self
            .vfs
            .state
            .upload
            .deleted_inodes
            .lock()
            .contains(&self.ino)
        {
            self.vfs
                .state
                .namespace
                .attr_read_cache
                .lock()
                .remove(self.ino);
            return;
        }
        self.vfs
            .state
            .namespace
            .attr_read_cache
            .lock()
            .put_observed(
                self.ino,
                attr.clone(),
                ATTR_CACHE_TTL,
                Instant::now(),
                self.attr_observation,
            );
    }

    fn clear_stale_state(&self) {
        self.vfs
            .state
            .namespace
            .attr_read_cache
            .lock()
            .remove(self.ino);
        if !self.vfs.handle_table.begin_stale_cleanup(self.ino) {
            return;
        }
        self.vfs.clear_pending_payloads_for_inode(self.ino);
        self.vfs.clear_inode_incarnation(self.ino);
        self.vfs
            .state
            .namespace
            .dirty_attrs
            .lock()
            .remove(&self.ino);
    }

    fn stale_inode_not_found(&self) -> VfsError {
        self.clear_stale_state();
        VfsError::Meta(MetaError::InodeNotFound(self.ino))
    }

    fn read_len_for_attr(&self, attr: &InodeAttr, offset: u64, buffer_len: u64) -> u64 {
        attr.size.saturating_sub(offset).min(buffer_len)
    }

    async fn resolve_slices_for_attr(
        &self,
        attr: &InodeAttr,
        offset: u64,
        buffer_len: u64,
        dirty_attr_present: bool,
    ) -> VfsResult<ReadSlices> {
        let read_len = self.read_len_for_attr(attr, offset, buffer_len);
        if read_len == 0 {
            return Ok(ReadSlices::from(Arc::from([])));
        }
        if self.vfs.is_scratch_inode(self.ino)? {
            let ino = self.ino;
            let meta = self.vfs.meta.clone();
            let resolved = match run_meta(meta, move |engine: Arc<dyn VfsMeta>| {
                engine.lookup_scratch_slices(ino, offset, read_len)
            })
            .await
            {
                Ok(resolved) => resolved,
                Err(VfsError::Meta(MetaError::InodeNotFound(_))) => {
                    return Err(self.stale_inode_not_found());
                }
                Err(err) => return Err(err),
            };
            return Ok(ReadSlices::from(Arc::from(resolved)));
        }
        let dirty_attr_cacheable =
            dirty_attr_present && !self.vfs.inode_has_dirty_writer_stack(self.ino);
        if dirty_attr_present && !dirty_attr_cacheable {
            let ino = self.ino;
            let meta = self.vfs.meta.clone();
            let resolved = match run_meta(meta, move |engine: Arc<dyn VfsMeta>| {
                engine.lookup_regular_file_slices(ino, offset, read_len)
            })
            .await
            {
                Ok(resolved) => resolved,
                Err(VfsError::Meta(MetaError::InodeNotFound(_))) => {
                    return Err(self.stale_inode_not_found());
                }
                Err(err) => return Err(err),
            };
            return Ok(ReadSlices::from(Arc::from(resolved)));
        }

        let cache_key = if dirty_attr_cacheable {
            PublishedReadPlanCacheKey::from_locally_stable_attr(attr)
        } else {
            PublishedReadPlanCacheKey::from_attr(attr)
        };
        if let Some(key) = cache_key {
            let requested_end = offset.saturating_add(read_len);
            if let Some(mut cached) = self.vfs.state.read.published_read_plan_cache_get(
                self.ino,
                key,
                offset,
                requested_end,
            ) {
                cached.ordered_base &= !dirty_attr_present;
                return Ok(cached);
            }

            let cache_window_len = read_len.max(
                (self.vfs.block_size as u64)
                    .saturating_mul(PUBLISHED_READ_PLAN_CACHE_WINDOW_BLOCKS),
            );
            let cache_end =
                offset.saturating_add(attr.size.saturating_sub(offset).min(cache_window_len));
            let cache_read_len = cache_end.saturating_sub(offset);
            let ino = self.ino;
            let meta = self.vfs.meta.clone();
            let resolved = match run_meta(meta, move |engine: Arc<dyn VfsMeta>| {
                engine.lookup_regular_file_slices(ino, offset, cache_read_len)
            })
            .await
            {
                Ok(resolved) => resolved,
                Err(VfsError::Meta(MetaError::InodeNotFound(_))) => {
                    return Err(self.stale_inode_not_found());
                }
                Err(err) => return Err(err),
            };
            let spans = Arc::<[ResolvedSliceSpan]>::from(resolved);
            let mut resolved = if dirty_attr_present {
                ReadSlices::from(spans)
            } else {
                ReadSlices::published(spans)
            };
            #[cfg(test)]
            self.vfs
                .state
                .read
                .run_before_published_read_plan_cache_put_for_test();
            if !self.vfs.put_published_read_plan_if_observed(
                self.ino,
                key,
                offset,
                cache_end,
                resolved.clone(),
                self.attr_observation,
            ) {
                resolved.ordered_base = false;
            }
            return Ok(resolved);
        }
        let ino = self.ino;
        let meta = self.vfs.meta.clone();
        match run_meta(meta, move |engine: Arc<dyn VfsMeta>| {
            engine.lookup_regular_file_slices(ino, offset, read_len)
        })
        .await
        {
            Ok(resolved) => Ok(ReadSlices::from(Arc::from(resolved))),
            Err(VfsError::Meta(MetaError::InodeNotFound(_))) => Err(self.stale_inode_not_found()),
            Err(err) => Err(err),
        }
    }

    async fn load_attr_from_meta(&self) -> VfsResult<InodeAttr> {
        let ino = self.ino;
        let meta = self.vfs.meta.clone();
        let attr = match run_meta(meta, move |engine: Arc<dyn VfsMeta>| {
            match engine.get_scratch_attr(ino) {
                Ok(attr) => Ok(attr),
                Err(MetaError::InodeNotFound(_)) => engine.get_attr(ino),
                Err(err) => Err(err),
            }
        })
        .await
        {
            Ok(attr) => attr,
            Err(VfsError::Meta(MetaError::InodeNotFound(_))) => {
                return Err(self.stale_inode_not_found());
            }
            Err(err) => return Err(err),
        };
        self.cache_attr(&attr);
        Ok(attr)
    }

    fn load_attr_from_meta_sync(&self) -> VfsResult<InodeAttr> {
        let meta = self.vfs.sync_meta();
        let attr = match meta.get_scratch_attr(self.ino) {
            Ok(attr) => attr,
            Err(MetaError::InodeNotFound(_)) => match meta.get_attr(self.ino) {
                Ok(attr) => attr,
                Err(MetaError::InodeNotFound(_)) => return Err(self.stale_inode_not_found()),
                Err(err) => return Err(VfsError::Meta(err)),
            },
            Err(err) => return Err(VfsError::Meta(err)),
        };
        self.cache_attr(&attr);
        Ok(attr)
    }

    async fn load_attr_and_slices_from_meta(
        &self,
        offset: u64,
        buffer_len: u64,
        resolution: SliceResolution,
    ) -> VfsResult<ReadMetadata> {
        let attr = self.load_attr_from_meta().await?;
        let resolved_slices = self
            .resolve_slices_for_read(&attr, offset, buffer_len, false, resolution)
            .await?;
        self.cache_attr(&attr);
        Ok(ReadMetadata {
            attr,
            resolved_slices,
        })
    }
}

impl StudioVfs {
    // A short read alone does not give the reader ownership of local data.
    // Recheck the current file, lifecycle and pins under the backend mutation gate.
    async fn evict_short_download(
        &self,
        object_id: u64,
        offset: usize,
        len: usize,
    ) -> VfsResult<()> {
        let backend = self.local_payload_backend.clone();
        let required_len = offset.saturating_add(len) as u64;
        let ((), timing) = super::run_local_cache_io_blocking(move || {
            backend.evict_truncated_download(object_id, required_len)?;
            Ok(())
        })
        .await?;
        self.record_local_cache_io_timing(timing);
        Ok(())
    }

    pub(super) async fn read_metadata_block_from_slice_graph_async(
        &self,
        ino: Ino,
        block_index: u32,
        visible_size: u64,
    ) -> VfsResult<Option<Bytes>> {
        let logical_len = self.logical_block_len(visible_size, block_index);
        if logical_len == 0 {
            return Ok(None);
        }

        let block_start = (block_index as u64).saturating_mul(self.block_size as u64);
        let meta = self.meta.clone();
        let resolved = run_meta(meta, move |engine: Arc<dyn VfsMeta>| {
            engine.lookup_regular_file_slices(ino, block_start, logical_len as u64)
        })
        .await?;
        if resolved.is_empty() {
            return Ok(None);
        }

        // Read-modify-write needs the metadata view alone, with the same
        // mapping checks and exact payload reads as a foreground read.
        let mut planner = ReadDataPlanner::new(block_start, logical_len as u64)
            .ok_or_else(|| VfsError::Other("metadata block range overflow".into()))?;
        planner.claim_resolved_metadata_in_place(&resolved)?;
        let mut segments = planner.finish();
        segments.sort_by_key(|segment| segment.range.start());
        let reader = DataReader::new(self, ino, block_start, logical_len as u64, None, None);
        let mut buffer = vec![0u8; logical_len];
        if reader.assemble_into(&segments, &mut buffer).await? != logical_len {
            return Err(VfsError::Io(std::io::Error::from(
                std::io::ErrorKind::UnexpectedEof,
            )));
        }
        Ok(Some(Bytes::from(buffer)))
    }

    /// Returns whether `attr` may be served locally or needs an authoritative
    /// refresh, probing pending local state only when `attr` requires it.
    fn local_attr_refresh_decision(&self, ino: Ino, attr: &InodeAttr) -> MetadataRefreshDecision {
        MetadataRefreshDecision::for_local_attr(attr, || {
            self.has_local_pending_regular_file_state(ino, attr.committed_content_epoch)
        })
    }

    /// Summarizes every in-process pending-state family that keeps local
    /// regular-file metadata newer than authoritative metadata.
    ///
    /// Each probe takes and releases its own lock without nesting, and the
    /// chain stops at the first pending family it observes. The sharded
    /// writer-stack probe runs before the store-wide local-dirty maps so
    /// actively written inodes do not contend on those global locks.
    pub(super) fn has_local_pending_regular_file_state(
        &self,
        ino: Ino,
        committed_epoch: u64,
    ) -> bool {
        self.state.writer_stack.has_unsettled_writers(ino)
            || self.has_pending_local_dirty_payloads_for_inode(ino)
            || self.inode_has_pending_uploads(ino)
            || self.has_pending_incarnation_newer_than(ino, committed_epoch)
            || self.has_deferred_namespace_metadata(ino)
    }

    fn prefer_dirty_attr(&self, dirty: &InodeAttr, scratch: bool) -> bool {
        scratch
            || self.local_attr_refresh_decision(dirty.ino, dirty)
                == MetadataRefreshDecision::UseLocal
    }

    /// Apply getattr's in-memory precedence to an already resolved local row.
    /// Enumeration observes supersession without retiring writer or payload state.
    pub(super) fn walk_attr(&self, stored: InodeAttr, scratch: bool) -> InodeAttr {
        let ino = stored.ino;
        let attr = if let Some(deferred) = self.deferred_namespace_attr(ino) {
            deferred
        } else if let Some(dirty) = self.peek_dirty_attr(ino)
            && (self.prefer_dirty_attr(&dirty, scratch)
                || !self.ready_attr_supersedes_local_regular_file_state(ino, &stored))
        {
            dirty
        } else {
            stored
        };
        self.with_deferred_parent_updates(attr)
    }

    pub(super) fn getattr_unchecked(&self, ino: Ino) -> VfsResult<InodeAttr> {
        self.getattr_base_unchecked(ino)
            .map(|attr| self.with_deferred_parent_updates(attr))
    }

    /// Like [`Self::getattr_unchecked`], without parent updates of pending
    /// deferred creates; a base for attributes that the VFS stores.
    pub(super) fn getattr_base_unchecked(&self, ino: Ino) -> VfsResult<InodeAttr> {
        trace!(
            target: "studiofs_vfs::metadata_baseline::metadata_getattr",
            "VFS metadata getattr"
        );
        if self.is_runtime_stats_file_ino(ino) {
            return Ok(self.runtime_stats_file_attr());
        }
        if let Some(attr) = self.deferred_namespace_attr(ino) {
            return Ok(attr);
        }
        ReadMetadataResolver::new(self, ino).resolve_attr_sync()
    }

    /// Returns the observation token currently guarding cached attributes for `ino`.
    ///
    /// Callers capture this token before binding an attribute-cache result to a
    /// path shortcut. Invalidation retires the token, so a later lookup can
    /// safely reject the shortcut and use the authoritative local path.
    pub(super) fn attr_read_observation(&self, ino: Ino) -> super::AttrReadObservation {
        self.state.namespace.attr_read_cache.lock().observation(ino)
    }

    /// Capture invalidation ordering before reading attributes for an unknown inode.
    pub fn observe_attributes(&self) -> super::AttributeObservation {
        self.state
            .namespace
            .attr_read_cache
            .lock()
            .observe_attributes()
    }

    /// Preserve the source cache deadline when retaining an attribute snapshot.
    pub fn attribute_cache_deadline(&self, attr: &InodeAttr) -> Option<Instant> {
        self.state
            .namespace
            .attr_read_cache
            .lock()
            .deadline_if_matches(attr)
    }

    /// Validate access and invalidation ordering before reusing reply attributes.
    ///
    /// Later invalidations must still be delivered through the bridge's normal
    /// pending-reply or open-handle notification path.
    pub fn can_reuse_attributes(
        &self,
        attr: &InodeAttr,
        observed: super::AttributeObservation,
    ) -> VfsResult<bool> {
        let ino = attr.ino;
        // Synthetic attributes and active trash containers can change without ordinary cache retirement.
        if self.should_bypass_bridge_entry_cache(ino) {
            return Ok(false);
        }
        // Mirror the path shortcut: attributes that need an authoritative
        // re-read must not skip it.
        if self.local_attr_refresh_decision(ino, attr)
            == MetadataRefreshDecision::RefreshAuthoritative
        {
            return Ok(false);
        }
        self.enforce_access(ino, AccessLevel::ReadOnly)?;
        Ok(self
            .state
            .namespace
            .attr_read_cache
            .lock()
            .attributes_unchanged(ino, observed))
    }

    /// Returns a reusable cached attribute when the expected observation and
    /// local-first read-safety checks still permit the path shortcut.
    ///
    /// `Ok(None)` means the caller must use normal component resolution because
    /// the observation expired, was retired, or is shadowed by local state.
    pub(super) fn cached_attr_for_path_shortcut(
        &self,
        ino: Ino,
        expected: super::AttrReadObservation,
    ) -> VfsResult<Option<InodeAttr>> {
        if self.should_bypass_bridge_entry_cache(ino)
            || self.ignored_entry_attr(ino).is_some()
            || self.has_deferred_namespace_attr_or_inode(ino)
            || self.peek_dirty_attr(ino).is_some()
        {
            return Ok(None);
        }

        let Some(attr) = self.state.namespace.attr_read_cache.lock().get_if_observed(
            ino,
            expected,
            Instant::now(),
        ) else {
            return Ok(None);
        };

        if self.local_attr_refresh_decision(ino, &attr)
            == MetadataRefreshDecision::RefreshAuthoritative
        {
            return Ok(None);
        }

        self.enforce_access(ino, AccessLevel::ReadOnly)?;
        Ok(Some(attr))
    }

    pub(super) async fn getattr_async_unchecked(&self, ino: Ino) -> VfsResult<InodeAttr> {
        trace!(
            target: "studiofs_vfs::metadata_baseline::metadata_getattr",
            "VFS metadata getattr"
        );
        if self.is_runtime_stats_file_ino(ino) {
            return Ok(self.runtime_stats_file_attr());
        }
        let attr = match self.deferred_namespace_attr(ino) {
            Some(attr) => attr,
            None => ReadMetadataResolver::new(self, ino).resolve_attr().await?,
        };
        Ok(self.with_deferred_parent_updates(attr))
    }

    pub(super) async fn resolve_read_metadata_async(
        &self,
        ino: Ino,
        offset: u64,
        buffer_len: u64,
    ) -> VfsResult<(InodeAttr, Arc<[ResolvedSliceSpan]>)> {
        let resolved = ReadMetadataResolver::new(self, ino)
            .resolve_for_read(offset, buffer_len, SliceResolution::Eager)
            .await?;
        // With eager resolution every branch must return slices. An empty fallback
        // here would serve zero-filled data, so treat a missing slice list as an error.
        debug_assert!(
            resolved.resolved_slices.is_some(),
            "eager read metadata resolution must produce slices"
        );
        let resolved_slices = resolved.resolved_slices.ok_or_else(|| {
            VfsError::Other("eager read metadata resolution deferred its slices".to_owned())
        })?;
        Ok((resolved.attr, resolved_slices.spans))
    }

    pub(super) async fn prepare_foreground_read(
        &self,
        ino: Ino,
        offset: u64,
        requested_len: usize,
    ) -> VfsResult<PreparedForegroundRead> {
        let debug_path = self.debug_pending_target_path(ino);
        if let Some(path) = &debug_path {
            info!(
                ino,
                path = %path,
                offset,
                requested_len,
                "debug target prepare_foreground_read resolving metadata"
            );
        }
        let ReadMetadata {
            attr,
            resolved_slices,
        } = ReadMetadataResolver::new(self, ino)
            .resolve_for_read(
                offset,
                requested_len as u64,
                SliceResolution::DeferLocalPending,
            )
            .await?;
        let context = ReadRequestContext::from_attr(self, ino, attr);
        let read_len = context.read_len(offset, requested_len);
        if let Some(path) = &debug_path {
            info!(
                ino,
                path = %path,
                offset,
                requested_len,
                read_len,
                attr_size = context.attr.size,
                attr_upload_state = ?context.attr.upload_state,
                attr_content_epoch = context.attr.content_epoch,
                attr_committed_content_epoch = context.attr.committed_content_epoch,
                resolved_slice_count = resolved_slices.as_ref().map(|slices| slices.spans.len()),
                "debug target prepare_foreground_read resolved metadata"
            );
        }
        Ok(PreparedForegroundRead {
            ram_fill: false,
            restore_local_only: false,
            context,
            resolved_slices,
            read_len,
        })
    }

    pub(super) async fn execute_prepared_foreground_read(
        &self,
        fh: Option<u64>,
        ino: Ino,
        offset: u64,
        buffer: &mut [u8],
        prepared: &PreparedForegroundRead,
        speculative_read: Option<(ReadAheadToken, usize)>,
    ) -> VfsResult<usize> {
        debug_assert!(prepared.read_len > 0);
        let planned_read_len = prepared.read_len.min(buffer.len());
        let blocks_needed =
            self.calculate_blocks_needed(offset, planned_read_len, prepared.context.attr.size);
        let open_file = fh.and_then(|handle| self.handle_table.get(handle));
        let owner_token = open_file
            .as_ref()
            .and_then(|open_file| open_file.vfs_read_ahead_token());
        let access = self.state.read.observe_read_access(
            open_file.as_ref(),
            ino,
            offset,
            buffer.len(),
            self.access_tracker,
        );
        if let Some(path) = self.debug_pending_target_path(ino) {
            info!(
                ino,
                path = %path,
                fh = fh.unwrap_or_default(),
                offset,
                requested_len = buffer.len(),
                read_len = prepared.read_len,
                stream_id = access.stream_id,
                previous_access_class = access.previous_class.as_str(),
                access_class = access.class.as_str(),
                prefetch_enabled = access.policy.prefetch_enabled,
                readahead_base_width = access.policy.readahead_base_width,
                readahead_max_width = access.policy.readahead_max_width,
                readahead_min_prefetch = access.policy.readahead_min_prefetch,
                first_block = blocks_needed.first().map(|entry| entry.0).unwrap_or(u32::MAX),
                last_block = blocks_needed.last().map(|entry| entry.0).unwrap_or(u32::MAX),
                block_count = blocks_needed.len(),
                "debug target foreground read"
            );
        }
        let mut guard = ForegroundReadScope::new(
            &self.state.read,
            self.upload_fg_read_latency_window,
            access.policy,
        );
        // Restore queues required objects only after releasing its source gates.
        // Speculative read-ahead could race that recovery and consume queue space.
        if !prepared.restore_local_only {
            let io = &self.state.metrics.io;
            if prepared.ram_fill {
                io.ram_hint_attempts.inc();
            } else {
                io.demand_hint_attempts.inc();
            }
            self.enqueue_prefetch_hint(
                ino,
                access.stream_id,
                access.policy,
                &blocks_needed,
                owner_token,
            );
        }
        // This is the launch linearization point for speculative read-window
        // I/O. A Kernel switch before this check shrinks the DataReader to the
        // original caller request; I/O already launched after a successful
        // check is allowed to finish.
        let allow_partial_remote_read = access.class == AccessClass::RandomInteractiveRead
            && access.confirmed_seek
            && speculative_read.is_none()
            && blocks_needed.len() == 1
            && planned_read_len <= crate::fetch::MAX_PARTIAL_FETCH_SIZE;
        let read_len = match speculative_read {
            Some((token, fallback_len)) if !self.read_ahead_token_is_current(token) => {
                planned_read_len.min(fallback_len)
            }
            _ => planned_read_len,
        };
        // Pending bytes may move into metadata after preparation; claim local spans
        // before resolving the remaining graph so that handoff cannot become a hole.
        let resolved_slices = prepared.resolved_slices.as_ref().filter(|_| {
            prepared.context.pending_content_epoch.is_none()
                && !self.has_local_pending_regular_file_state(
                    ino,
                    prepared.context.attr.committed_content_epoch,
                )
        });
        let mut data_reader = DataReader::new(
            self,
            ino,
            offset,
            read_len as u64,
            prepared.context.pending_content_epoch,
            None,
        );
        data_reader.resolved_regular_file_slices = resolved_slices.map(ReadSlices::view);
        data_reader.allow_partial_remote_read = allow_partial_remote_read;
        data_reader.restore_local_only = prepared.restore_local_only;
        if !prepared.restore_local_only && !prepared.ram_fill {
            data_reader.demand_prefix =
                speculative_read.map_or(read_len, |(_, len)| len.min(read_len));
        }
        // Only read_into_fh_session supplies a mounted handle. Inode-only
        // reads, retained copies and RAM fills stay maintenance by default.
        #[cfg(feature = "local-demand")]
        if let Some(handle) = &open_file
            && handle.ino == ino
            && !prepared.restore_local_only
        {
            data_reader.origin = ReadOrigin::Mounted {
                caller_bytes: speculative_read
                    .map_or(read_len, |(_, requested)| requested.min(read_len)),
            };
        }
        let written = data_reader.read_into(buffer).await?;

        guard.record_bytes(written as u64);
        Ok(written)
    }

    pub(super) async fn resolve_prefetch_batch_context(
        &self,
        ino: Ino,
        read_context: Option<PrefetchReadContext>,
    ) -> VfsResult<Option<PrefetchReadContext>> {
        if let Some(read_context) = read_context {
            return Ok(Some(read_context));
        }
        let attr = self.getattr_async(ino).await?;
        let read_context = ReadRequestContext::from_attr(self, ino, attr);
        if read_context.placeholder_visible(self, ino) {
            return Ok(None);
        }
        Ok(Some(read_context.prefetch_context()))
    }

    pub(super) async fn read_prefetch_batch(&self, batch: PrefetchBatch) {
        let _payload_lifetime = self.state.read.prefetch_payload_gate.read().await;
        let PrefetchBatch {
            ino,
            mut block_indices,
            read_context,
            owner_token,
            mut sibling,
        } = batch;
        if self.shutdown_requested()
            || owner_token.is_some_and(|token| !self.read_ahead_token_is_current(token))
        {
            self.finish_prefetch_blocks(ino, &block_indices);
            return;
        }

        let owner_is_current =
            || owner_token.is_none_or(|token| self.read_ahead_token_is_current(token));
        let result = async {
            // Filtered blocks will no longer reach finish_prefetch_blocks.
            block_indices.retain(|&block| {
                let relevant = self.readahead.is_prefetch_relevant(ino, block);
                if !relevant {
                    self.readahead.finish_prefetch(ino, block);
                }
                relevant
            });
            if block_indices.is_empty() {
                return Ok(());
            }

            let Some(queued_context) = self
                .resolve_prefetch_batch_context(ino, read_context)
                .await?
            else {
                return Ok(());
            };
            if !owner_is_current() {
                return Ok(());
            }
            if queued_context.size == 0 {
                // Generic listings have no block zero to warm. A numbered
                // frame may still be growing, so preserve its retry policy.
                if !self.shutdown_requested()
                    && let Some(reservation) = sibling.take_if(|r| !r.numeric)
                {
                    reservation.consume();
                }
                return Ok(());
            }
            let Some(eof_block) = queued_context.eof_block(self.block_size) else {
                return Ok(());
            };
            block_indices.retain(|&block| {
                if block > eof_block {
                    self.readahead.finish_prefetch(ino, block);
                }
                block <= eof_block
            });
            if block_indices.is_empty() {
                return Ok(());
            }

            for (first_block, last_block) in
                Self::contiguous_prefetch_block_ranges(&mut block_indices)
            {
                let block_start = (first_block as u64).saturating_mul(self.block_size as u64);
                let queued_block_end = ((last_block as u64).saturating_add(1))
                    .saturating_mul(self.block_size as u64)
                    .min(queued_context.size);
                let queued_block_len = queued_block_end.saturating_sub(block_start);
                if queued_block_len == 0 {
                    continue;
                }
                let (attr, resolved_slices) = self
                    .resolve_read_metadata_async(ino, block_start, queued_block_len)
                    .await?;
                if !owner_is_current() {
                    return Ok(());
                }
                let context = ReadRequestContext::from_attr(self, ino, attr);
                if context.placeholder_visible(self, ino) {
                    return Ok(());
                }
                if context.pending_content_epoch != queued_context.pending_content_epoch {
                    return Ok(());
                }
                let block_end = queued_block_end.min(context.attr.size);
                let block_len = block_end.saturating_sub(block_start);
                if block_len == 0 {
                    continue;
                }
                let data_reader = DataReader::new(
                    self,
                    ino,
                    block_start,
                    block_len,
                    context.pending_content_epoch,
                    Some(resolved_slices.as_ref()),
                );
                if !owner_is_current() {
                    return Ok(());
                }
                // Only sibling batches carry a reservation and they contain
                // exactly block zero. Declined work remains retryable.
                if data_reader.prefetch_only().await?
                    && owner_is_current()
                    && !self.shutdown_requested()
                    && let Some(reservation) = sibling.take()
                {
                    reservation.consume();
                }
            }
            Ok::<(), VfsError>(())
        }
        .await;
        if matches!(&result, Err(VfsError::Meta(MetaError::InodeNotFound(missing))) if *missing == ino)
            && owner_is_current()
            && !self.shutdown_requested()
            && let Some(reservation) = sibling.take()
        {
            reservation.consume();
        }
        if let Err(error) = result {
            debug!(
                ino,
                block_indices = ?block_indices,
                error = %error,
                "prefetch worker resolver path failed"
            );
        }
        self.finish_prefetch_blocks(ino, &block_indices);
    }

    fn finish_prefetch_blocks(&self, ino: Ino, block_indices: &[u32]) {
        for block_index in block_indices {
            self.readahead.finish_prefetch(ino, *block_index);
        }
    }

    /// Returns the persisted inode attributes for `ino`, enforcing `ReadOnly` access.
    ///
    /// This is the read-path entrypoint used by metadata callbacks that need a consistent view of
    /// file type, size, timestamps, and related attributes. Callers that only need the current
    /// in-memory attribute immediately after a successful write should prefer
    /// [`peek_dirty_attr`](Self::peek_dirty_attr) to avoid a metadata round-trip.
    pub fn getattr(&self, ino: Ino) -> VfsResult<InodeAttr> {
        if let Some(attr) = self.snapshot_root_attr(ino)? {
            return Ok(attr.clone());
        }
        if super::byos::contains(ino)
            && let Some(registry) = self.projections()
        {
            return registry.getattr(self, ino);
        }
        if self.is_synthesized_ignored_ino(ino) {
            let ignored = self.visible_ignored_entry_snapshot(ino)?;
            self.enforce_access(ino, AccessLevel::ReadOnly)?;
            return Ok(self.ignored_entry_attr(ino).unwrap_or(ignored.attr));
        }
        let mut attr = self.getattr_unchecked(ino)?;
        self.enforce_access(ino, AccessLevel::ReadOnly)?;
        if attr.parent == studiofs_meta::ROOT_INO
            && attr.kind == FileType::Directory
            && self.trash_root_ino()? == Some(ino)
        {
            attr = self.normalize_trash_root_attr(attr);
        }
        Ok(attr)
    }

    /// Returns the in-memory dirty attribute for `ino` without a metadata round-trip.
    ///
    /// After any successful write the dirty-attr map is always populated with an up-to-date
    /// size and mtime. Callers that only need file info immediately after a write should prefer
    /// this over `getattr` to avoid re-running the full `ReadMetadataResolver` on every write
    /// callback. Returns `None` when there is no in-memory dirty state for the inode.
    pub fn peek_dirty_attr(&self, ino: Ino) -> Option<InodeAttr> {
        self.state.namespace.dirty_attrs.lock().get(&ino).cloned()
    }

    pub(super) async fn getattr_async(&self, ino: Ino) -> VfsResult<InodeAttr> {
        if self.is_synthesized_ignored_ino(ino) {
            let ignored = self.visible_ignored_entry_snapshot(ino)?;
            self.enforce_access_async(ino, AccessLevel::ReadOnly)
                .await?;
            return Ok(self.ignored_entry_attr(ino).unwrap_or(ignored.attr));
        }
        let mut attr = self.getattr_async_unchecked(ino).await?;
        self.enforce_access_async(ino, AccessLevel::ReadOnly)
            .await?;
        if attr.parent == studiofs_meta::ROOT_INO
            && attr.kind == FileType::Directory
            && self.trash_root_ino()? == Some(ino)
        {
            attr = self.normalize_trash_root_attr(attr);
        }
        Ok(attr)
    }
}

fn copy_partial_committed_payload_into(
    data: &[u8],
    object_id: u64,
    dst: &mut [u8],
) -> VfsResult<()> {
    if data.len() != dst.len() {
        return Err(VfsError::Fetch(crate::fetch::FetchError::CorruptFragment {
            object_id,
            reason: format!(
                "partial committed payload length mismatch: requested={}, received={}",
                dst.len(),
                data.len()
            ),
        }));
    }
    dst.copy_from_slice(data);
    Ok(())
}

#[cfg(test)]
pub(super) mod tests {
    #[test]
    fn short_partial_committed_payload_is_an_error() {
        let mut dst = [0xAA; 4];

        let error = super::copy_partial_committed_payload_into(&[1, 2, 3], 42, &mut dst)
            .expect_err("short committed range must not be zero-filled");

        assert_eq!(
            crate::bridge::classify_vfs_error(&error),
            crate::bridge::BridgeVfsErrorKind::DataCorruption
        );
        assert!(super::copy_partial_committed_payload_into(&[0; 5], 42, &mut dst).is_err());
        assert_eq!(dst, [0xAA; 4]);
    }

    #[test]
    fn lookup_preserves_binding_and_pending_bytes_until_attributes_reconcile() {
        use studiofs_meta::{MetaFsOps, MetaNamespace};

        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (_rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "lookup-reconcile");
        for cached in [false, true] {
            let name = if cached { b"warm" } else { b"cold" };
            let attr = meta.create_file(ROOT_INO, name, 0, 0, 0o644).unwrap();
            if cached {
                assert_eq!(vfs.lookup(ROOT_INO, name).unwrap().ino, attr.ino);
                vfs.invalidate_attr_read_cache([attr.ino]);
            }
            seed_pending_read_state(&vfs, attr.ino);
            meta.remove_attr(attr.ino).unwrap();
            let resolver = vfs.namespace_resolver(NamespacePathStyle::Posix);
            let path = std::str::from_utf8(name).unwrap();
            assert!(matches!(
                resolver.resolve_path(path),
                Err(VfsError::Meta(MetaError::InodeNotFound(_)))
            ));
            assert_eq!(meta.lookup(ROOT_INO, name).unwrap().ino, attr.ino);
            assert_eq!(
                vfs.state.local_dirty.pending_payloads.lock()[&(attr.ino, 0)].data,
                &b"stale"[..]
            );
            meta.set_attr(&attr).unwrap();
            assert_eq!(resolver.resolve_path(path).unwrap().ino, attr.ino);
        }
    }

    #[test]
    fn healing_evicts_cached_attr_but_preserves_open_handle_attr() {
        use studiofs_meta::MetaFsOps;

        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "healing-open-handle");
        let name = b"open";
        let ino = meta.create_file(ROOT_INO, name, 0, 0, 0o644).unwrap().ino;
        let fh = vfs.open_file(ino, OpenFlags::RDWR, false).unwrap();
        assert_eq!(vfs.getattr(ino).unwrap().ino, ino);
        assert!(vfs.state.namespace.attr_read_cache.lock().contains(ino));
        meta.remove_attr(ino).unwrap();

        assert!(
            vfs.heal_dangling_entry_if_inode_missing(ROOT_INO, name)
                .unwrap()
        );
        assert!(matches!(
            vfs.getattr(ino),
            Err(VfsError::Meta(MetaError::InodeNotFound(found))) if found == ino
        ));
        assert_eq!(vfs.get_open_file_attr(fh).unwrap().ino, ino);
        rt.block_on(vfs.release_fh(fh)).unwrap();
    }

    #[test]
    fn healing_preserves_pending_state_while_last_release_owns_inode() {
        use studiofs_meta::MetaFsOps;

        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (_rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "healing-release");
        let name = b"closing";
        let ino = meta.create_file(ROOT_INO, name, 0, 0, 0o644).unwrap().ino;
        let handle = vfs.handle_table.open(ino, OpenFlags::RDWR, None, false);
        let dirty = seed_pending_read_state(&vfs, ino);
        vfs.state.namespace.dirty_attrs.lock().insert(ino, dirty);
        let (_, remaining, _, release) = vfs.handle_table.close_with(handle.fh, |_, _| {}).unwrap();
        let release = release.expect("last close must retain the inode");
        assert_eq!(remaining, 0);
        meta.remove_attr(ino).unwrap();

        assert!(
            vfs.heal_dangling_entry_if_inode_missing(ROOT_INO, name)
                .unwrap()
        );
        assert_eq!(
            vfs.state
                .namespace
                .dirty_attrs
                .lock()
                .get(&ino)
                .map(|attr| attr.size),
            Some(5)
        );
        assert_eq!(
            vfs.state.local_dirty.pending_payloads.lock()[&(ino, 0)].data,
            &b"stale"[..]
        );
        drop(release);
    }

    #[test]
    fn healing_one_name_preserves_pending_bytes_for_another_binding() {
        use studiofs_meta::{MetaFsOps, MetaNamespace};

        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (_rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "pending-alias");
        let attr = meta.create_file(ROOT_INO, b"first", 0, 0, 0o644).unwrap();
        meta.link(attr.ino, ROOT_INO, b"second").unwrap();
        seed_pending_read_state(&vfs, attr.ino);
        meta.remove_attr(attr.ino).unwrap();

        assert!(
            vfs.heal_dangling_entry_if_inode_missing(ROOT_INO, b"first")
                .unwrap()
        );
        assert_eq!(meta.lookup(ROOT_INO, b"second").unwrap().ino, attr.ino);
        assert!(
            vfs.state
                .local_dirty
                .pending_payloads
                .lock()
                .contains_key(&(attr.ino, 0))
        );
    }

    #[test]
    fn committed_reader_rejects_missing_objects_in_full_and_partial_reads() {
        use opendal::{Operator, services::Memory};
        use studiofs_data::store::DataStore;

        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, mut vfs, meta) = make_unstarted_test_vfs(&tmp, "missing-committed");
        let config = VfsConfig::default();
        let store = DataStore::with_operator_for_test(
            &DataStoreConfig::from(&test_format_info("missing-committed")),
            Operator::new(Memory::default()).unwrap(),
        )
        .unwrap();
        Arc::get_mut(&mut vfs).unwrap().fetch_scheduler =
            Arc::new(crate::fetch::FetchScheduler::new(
                Arc::new(store),
                vfs.cached_store.clone(),
                crate::aimd::AimdConfig::fetch_default(),
                0,
                Arc::new(crate::qos::QosController::from_config(&config)),
                crate::qos::TransitMemoryBudget::new(64 * 1024 * 1024),
                &config,
            ));
        rt.block_on(async {
            let mut attr = vfs.create(ROOT_INO, b"mapped", 0, 0, 0o644).unwrap();
            let ino = attr.ino;
            attr.size = 8;
            attr.committed_size = 8;
            attr.upload_state = MetaUploadState::Ready;
            meta.set_attr(&attr).unwrap();
            meta.stage_payload_slice(ino, 0, &PayloadRef::new_partial(8009, 4))
                .unwrap();
            vfs.invalidate_attr_read_cache([ino]);
            let mut out = [0xaa; 8];
            assert_eq!(vfs.read_into(ino, 4, &mut out).await.unwrap(), 4);
            assert_eq!(out, [0, 0, 0, 0, 0xaa, 0xaa, 0xaa, 0xaa]);
            let boundary = vfs.block_size;
            let spans =
                [(boundary - 4, 8009), (boundary, 8010)].map(|(start, id)| ResolvedSliceSpan {
                    chunk_id: ChunkId(0),
                    range: SliceRange::new(start, start + 4).unwrap(),
                    source: ResolvedSliceSource::Base,
                    slice_id: None,
                    slice_order: None,
                    payload: Some(PayloadRef::new_partial(id, 4)),
                });
            let multi = DataReader::new(&vfs, ino, u64::from(boundary - 4), 8, None, Some(&spans));
            multi.prefetch_only().await.unwrap();
            assert!(!vfs.has_local_payload(8009) && !vfs.has_local_payload(8010));
            assert!(matches!(
                multi.read_into(&mut out).await,
                Err(VfsError::Fetch(crate::fetch::FetchError::NotFound { .. }))
            ));
            let rmw = vfs
                .read_metadata_block_from_slice_graph_async(ino, 0, 8)
                .await;
            assert!(matches!(
                rmw,
                Err(VfsError::Fetch(crate::fetch::FetchError::NotFound { .. }))
            ));
            let full = vfs.read_into(ino, 0, &mut out).await;
            let mut reader = DataReader::new(&vfs, ino, 1, 2, None, None);
            reader.allow_partial_remote_read = true;
            let partial = reader.read_into(&mut out[..2]).await;
            assert!(
                matches!(
                    full,
                    Err(VfsError::Fetch(crate::fetch::FetchError::NotFound { .. }))
                ),
                "{full:?}"
            );
            assert!(
                matches!(
                    partial,
                    Err(VfsError::Fetch(crate::fetch::FetchError::NotFound { .. }))
                ),
                "{partial:?}"
            );
            assert_eq!(
                crate::bridge::classify_vfs_error(&full.unwrap_err()),
                crate::bridge::BridgeVfsErrorKind::DataCorruption
            );
            vfs.local_payload_backend()
                .put(8009, b"data", false)
                .unwrap();
            let block = vfs
                .read_metadata_block_from_slice_graph_async(ino, 0, 8)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(block.as_ref(), b"data\0\0\0\0");
            vfs.local_payload_backend()
                .put(8010, b"more", false)
                .unwrap();
            assert_eq!(multi.read_into(&mut out).await.unwrap(), 8);
            assert_eq!(&out, b"datamore");
        });
    }

    #[test]
    fn committed_reader_rmw_requires_complete_persisted_extent() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _) = make_unstarted_test_vfs(&tmp, "rmw-pending");
        let ino = vfs.create(ROOT_INO, b"pending", 0, 0, 0o644).unwrap().ino;
        vfs.state.local_dirty.pending_payloads.lock().insert(
            (ino, 0),
            PendingPayload {
                data: Bytes::new(),
                dirty: false,
                reserved_object_id: Some(793),
                persisted_len: Some(4),
            },
        );
        vfs.local_payload_backend().put(793, b"ab", false).unwrap();
        assert!(rt.block_on(vfs.read_block_if_exists(ino, 0)).is_err());
        vfs.local_payload_backend()
            .put(793, b"abcd", false)
            .unwrap();
        assert_eq!(
            rt.block_on(vfs.read_block_if_exists(ino, 0))
                .unwrap()
                .unwrap()
                .as_ref(),
            b"abcd"
        );
    }

    #[test]
    fn committed_reader_rejects_incomplete_local_extents() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _) = make_unstarted_test_vfs(&tmp, "short-extent");
        rt.block_on(async {
            vfs.local_payload_backend().put(23, b"ab", false).unwrap();
            let reader = DataReader::new(&vfs, ROOT_INO, 0, 4, None, None);
            for source in [
                ReadSegmentSource::PendingExtent {
                    object_id: 23,
                    block_offset: 0,
                },
                ReadSegmentSource::LocalPayload {
                    object_id: 24,
                    data_offset: 0,
                },
            ] {
                let segments = [ReadSegment {
                    range: read_range(0, 4),
                    source,
                }];
                assert!(
                    reader
                        .assemble_into(&segments, &mut [0xaa; 4])
                        .await
                        .is_err()
                );
            }
        });
    }

    #[test]
    fn committed_reader_distinguishes_unavailable_reference_from_hole() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _) = make_unstarted_test_vfs(&tmp, "missing-reference");
        rt.block_on(async {
            for source in [
                ResolvedSliceSource::Hole,
                ResolvedSliceSource::BaseTombstone,
                ResolvedSliceSource::OverlayTombstone,
                ResolvedSliceSource::Base,
                ResolvedSliceSource::Overlay,
            ] {
                let spans = [ResolvedSliceSpan {
                    chunk_id: ChunkId(0),
                    range: SliceRange::new(0, 4).unwrap(),
                    source,
                    slice_id: None,
                    slice_order: None,
                    payload: None,
                }];
                let mut out = [0xaa; 4];
                let read = DataReader::new(&vfs, ROOT_INO, 0, 4, None, Some(&spans))
                    .read_into(&mut out)
                    .await;
                if matches!(
                    source,
                    ResolvedSliceSource::Base | ResolvedSliceSource::Overlay
                ) {
                    assert_eq!(
                        crate::bridge::classify_vfs_error(&read.unwrap_err()),
                        crate::bridge::BridgeVfsErrorKind::DataCorruption
                    );
                } else {
                    assert_eq!(read.unwrap(), 4);
                    assert_eq!(out, [0; 4]);
                }
            }
        });
    }

    #[test]
    fn committed_reader_checks_entire_mapping_before_clipping() {
        let mut span = ResolvedSliceSpan {
            chunk_id: ChunkId(0),
            range: SliceRange::new(0, 4).unwrap(),
            source: ResolvedSliceSource::Base,
            slice_id: None,
            slice_order: None,
            payload: Some(PayloadRef::new_partial(42, 2)),
        };
        let check = |span: &ResolvedSliceSpan| {
            let mut planner = ReadDataPlanner::new(0, 1).unwrap();
            assert!(
                planner
                    .claim_resolved_metadata_in_place(std::slice::from_ref(span))
                    .is_err()
            );
            assert!(!DataReader::resolved_slices_match_pending_extent(
                4,
                0,
                42,
                std::slice::from_ref(span),
                read_range(0, 1)
            ));
        };
        check(&span);
        span.range.end = DEFAULT_CHUNK_SIZE + 1;
        span.payload = Some(PayloadRef::new_partial(42, span.range.end));
        check(&span);
        span.range.end = 4;
        span.payload = Some(PayloadRef {
            offset: u32::MAX - 2,
            ..PayloadRef::new_partial(42, 4)
        });
        check(&span);
        span.payload = Some(PayloadRef::new_partial(42, 4));
        span.chunk_id = ChunkId(u64::MAX / u64::from(DEFAULT_CHUNK_SIZE) + 1);
        check(&span);
        span.chunk_id = ChunkId(u64::MAX / u64::from(DEFAULT_CHUNK_SIZE));
        span.range = SliceRange::new(DEFAULT_CHUNK_SIZE - 4, DEFAULT_CHUNK_SIZE).unwrap();
        check(&span);
        span.range = SliceRange::new(DEFAULT_CHUNK_SIZE - 5, DEFAULT_CHUNK_SIZE - 1).unwrap();
        assert_eq!(super::validated_mapping(&span).unwrap().0.end(), u64::MAX);
    }

    #[test]
    fn committed_reader_rejects_unrepresentable_ranges_and_short_buffers() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _) = make_unstarted_test_vfs(&tmp, "read-range");
        rt.block_on(async {
            let mut out = [0xaa; 4];
            let span = ResolvedSliceSpan {
                chunk_id: ChunkId(0),
                range: SliceRange::new(0, 4).unwrap(),
                source: ResolvedSliceSource::Base,
                slice_id: None,
                slice_order: None,
                payload: Some(PayloadRef {
                    offset: u32::MAX,
                    ..PayloadRef::new_partial(42, 4)
                }),
            };
            let spans = [span];
            let reader = DataReader::new(&vfs, ROOT_INO, 1, 4, None, Some(&spans));
            assert!(reader.read_into(&mut out).await.is_err());
            let short = DataReader::new(&vfs, ROOT_INO, 0, 5, None, Some(&[]));
            assert!(short.read_into(&mut out).await.is_err());
            assert!(ReadDataPlanner::new(u64::MAX, 1).is_none());
            assert!(ReadDataPlanner::new(u64::MAX - 1, 1).is_some());
            let invalid = [ReadSegment {
                range: read_range(1, 6),
                source: ReadSegmentSource::Zero,
            }];
            assert!(reader.assemble_into(&invalid, &mut out).await.is_err());
        });
    }

    #[test]
    fn cold_committed_read_fetches_only_requested_range_without_caching_payload() {
        use opendal::{Operator, services::Memory};
        use studiofs_data::object::{create_object_buffer, format_object_fragment_key};
        use studiofs_data::store::DataStore;

        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, mut vfs, meta) = make_unstarted_test_vfs(&tmp, "cold-partial-committed-read");
        let config = VfsConfig::default();
        let data_config = studiofs_data::store::DataStoreConfig::from(&test_format_info(
            "cold-partial-committed-read",
        ));
        let raw = Operator::new(Memory::default()).unwrap();
        let data_store = Arc::new(
            DataStore::with_operator_for_test(&data_config, raw.clone())
                .expect("construct encrypted test store"),
        );
        let scheduler = Arc::new(crate::fetch::FetchScheduler::new(
            data_store.clone(),
            vfs.cached_store.clone(),
            crate::aimd::AimdConfig::fetch_default(),
            0,
            Arc::new(crate::qos::QosController::from_config(&config)),
            crate::qos::TransitMemoryBudget::new(64 * 1024 * 1024),
            &config,
        ));
        Arc::get_mut(&mut vfs)
            .expect("unstarted test VFS should be uniquely owned")
            .fetch_scheduler = scheduler.clone();

        let _guard = rt.enter();
        rt.block_on(async {
            let object_id = 8_007;
            let payload_offset = 2 * 1024 * 1024 + 123_u32;
            let read_len = 37_usize;
            let payload: Vec<u8> = (0..DEFAULT_BLOCK_SIZE)
                .map(|index| (index % 251) as u8)
                .collect();
            let key = format_object_fragment_key(
                &format!("{}/objects", data_config.volume_name),
                object_id,
                0,
            );
            data_store
                .put_by_key(
                    &key,
                    create_object_buffer(bytes::Bytes::from(payload.clone())).unwrap(),
                )
                .await
                .expect("write encrypted test payload");

            let second_object_id = object_id + 1;
            let second_payload = Bytes::from(vec![0xAB; 4096]);
            let second_key = format_object_fragment_key(
                &format!("{}/objects", data_config.volume_name),
                second_object_id,
                0,
            );
            data_store
                .put_by_key(
                    &second_key,
                    create_object_buffer(second_payload.clone()).unwrap(),
                )
                .await
                .unwrap();

            let ino = vfs
                .create(ROOT_INO, b"cold-range.bin", 1000, 1000, 0o644)
                .expect("create committed test file")
                .ino;
            let mut attr = meta.get_attr(ino).unwrap();
            attr.size = payload.len() as u64;
            attr.committed_size = attr.size;
            attr.upload_state = MetaUploadState::Ready;
            meta.set_attr(&attr).unwrap();
            meta.stage_payload_slice(
                ino,
                0,
                &PayloadRef::new_partial(object_id, payload.len() as u32),
            )
            .expect("publish test payload reference");
            attr.size += second_payload.len() as u64;
            attr.committed_size = attr.size;
            meta.set_attr(&attr).unwrap();
            meta.stage_payload_slice(
                ino,
                1,
                &PayloadRef::new_partial(second_object_id, second_payload.len() as u32),
            )
            .unwrap();
            vfs.state.namespace.attr_read_cache.lock().remove(ino);

            // A far prior read on the same stream (block 1) gives the measured
            // block-0 read history, so it lands as a confirmed backward seek.
            let seed = vfs
                .read(ino, u64::from(DEFAULT_BLOCK_SIZE), 16)
                .await
                .expect("seed read of the far block should succeed");
            assert_eq!(seed.as_ref(), &second_payload[..16]);
            let fetches_before = scheduler.metrics.s3_fetches.load(AtomicOrdering::Relaxed);
            let encrypted_before = scheduler
                .metrics
                .encrypted_bytes_read
                .load(AtomicOrdering::Relaxed);

            let out = vfs
                .read(ino, u64::from(payload_offset), read_len as u32)
                .await
                .expect("cold committed range should be read successfully");

            let expected_start = payload_offset as usize;
            assert_eq!(
                out.as_ref(),
                &payload[expected_start..expected_start + read_len]
            );
            assert!(
                vfs.cached_store.get(object_id).is_none(),
                "a partial response must not be admitted as a complete cached object"
            );
            assert_eq!(
                scheduler.metrics.s3_fetches.load(AtomicOrdering::Relaxed) - fetches_before,
                1,
                "the measured cold read should issue one remote fragment request"
            );
            let measured_encrypted = scheduler
                .metrics
                .encrypted_bytes_read
                .load(AtomicOrdering::Relaxed)
                - encrypted_before;
            assert!(
                measured_encrypted < raw.stat(&key).await.unwrap().content_length(),
                "the actual VFS read must select frame-bounded remote transfer"
            );

            vfs.state.namespace.attr_read_cache.lock().remove(ino);
            let across_blocks = vfs
                .read(ino, u64::from(DEFAULT_BLOCK_SIZE) - 32, 64)
                .await
                .unwrap();
            assert_eq!(&across_blocks[..32], &payload[payload.len() - 32..]);
            assert_eq!(&across_blocks[32..], &second_payload[..32]);
            assert_eq!(
                vfs.cached_store.get(object_id).unwrap().as_ref(),
                payload.as_slice(),
                "even a small multi-block request keeps complete fetch and cache population"
            );
            assert_eq!(
                vfs.cached_store.get(second_object_id).unwrap(),
                second_payload
            );

            // A separate packed object maps overlapping offsets into two
            // file blocks. Only successful handle reads consume the prefetch.
            let packed = object_id + 2;
            let key = format_object_fragment_key(
                &format!("{}/objects", data_config.volume_name),
                packed,
                0,
            );
            data_store
                .put_by_key(
                    &key,
                    create_object_buffer(Bytes::copy_from_slice(&payload[..64])).unwrap(),
                )
                .await
                .unwrap();
            let ino = vfs
                .create(ROOT_INO, b"packed.bin", 1000, 1000, 0o644)
                .unwrap()
                .ino;
            let mut attr = meta.get_attr(ino).unwrap();
            let block = u64::from(DEFAULT_BLOCK_SIZE);
            attr.size = block + 12;
            attr.committed_size = attr.size;
            attr.upload_state = MetaUploadState::Ready;
            meta.set_attr(&attr).unwrap();
            for (index, offset) in [(0, 8), (1, 12)] {
                let mut part = PayloadRef::new_partial(packed, 12);
                part.offset = offset;
                meta.stage_payload_slice(ino, index, &part).unwrap();
            }
            vfs.state.namespace.attr_read_cache.lock().remove(ino);
            let fh = vfs
                .open_file(ino, crate::vfs::OpenFlags::RDONLY, false)
                .unwrap();
            DataReader::new(&vfs, ino, 0, block + 12, None, None)
                .prefetch_only()
                .await
                .unwrap();
            let stats = || vfs.runtime_stats_snapshot().cache.counters;
            assert_eq!(stats()["prefetch_loaded_bytes"].value, 64);
            assert_eq!(stats()["prefetch_unique_bytes"].value, 0);
            for (offset, start, n) in [
                (block + 2, 14, 6),
                (3, 11, 6),
                (block + 2, 14, 6),
                (block + 10, 22, 2),
            ] {
                let mut buf = [0; 6];
                assert_eq!(
                    vfs.read_into_fh(fh, ino, offset, &mut buf).await.unwrap() as usize,
                    n
                );
                assert_eq!(&buf[..n], &payload[start..start + n]);
            }
            assert_eq!(stats()["prefetch_unique_bytes"].value, 11);
            assert_eq!(stats()["prefetch_repeat_bytes"].value, 9);
            vfs.release_fh(fh).await.unwrap();

            // Exercise the real RAM producer with a cold object. Its secondary
            // hint and remote attempt must leave demand counters unchanged.
            let cold = packed + 1;
            let key = format_object_fragment_key(
                &format!("{}/objects", data_config.volume_name),
                cold,
                0,
            );
            data_store
                .put_by_key(&key, create_object_buffer(second_payload.clone()).unwrap())
                .await
                .unwrap();
            let ino = vfs
                .create(ROOT_INO, b"ram.bin", 1000, 1000, 0o644)
                .unwrap()
                .ino;
            let mut attr = meta.get_attr(ino).unwrap();
            attr.size = second_payload.len() as u64;
            attr.committed_size = attr.size;
            attr.upload_state = MetaUploadState::Ready;
            meta.set_attr(&attr).unwrap();
            meta.stage_payload_slice(
                ino,
                0,
                &PayloadRef::new_partial(cold, second_payload.len() as u32),
            )
            .unwrap();
            vfs.state.namespace.attr_read_cache.lock().remove(ino);
            let before = vfs.runtime_stats_snapshot();
            assert_eq!(vfs.test_read_ram_chunk(ino).await, second_payload);
            let after = vfs.runtime_stats_snapshot();
            for (opening, closing, name, delta) in [
                (&before.object_io, &after.object_io, "ram_fill_attempts", 1),
                (
                    &before.object_io,
                    &after.object_io,
                    "foreground_attempts",
                    0,
                ),
                (&before.vfs_read, &after.vfs_read, "ram_hint_attempts", 1),
                (&before.vfs_read, &after.vfs_read, "demand_hint_attempts", 0),
                (&before.vfs_read, &after.vfs_read, "demand_calls", 0),
            ] {
                assert_eq!(
                    closing.counters[name].value,
                    opening.counters[name].value + delta,
                    "{name}"
                );
            }
        });
    }

    #[test]
    fn contiguous_small_cold_reads_fetch_complete_block_once() {
        use opendal::{Operator, services::Memory};
        use studiofs_data::object::{create_object_buffer, format_object_fragment_key};
        use studiofs_data::store::DataStore;

        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, mut vfs, meta) = make_unstarted_test_vfs(&tmp, "cold-contiguous-small-reads");
        let config = VfsConfig::default();
        let data_config = studiofs_data::store::DataStoreConfig::from(&test_format_info(
            "cold-contiguous-small-reads",
        ));
        let raw = Operator::new(Memory::default()).unwrap();
        let data_store = Arc::new(
            DataStore::with_operator_for_test(&data_config, raw.clone())
                .expect("construct encrypted test store"),
        );
        let scheduler = Arc::new(crate::fetch::FetchScheduler::new(
            data_store.clone(),
            vfs.cached_store.clone(),
            crate::aimd::AimdConfig::fetch_default(),
            0,
            Arc::new(crate::qos::QosController::from_config(&config)),
            crate::qos::TransitMemoryBudget::new(64 * 1024 * 1024),
            &config,
        ));
        Arc::get_mut(&mut vfs)
            .expect("unstarted test VFS should be uniquely owned")
            .fetch_scheduler = scheduler.clone();

        let _guard = rt.enter();
        rt.block_on(async {
            let object_id = 8_011;
            let read_len = 128 * 1024_usize;
            let payload: Vec<u8> = (0..DEFAULT_BLOCK_SIZE)
                .map(|index| (index % 251) as u8)
                .collect();
            let key = format_object_fragment_key(
                &format!("{}/objects", data_config.volume_name),
                object_id,
                0,
            );
            data_store
                .put_by_key(
                    &key,
                    create_object_buffer(bytes::Bytes::from(payload.clone())).unwrap(),
                )
                .await
                .expect("write encrypted test payload");

            let ino = vfs
                .create(ROOT_INO, b"cold-contiguous.bin", 1000, 1000, 0o644)
                .expect("create committed test file")
                .ino;
            let mut attr = meta.get_attr(ino).unwrap();
            attr.size = payload.len() as u64;
            attr.committed_size = attr.size;
            attr.upload_state = MetaUploadState::Ready;
            meta.set_attr(&attr).unwrap();
            meta.stage_payload_slice(
                ino,
                0,
                &PayloadRef::new_partial(object_id, payload.len() as u32),
            )
            .expect("publish test payload reference");
            vfs.state.namespace.attr_read_cache.lock().remove(ino);

            let first = vfs
                .read(ino, 0, read_len as u32)
                .await
                .expect("first contiguous cold read should succeed");
            let second = vfs
                .read(ino, read_len as u64, read_len as u32)
                .await
                .expect("second contiguous cold read should succeed");

            assert_eq!(first.as_ref(), &payload[..read_len]);
            assert_eq!(second.as_ref(), &payload[read_len..2 * read_len]);
            assert_eq!(
                scheduler.metrics.s3_fetches.load(AtomicOrdering::Relaxed),
                1,
                "two contiguous small cold reads should share one complete block fetch"
            );
            assert_eq!(
                vfs.cached_store.get(object_id).unwrap().as_ref(),
                payload.as_slice(),
                "a sequential-looking cold read must admit the complete block into the cache"
            );
        });
    }

    #[test]
    fn semantic_invalidation_rejects_inflight_attribute_observation() {
        use studiofs_meta::coherence::{InvalidationBatch, InvalidationIntent};
        let tmp = studiofs_test_support::workspace_target_tempdir("semantic-");
        let (rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "attr-observation");
        let _guard = rt.enter();
        for intent in [
            InvalidationIntent::Attributes { ino: ROOT_INO },
            InvalidationIntent::Reset,
        ] {
            vfs.state.namespace.attr_read_cache.lock().remove(ROOT_INO);
            let resolver = ReadMetadataResolver::new(&vfs, ROOT_INO);
            let attr = meta
                .get_attr(ROOT_INO)
                .expect("read attributes before retirement");
            vfs.apply_semantic_invalidation_batch(InvalidationBatch {
                generation: 1,
                intents: vec![intent],
            });
            resolver.cache_attr(&attr);
            assert!(
                !vfs.state
                    .namespace
                    .attr_read_cache
                    .lock()
                    .contains(ROOT_INO)
            );
            let current = ReadMetadataResolver::new(&vfs, ROOT_INO);
            current.cache_attr(&attr);
            assert!(
                vfs.state
                    .namespace
                    .attr_read_cache
                    .lock()
                    .contains(ROOT_INO)
            );
        }
    }

    #[test]
    fn targeted_attribute_invalidation_keeps_unrelated_observation_admissible() {
        use studiofs_meta::coherence::{InvalidationBatch, InvalidationIntent};
        let tmp = studiofs_test_support::workspace_target_tempdir("semantic-");
        let (rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "attr-observation-per-inode");
        let _guard = rt.enter();
        let first = vfs
            .create(ROOT_INO, b"first", 0, 0, 0o644)
            .expect("create first");
        let second = vfs
            .create(ROOT_INO, b"second", 0, 0, 0o644)
            .expect("create second");
        vfs.state.namespace.attr_read_cache.lock().remove(first.ino);
        vfs.state
            .namespace
            .attr_read_cache
            .lock()
            .remove(second.ino);
        let first_resolver = ReadMetadataResolver::new(&vfs, first.ino);
        let second_resolver = ReadMetadataResolver::new(&vfs, second.ino);
        let first_attr = meta.get_attr(first.ino).expect("read first attr");
        let second_attr = meta.get_attr(second.ino).expect("read second attr");

        vfs.apply_semantic_invalidation_batch(InvalidationBatch {
            generation: 1,
            intents: vec![InvalidationIntent::Attributes { ino: first.ino }],
        });
        first_resolver.cache_attr(&first_attr);
        second_resolver.cache_attr(&second_attr);

        let cache = vfs.state.namespace.attr_read_cache.lock();
        assert!(!cache.contains(first.ino));
        assert!(cache.contains(second.ino));
    }

    #[test]
    fn attr_observation_tokens_remain_bounded_by_cache_capacity() {
        let mut cache = AttrReadCache::new(2, 1024);
        cache.remove(1);
        cache.remove(2);
        cache.remove(3);

        assert!(cache.inode_observation_generations.len() <= 2);
        assert_eq!(cache.observation_generation, 1);
    }

    #[test]
    fn superseded_refresh_does_not_cross_concurrent_attr_invalidation() {
        let tmp = studiofs_test_support::workspace_target_tempdir("semantic-");
        let (rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "attr-observation-race");
        let _guard = rt.enter();
        let file = vfs
            .create(ROOT_INO, b"attr-race", 0, 0, 0o644)
            .expect("create file");
        let resolver = ReadMetadataResolver::new(&vfs, file.ino);
        let attr = meta.get_attr(file.ino).expect("read attr");

        vfs.invalidate_attr_read_cache([file.ino]);
        assert!(
            vfs.clear_superseded_local_regular_file_state(
                file.ino,
                attr.committed_content_epoch,
                false,
                Some(resolver.attr_observation),
            )
            .is_none(),
            "a concurrent invalidation must reject the old resolver observation"
        );
        resolver.cache_attr(&attr);
        assert!(
            !vfs.state
                .namespace
                .attr_read_cache
                .lock()
                .contains(file.ino),
            "the stale resolver must not repopulate the invalidated attr cache"
        );
    }

    use super::super::local_dirty::PendingPayload;
    use super::super::*;
    use super::{
        DataReader, MetadataRefreshDecision, ReadClaimBuffers, ReadDataPlanner,
        ReadMetadataResolver, ReadRange, ReadRangeList, ReadSegment, ReadSegmentSource,
        RemoteFetchMode,
    };
    use bytes::Bytes;
    use std::any::Any;
    use std::sync::Arc;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering as AtomicOrdering};
    use std::time::Instant;
    use studiofs_cache::local::{
        LocalPayloadBackend, LocalPayloadBackendError, LocalPayloadLifecycleState,
        LocalPayloadObjectStats, LocalPayloadStorageStats,
    };
    use studiofs_meta::schema::{
        CURRENT_FORMAT_VERSION, ChunkId, DEFAULT_BLOCK_SIZE, FormatInfo, MetadataConfig,
        PayloadRefState, ROOT_INO, ResolvedSliceSource, ResolvedSliceSpan, SliceId, SliceOrder,
        SliceRange, SliceRecord,
    };
    use studiofs_meta::types::BlockFlags as MetaBlockFlags;
    use studiofs_meta::{MetaFormat, MetaInodes, MetaPayloadObjects, RedbMetaEngine};
    use tempfile::TempDir;
    use tokio::runtime::Runtime;

    fn read_range(start: u64, end: u64) -> ReadRange {
        ReadRange::new(start, end).expect("test range is non-empty")
    }

    #[derive(Default)]
    struct RecordingReadPathKernelInvalidator {
        inodes: Mutex<Vec<Ino>>,
    }

    impl RecordingReadPathKernelInvalidator {
        fn snapshot(&self) -> Vec<Ino> {
            self.inodes.lock().expect("invalidator lock").clone()
        }
    }

    impl KernelInvalidator for RecordingReadPathKernelInvalidator {
        fn inval_inode(&self, ino: Ino) {
            self.inodes.lock().expect("invalidator lock").push(ino);
        }
    }

    trait FileGraphMetaFixture {
        fn stage_payload_slice(
            &self,
            ino: Ino,
            block_index: u32,
            payload: &PayloadRef,
        ) -> MetaResult<Option<PayloadRef>>;
    }

    fn fixture_payload_slices(
        block_index: u32,
        payload: &PayloadRef,
    ) -> MetaResult<Vec<(ChunkId, Vec<SliceRecord>)>> {
        let block_start = u64::from(block_index)
            .checked_mul(u64::from(DEFAULT_BLOCK_SIZE))
            .ok_or_else(|| MetaError::Storage("fixture block offset overflow".to_string()))?;
        let data_end = block_start
            .checked_add(u64::from(payload.length))
            .ok_or_else(|| MetaError::Storage("fixture data range overflow".to_string()))?;
        let mut chunks = std::collections::BTreeMap::<ChunkId, Vec<SliceRecord>>::new();
        let mut cursor = block_start;
        while cursor < data_end {
            let chunk_id = chunk_id_from_offset(cursor, DEFAULT_CHUNK_SIZE);
            let chunk_start = chunk_start_offset(chunk_id, DEFAULT_CHUNK_SIZE);
            let piece_end = data_end.min(chunk_start.saturating_add(DEFAULT_CHUNK_SIZE as u64));
            let range = SliceRange::new(
                (cursor - chunk_start) as u32,
                (piece_end - chunk_start) as u32,
            )
            .ok_or_else(|| MetaError::Storage("fixture invalid slice range".to_string()))?;
            let delta = u32::try_from(cursor.saturating_sub(block_start))
                .map_err(|_| MetaError::Storage("fixture slice delta overflow".to_string()))?;
            let mut slice = SliceRecord::new(
                SliceId(0),
                SliceOrder(0),
                range,
                PayloadRef {
                    object_id: payload.object_id,
                    offset: payload.offset.saturating_add(delta),
                    length: u32::try_from(piece_end.saturating_sub(cursor)).map_err(|_| {
                        MetaError::Storage("fixture slice length overflow".to_string())
                    })?,
                    flags: payload.flags,
                },
            );
            slice.payload_state = PayloadRefState::Published;
            chunks.entry(chunk_id).or_default().push(slice);
            cursor = piece_end;
        }
        Ok(chunks.into_iter().collect())
    }

    impl FileGraphMetaFixture for Arc<RedbMetaEngine> {
        fn stage_payload_slice(
            &self,
            ino: Ino,
            block_index: u32,
            payload: &PayloadRef,
        ) -> MetaResult<Option<PayloadRef>> {
            self.flush_regular_file_overlay_slices(
                ino,
                fixture_payload_slices(block_index, payload)?.as_slice(),
            )?;
            self.publish_regular_file_overlay_to_base_if_matches(
                ino,
                self.get_attr(ino)?.content_epoch,
            )?;
            Ok(None)
        }
    }

    /// Holds a backend call until released, so a test can observe a stalled filter open.
    #[derive(Default)]
    pub(in crate::vfs) struct IoGate {
        state: Mutex<IoGateState>,
        changed: std::sync::Condvar,
    }

    #[derive(Default)]
    struct IoGateState {
        held: bool,
        entered: usize,
    }

    impl IoGate {
        pub(in crate::vfs) fn hold(&self) {
            self.state.lock().expect("gate").held = true;
        }

        pub(in crate::vfs) fn release(&self) {
            self.state.lock().expect("gate").held = false;
            self.changed.notify_all();
        }

        pub(in crate::vfs) fn wait_entered(&self, expected: usize) {
            let (state, timeout) = self
                .changed
                .wait_timeout_while(
                    self.state.lock().expect("gate"),
                    std::time::Duration::from_secs(30),
                    |state| state.entered < expected,
                )
                .expect("gate");
            assert!(
                !timeout.timed_out(),
                "gate saw {} of {expected} calls",
                state.entered
            );
        }

        fn entered(&self) -> usize {
            self.state.lock().expect("gate").entered
        }

        fn pass(&self) {
            let mut state = self.state.lock().expect("gate");
            state.entered += 1;
            self.changed.notify_all();
            // Bounded so a failing assertion cannot hang the runtime's shutdown.
            let _state = self
                .changed
                .wait_timeout_while(state, std::time::Duration::from_secs(30), |state| {
                    state.held
                })
                .expect("gate");
        }
    }

    /// Replaces the backend of an unstarted test VFS with a gated one.
    pub(in crate::vfs) fn install_counting_backend(
        vfs: &mut Arc<StudioVfs>,
    ) -> Arc<CountingLocalPayloadBackend> {
        let backend = Arc::new(CountingLocalPayloadBackend::new(
            vfs.local_payload_backend.clone(),
        ));
        Arc::get_mut(vfs)
            .expect("unstarted test VFS should be uniquely owned")
            .local_payload_backend = backend.clone();
        backend
    }

    use studiofs_cache::local::CorruptEvictionOutcome;

    pub(in crate::vfs) struct CountingLocalPayloadBackend {
        pub(in crate::vfs) get_gate: IoGate,
        pub(in crate::vfs) contains_gate: IoGate,
        read_into_gate: IoGate,
        inner: Arc<dyn LocalPayloadBackend>,
        get_calls: AtomicU64,
        read_into_calls: AtomicU64,
        advise_will_need_calls: AtomicU64,
        remove_calls: AtomicU64,
        remove_batch_calls: AtomicU64,
        fail_next_remove_batch: AtomicBool,
        force_short_read: AtomicBool,
        short_checks: std::sync::Mutex<Vec<(u64, u64, CorruptEvictionOutcome)>>,
        read_threads: std::sync::Mutex<std::collections::HashSet<std::thread::ThreadId>>,
    }

    impl CountingLocalPayloadBackend {
        fn new(inner: Arc<dyn LocalPayloadBackend>) -> Self {
            Self {
                get_gate: IoGate::default(),
                contains_gate: IoGate::default(),
                read_into_gate: IoGate::default(),
                inner,
                get_calls: AtomicU64::new(0),
                read_into_calls: AtomicU64::new(0),
                advise_will_need_calls: AtomicU64::new(0),
                remove_calls: AtomicU64::new(0),
                remove_batch_calls: AtomicU64::new(0),
                fail_next_remove_batch: AtomicBool::new(false),
                force_short_read: AtomicBool::new(false),
                short_checks: Default::default(),
                read_threads: std::sync::Mutex::new(std::collections::HashSet::new()),
            }
        }

        pub(in crate::vfs) fn remove_calls(&self) -> u64 {
            self.remove_calls.load(AtomicOrdering::Relaxed)
        }

        pub(in crate::vfs) fn remove_batch_calls(&self) -> u64 {
            self.remove_batch_calls.load(AtomicOrdering::Relaxed)
        }

        /// Fails the next batch before it touches the backend, leaving every object present.
        pub(in crate::vfs) fn fail_next_remove_batch(&self) {
            self.fail_next_remove_batch
                .store(true, AtomicOrdering::Relaxed);
        }

        fn read_thread_count(&self) -> usize {
            self.read_threads.lock().expect("read thread set").len()
        }

        fn reset_counters(&self) {
            self.get_calls.store(0, AtomicOrdering::Relaxed);
            self.read_into_calls.store(0, AtomicOrdering::Relaxed);
            self.advise_will_need_calls
                .store(0, AtomicOrdering::Relaxed);
        }

        fn get_calls(&self) -> u64 {
            self.get_calls.load(AtomicOrdering::Relaxed)
        }

        fn read_into_calls(&self) -> u64 {
            self.read_into_calls.load(AtomicOrdering::Relaxed)
        }

        fn advise_will_need_calls(&self) -> u64 {
            self.advise_will_need_calls.load(AtomicOrdering::Relaxed)
        }

        fn set_force_short_read(&self, force: bool) {
            self.force_short_read.store(force, AtomicOrdering::Relaxed);
        }
    }

    impl LocalPayloadBackend for CountingLocalPayloadBackend {
        fn as_any(&self) -> &dyn Any {
            self
        }

        fn evict_truncated_download(
            &self,
            id: u64,
            required_len: u64,
        ) -> Result<CorruptEvictionOutcome, studiofs_cache::local::LocalPayloadBackendError>
        {
            let outcome = self.inner.evict_truncated_download(id, required_len)?;
            self.short_checks
                .lock()
                .unwrap()
                .push((id, required_len, outcome));
            Ok(outcome)
        }

        fn get(&self, object_id: u64) -> Option<Bytes> {
            self.get_gate.pass();
            self.get_calls.fetch_add(1, AtomicOrdering::Relaxed);
            self.inner.get(object_id)
        }

        fn read_into(&self, object_id: u64, data_offset: usize, out: &mut [u8]) -> Option<usize> {
            self.read_into_gate.pass();
            self.read_into_calls.fetch_add(1, AtomicOrdering::Relaxed);
            self.read_threads
                .lock()
                .expect("read thread set")
                .insert(std::thread::current().id());
            let read = self.inner.read_into(object_id, data_offset, out);
            if self.force_short_read.load(AtomicOrdering::Relaxed) {
                read.map(|read| read.min(1))
            } else {
                read
            }
        }

        fn get_for_upload(&self, object_id: u64) -> Option<Bytes> {
            self.inner.get_for_upload(object_id)
        }

        fn contains(&self, object_id: u64) -> bool {
            self.contains_gate.pass();
            self.inner.contains(object_id)
        }

        fn advise_will_need(&self, object_id: u64) {
            self.advise_will_need_calls
                .fetch_add(1, AtomicOrdering::Relaxed);
            self.inner.advise_will_need(object_id);
        }

        fn put(
            &self,
            object_id: u64,
            data: &[u8],
            evictable: bool,
        ) -> Result<(), LocalPayloadBackendError> {
            self.inner.put(object_id, data, evictable)
        }

        fn sync_data(&self) -> Result<(), LocalPayloadBackendError> {
            self.inner.sync_data()
        }

        fn run_pressure_maintenance(&self) -> Result<(), LocalPayloadBackendError> {
            self.inner.run_pressure_maintenance()
        }

        fn mark_uploading(
            &self,
            object_id: u64,
        ) -> Result<(), studiofs_cache::local::LocalPayloadBackendError> {
            self.inner.mark_uploading(object_id)
        }

        fn mark_upload_failed(
            &self,
            object_id: u64,
        ) -> Result<(), studiofs_cache::local::LocalPayloadBackendError> {
            self.inner.mark_upload_failed(object_id)
        }

        fn mark_uploaded(
            &self,
            object_id: u64,
        ) -> Result<(), studiofs_cache::local::LocalPayloadBackendError> {
            self.inner.mark_uploaded(object_id)
        }

        fn pin(&self, object_id: u64) {
            self.inner.pin(object_id);
        }

        fn unpin(&self, object_id: u64) {
            self.inner.unpin(object_id);
        }

        fn pin_batch(&self, object_ids: &[u64]) {
            self.inner.pin_batch(object_ids);
        }

        fn unpin_batch(&self, object_ids: &[u64]) {
            self.inner.unpin_batch(object_ids);
        }

        fn remove(
            &self,
            object_id: u64,
        ) -> Result<(), studiofs_cache::local::LocalPayloadBackendError> {
            self.remove_calls.fetch_add(1, AtomicOrdering::Relaxed);
            self.inner.remove(object_id)
        }

        fn remove_batch(
            &self,
            object_ids: &[u64],
        ) -> Result<(), studiofs_cache::local::LocalPayloadBackendError> {
            self.remove_batch_calls
                .fetch_add(1, AtomicOrdering::Relaxed);
            if self
                .fail_next_remove_batch
                .swap(false, AtomicOrdering::Relaxed)
            {
                return Err(std::io::Error::other("injected batch removal failure").into());
            }
            self.inner.remove_batch(object_ids)
        }

        fn dirty_object_ids(&self) -> Vec<u64> {
            self.inner.dirty_object_ids()
        }

        fn lifecycle_state(&self, object_id: u64) -> LocalPayloadLifecycleState {
            self.inner.lifecycle_state(object_id)
        }

        fn is_evictable(&self, object_id: u64) -> bool {
            self.inner.is_evictable(object_id)
        }

        fn try_storage_stats(&self) -> Option<LocalPayloadStorageStats> {
            self.inner.try_storage_stats()
        }

        fn object_stats(&self, object_id: u64) -> Option<LocalPayloadObjectStats> {
            self.inner.object_stats(object_id)
        }

        fn object_ids(&self) -> Vec<u64> {
            self.inner.object_ids()
        }
    }

    fn test_format_info(volume_suffix: &str) -> FormatInfo {
        let volume_name = format!("read-path-{volume_suffix}-{}", std::process::id());
        FormatInfo {
            format_version: CURRENT_FORMAT_VERSION,
            name: volume_name.clone(),
            uuid: format!("read-path-uuid-{volume_suffix}"),
            endpoint: "http://127.0.0.1:9000".into(),
            bucket: "studiofs-test".into(),
            access_key: "test".into(),
            secret_key: "test".into(),
            region: "us-east-1".into(),
            data_prefix: format!("{volume_name}/objects/"),
            metadata: MetadataConfig::default(),
            encryption: studiofs_meta::EncryptionConfig::new(
                [0xA5; studiofs_meta::ENCRYPTION_KEY_LENGTH],
            ),
            block_size: 4 * 1024 * 1024,
        }
    }

    fn make_unstarted_test_vfs(
        tmp: &TempDir,
        volume_suffix: &str,
    ) -> (Arc<Runtime>, Arc<StudioVfs>, Arc<RedbMetaEngine>) {
        let db_path = tmp.path().join("meta.redb");
        let meta = Arc::new(RedbMetaEngine::open(&db_path).expect("open RedbMetaEngine"));
        meta.init_root(0, 0).expect("init root");

        let format_info = test_format_info(volume_suffix);
        meta.set_format_info(&format_info).expect("set format info");
        let data_config = DataStoreConfig::from(&format_info);

        let cache_dir = tmp.path().join("cache");
        let rt = Arc::new(Runtime::new().expect("runtime"));
        let _guard = rt.enter();
        let vfs = StudioVfs::new(
            meta.clone(),
            &data_config,
            cache_dir.to_str().expect("cache dir str"),
            64 * 1024 * 1024,
            32 * 1024 * 1024,
            VfsConfig::default()
                .try_into()
                .expect("default VFS config should validate"),
        )
        .expect("create vfs");
        (rt, vfs, meta)
    }

    fn make_test_vfs(
        tmp: &TempDir,
        volume_suffix: &str,
    ) -> (Arc<Runtime>, Arc<StudioVfs>, Arc<RedbMetaEngine>) {
        let (rt, vfs, meta) = make_unstarted_test_vfs(tmp, volume_suffix);
        let _guard = rt.enter();
        vfs.start().expect("start vfs background workers");
        (rt, vfs, meta)
    }

    #[test]
    fn committed_read_uses_upload_stage_when_local_payload_is_unavailable() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "read-upload-stage-fallback");
        let _guard = rt.enter();
        rt.block_on(async {
            let object_id = 8_001;
            let data = Bytes::from_static(b"read from upload stage");
            vfs.local_payload_backend()
                .put(object_id, data.as_ref(), false)
                .expect("persist local payload");
            vfs.cached_store()
                .link_upload_stage_batch(&[object_id])
                .expect("link payload into upload stage");
            vfs.payload_store_remove_async(object_id)
                .await
                .expect("evict primary local payload");

            assert!(
                !vfs.local_payload_backend().contains(object_id),
                "setup must force the committed-read local miss"
            );
            assert!(
                vfs.cached_store().has_staged_upload(object_id),
                "setup must retain the upload-stage copy"
            );

            let payload = PayloadRef {
                object_id,
                offset: 0,
                length: u32::try_from(data.len()).expect("payload length fits u32"),
                flags: MetaBlockFlags::empty(),
            };
            let mut out = vec![0; data.len()];

            DataReader::new(&vfs, ROOT_INO, 0, out.len() as u64, None, None)
                .assemble_committed_payload_into(&payload, 0, &mut out)
                .await
                .expect("committed read should resolve the staged payload");

            assert_eq!(out, data);
        });
    }

    #[test]
    fn prefetch_treats_staged_payload_as_local_after_primary_eviction() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "prefetch-upload-stage-local");
        let _guard = rt.enter();
        rt.block_on(async {
            let object_id = 8_002;
            let data = Bytes::from_static(b"prefetch should stay local");
            vfs.local_payload_backend()
                .put(object_id, data.as_ref(), false)
                .expect("persist local payload");
            vfs.cached_store()
                .link_upload_stage_batch(&[object_id])
                .expect("link payload into upload stage");
            vfs.payload_store_remove_async(object_id)
                .await
                .expect("evict primary local payload");

            assert!(
                vfs.has_local_payload(object_id),
                "prefetch must recognize the durable upload-stage copy after cache eviction"
            );

            let payload = PayloadRef {
                object_id,
                offset: 0,
                length: u32::try_from(data.len()).expect("payload length fits u32"),
                flags: MetaBlockFlags::empty(),
            };
            let segment = ReadSegment {
                range: read_range(0, data.len() as u64),
                source: ReadSegmentSource::Base { payload },
            };
            let s3_gets_before = vfs
                .fetch_scheduler
                .metrics
                .s3_get_calls
                .load(AtomicOrdering::Relaxed);
            DataReader::fetch_remote_blocks(&vfs, &[segment], RemoteFetchMode::BestEffortPrefetch)
                .await
                .expect("staged prefetch should not fail");
            assert_eq!(
                vfs.fetch_scheduler
                    .metrics
                    .s3_get_calls
                    .load(AtomicOrdering::Relaxed),
                s3_gets_before,
                "prefetch must not query S3 for a payload that remains in the upload stage"
            );
        });
    }

    #[test]
    fn pending_extent_read_uses_upload_stage_after_primary_eviction() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "read-pending-upload-stage");
        let _guard = rt.enter();
        rt.block_on(async {
            let object_id = 8_003;
            let data = Bytes::from_static(b"pending extent upload stage");
            vfs.local_payload_backend()
                .put(object_id, data.as_ref(), false)
                .expect("persist local payload");
            vfs.cached_store()
                .link_upload_stage_batch(&[object_id])
                .expect("link payload into upload stage");
            vfs.payload_store_remove_async(object_id)
                .await
                .expect("evict primary local payload");

            assert!(
                vfs.has_local_payload(object_id),
                "pending extent setup must retain a readable local stage"
            );
            let segment = ReadSegment {
                range: read_range(0, data.len() as u64),
                source: ReadSegmentSource::PendingExtent {
                    object_id,
                    block_offset: 0,
                },
            };
            let mut out = vec![0; data.len()];
            let reader = DataReader::new(&vfs, ROOT_INO, 0, out.len() as u64, None, None);

            reader
                .assemble_into(&[segment], &mut out)
                .await
                .expect("pending extent read should resolve the staged payload");

            assert_eq!(out, data);
        });
    }

    #[test]
    fn committed_short_reads_revalidate_downloads_and_pending_uploads() {
        check_short_reads(false);
    }

    #[test]
    fn metadata_graph_short_reads_revalidate_downloads_and_pending_uploads() {
        check_short_reads(true);
    }

    fn check_short_reads(metadata_graph: bool) {
        use CorruptEvictionOutcome::{Evicted, NotCorrupt, NotEligible};
        let tmp = studiofs_test_support::workspace_target_tempdir("short-reads-");
        let (rt, mut vfs, meta) = make_unstarted_test_vfs(&tmp, "short-reads");
        let backend = install_counting_backend(&mut vfs);
        rt.block_on(async {
            for (id, expected) in [(8110, Evicted), (8111, NotCorrupt), (8112, NotEligible)] {
                let file = vfs
                    .create(ROOT_INO, id.to_string().as_bytes(), 0, 0, 0o644)
                    .unwrap();
                let payload = PayloadRef::new_partial(id, 5);
                meta.stage_payload_slice(file.ino, 0, &payload).unwrap();
                let store = vfs.cached_store();
                let bytes = Bytes::from_static(b"scene");
                let len = if expected == Evicted { 2 } else { 5 };
                store
                    .put(id, &bytes[..len], expected != NotEligible)
                    .unwrap();
                if expected == NotEligible {
                    store.submit_upload(file.ino, 0, id, 1);
                }
                backend.set_force_short_read(expected != Evicted);
                // Complete the local singleflight join with synthetic bytes.
                let tx = vfs.fetch_scheduler().test_insert_inflight_fetch(id);
                let respond = async {
                    while tx.receiver_count() == 0 {
                        tokio::task::yield_now().await;
                    }
                    tx.send(crate::fetch::BroadcastResult::Success(bytes.clone()))
                        .unwrap();
                };
                let read = async {
                    if metadata_graph {
                        vfs.read_metadata_block_from_slice_graph_async(file.ino, 0, 5)
                            .await
                            .unwrap()
                            .unwrap()
                    } else {
                        let mut out = [0; 5];
                        DataReader::new(&vfs, file.ino, 0, 5, None, None)
                            .assemble_committed_payload_into(&payload, 0, &mut out)
                            .await
                            .unwrap();
                        Bytes::copy_from_slice(&out)
                    }
                };
                let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                    tokio::join!(read, respond)
                })
                .await
                .unwrap();
                assert_eq!(result, bytes);
                assert_eq!(store.contains(id), expected != Evicted);
                assert_eq!(
                    std::mem::take(&mut *backend.short_checks.lock().unwrap()),
                    [(id, 5, expected)]
                );
                if expected == NotEligible {
                    assert!(store.is_pinned(id));
                    assert_eq!(store.get_for_upload(id), Some(bytes));
                    assert_eq!(store.pending_upload_count(), 1);
                }
            }
        });
    }

    #[test]
    fn committed_scratch_read_preserves_local_payload_for_retry() {
        let tmp = studiofs_test_support::workspace_target_tempdir("scratch-read-");
        let (rt, mut vfs, _meta) = make_unstarted_test_vfs(&tmp, "scratch-read");
        let backend = Arc::new(CountingLocalPayloadBackend::new(
            vfs.local_payload_backend.clone(),
        ));
        Arc::get_mut(&mut vfs).unwrap().local_payload_backend = backend.clone();
        rt.block_on(async {
            let file = vfs
                .store_scratch_entry(b"draft.tmp", InodeAttr::new_file(0, ROOT_INO, 0, 0, 0o644))
                .unwrap();
            let object = 8007;
            vfs.cached_store()
                .local_payload_backend()
                .put_scratch_batch(&[studiofs_cache::local::LocalPayloadPut {
                    object_id: object,
                    data: Bytes::from_static(b"scene"),
                    evictable: false,
                }])
                .unwrap();
            let mut out = [0; 5];
            let reader = DataReader::new(&vfs, file.ino, 0, 5, None, None);
            let payload = PayloadRef::new_full(object, 5);
            backend.set_force_short_read(true);
            assert!(
                reader
                    .assemble_committed_payload_into(&payload, 0, &mut out)
                    .await
                    .is_err()
            );
            assert_eq!(
                *backend.short_checks.lock().unwrap(),
                [(object, 5, CorruptEvictionOutcome::NotEligible)]
            );
            backend.set_force_short_read(false);
            reader
                .assemble_committed_payload_into(&payload, 0, &mut out)
                .await
                .unwrap();
            assert_eq!(&out, b"scene");
        });
    }

    #[test]
    fn committed_staged_read_preserves_pending_payload_ownership() {
        let tmp = studiofs_test_support::workspace_target_tempdir("staged-read-");
        let (rt, mut vfs, _meta) = make_unstarted_test_vfs(&tmp, "staged-read");
        let backend = Arc::new(CountingLocalPayloadBackend::new(
            vfs.local_payload_backend.clone(),
        ));
        Arc::get_mut(&mut vfs).unwrap().local_payload_backend = backend.clone();
        rt.block_on(async {
            let object = 8005;
            let data = b"pending bytes";
            let store = vfs.cached_store();
            store.put(object, data, false).unwrap();
            store.link_upload_stage_batch(&[object]).unwrap();
            store.submit_upload(42, 0, object, 1);
            backend.set_force_short_read(true);

            let mut out = [0; 7];
            let reader = DataReader::new(&vfs, 42, 0, out.len() as u64, None, None);
            reader
                .assemble_committed_payload_into(
                    &PayloadRef::new_full(object, data.len() as u32),
                    0,
                    &mut out,
                )
                .await
                .unwrap();
            assert!(
                backend.short_checks.lock().unwrap().is_empty(),
                "complete staged bytes satisfy the read before eviction"
            );
            assert_eq!(&out, b"pending");
            assert_eq!(
                store.get_for_upload(object).as_deref(),
                Some(data.as_slice())
            );
            assert!(store.is_pinned(object));
            assert_eq!(store.pending_upload_count(), 1);
        });
    }

    #[test]
    fn pending_extent_read_uses_upload_stage_after_short_primary_read() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, mut vfs, _meta) = make_unstarted_test_vfs(&tmp, "read-pending-upload-stage-short");
        let inner = vfs.local_payload_backend.clone();
        let counting_backend = Arc::new(CountingLocalPayloadBackend::new(inner));
        Arc::get_mut(&mut vfs)
            .expect("unstarted test VFS should be uniquely owned")
            .local_payload_backend = counting_backend.clone();
        let _guard = rt.enter();
        rt.block_on(async {
            let object_id = 8_004;
            let data = Bytes::from_static(b"pending extent survives a short primary read");
            vfs.local_payload_backend()
                .put(object_id, data.as_ref(), false)
                .expect("persist local payload");
            vfs.cached_store()
                .link_upload_stage_batch(&[object_id])
                .expect("link payload into upload stage");
            counting_backend.set_force_short_read(true);

            let segment = ReadSegment {
                range: read_range(0, data.len() as u64),
                source: ReadSegmentSource::PendingExtent {
                    object_id,
                    block_offset: 0,
                },
            };
            let mut out = vec![0; data.len()];
            let reader = DataReader::new(&vfs, ROOT_INO, 0, out.len() as u64, None, None);

            reader
                .assemble_into(&[segment], &mut out)
                .await
                .expect("pending extent read should recover from staged payload");

            assert_eq!(out, data);
        });
    }

    #[test]
    fn payload_read_does_not_overwrite_primary_bytes_with_shorter_stage() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "read-pending-upload-stage-shorter");
        let _guard = rt.enter();
        rt.block_on(async {
            let object_id = 8_006;
            vfs.local_payload_backend()
                .put(object_id, b"xy", false)
                .expect("persist staged payload");
            vfs.cached_store()
                .link_upload_stage_batch(&[object_id])
                .expect("link staged payload");
            vfs.local_payload_backend()
                .put(object_id, b"abc", false)
                .expect("replace primary local payload");

            let mut out = [0_u8; 4];
            let read = vfs
                .payload_store_read_into_async(object_id, 0, &mut out)
                .await
                .expect("payload read should preserve the primary result");

            assert_eq!(read, Some(3));
            assert_eq!(&out[..3], b"abc");
        });
    }

    #[test]
    fn payload_read_keeps_primary_bytes_when_staged_range_is_empty() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, mut vfs, _meta) =
            make_unstarted_test_vfs(&tmp, "read-pending-upload-stage-stale-short");
        let inner = vfs.local_payload_backend.clone();
        let counting_backend = Arc::new(CountingLocalPayloadBackend::new(inner));
        Arc::get_mut(&mut vfs)
            .expect("unstarted test VFS should be uniquely owned")
            .local_payload_backend = counting_backend.clone();
        let _guard = rt.enter();
        rt.block_on(async {
            let object_id = 8_005;
            vfs.local_payload_backend()
                .put(object_id, b"short", false)
                .expect("persist initial local payload");
            vfs.cached_store()
                .link_upload_stage_batch(&[object_id])
                .expect("link initial payload into upload stage");
            vfs.local_payload_backend()
                .put(object_id, b"primary payload", false)
                .expect("replace primary local payload");
            counting_backend.set_force_short_read(true);

            let mut out = [0_u8; 4];
            let read = vfs
                .payload_store_read_into_async(object_id, 5, &mut out)
                .await
                .expect("payload read should preserve the primary result");

            assert_eq!(read, Some(1));
            assert_eq!(&out[..1], b"r");
        });
    }

    fn mark_all_overlay_objects_uploaded(
        vfs: &Arc<StudioVfs>,
        meta: &Arc<RedbMetaEngine>,
        ino: Ino,
    ) -> (u64, Vec<u64>) {
        let attr = meta.get_attr(ino).expect("load inode attrs");
        let object_ids = meta
            .get_regular_file_overlay_object_ids(ino)
            .expect("load overlay object ids");
        for object_id in &object_ids {
            vfs.local_payload_backend()
                .mark_uploaded(*object_id)
                .expect("mark local payload uploaded");
            assert!(
                meta.mark_regular_file_overlay_object_uploaded_if_matches(
                    ino,
                    attr.content_epoch,
                    *object_id
                )
                .expect("mark overlay object uploaded"),
                "expected metadata upload mark to apply for every overlay object"
            );
        }
        (attr.content_epoch, object_ids)
    }

    fn publish_current_file_graph(
        meta: &Arc<RedbMetaEngine>,
        ino: Ino,
        content_epoch: u64,
        _object_ids: &[u64],
    ) {
        assert!(
            meta.publish_regular_file_overlay_to_base_if_matches(ino, content_epoch)
                .expect("publish current file graph"),
            "expected file graph publish to apply"
        );
    }

    #[test]
    fn collect_data_payload_refs_deduplicates_by_object_id() {
        let first = PayloadRef {
            object_id: 42,
            offset: 0,
            length: 16,
            flags: MetaBlockFlags::empty(),
        };
        let second = PayloadRef {
            object_id: 42,
            offset: 8,
            length: 8,
            flags: MetaBlockFlags::PARTIAL_BLOCK,
        };
        let segments = vec![
            ReadSegment {
                range: read_range(0, 16),
                source: ReadSegmentSource::Base { payload: first },
            },
            ReadSegment {
                range: read_range(16, 24),
                source: ReadSegmentSource::Overlay { payload: second },
            },
            ReadSegment {
                range: read_range(24, 32),
                source: ReadSegmentSource::Zero,
            },
        ];

        let refs = DataReader::collect_data_payload_refs(&segments);
        assert_eq!(refs.len(), 1);
        assert_eq!(refs.get(&42), Some(&first));
    }

    #[test]
    fn claim_unresolved_ranges_keeps_common_fragmented_case_inline() {
        let mut unresolved = smallvec::smallvec![read_range(0, 8), read_range(16, 24),];
        let mut buffers = ReadClaimBuffers::new();

        DataReader::claim_unresolved_ranges(&mut unresolved, read_range(4, 20), &mut buffers);

        assert_eq!(buffers.claimed.len(), 2);
        assert_eq!(buffers.claimed[0].start(), 4);
        assert_eq!(buffers.claimed[0].end(), 8);
        assert_eq!(buffers.claimed[1].start(), 16);
        assert_eq!(buffers.claimed[1].end(), 20);
        assert_eq!(unresolved.len(), 2);
        assert_eq!(unresolved[0].start(), 0);
        assert_eq!(unresolved[0].end(), 4);
        assert_eq!(unresolved[1].start(), 20);
        assert_eq!(unresolved[1].end(), 24);
        assert!(
            !buffers.claimed.spilled(),
            "short claimed read ranges should avoid heap allocation"
        );
        assert!(
            !unresolved.spilled(),
            "short unresolved read ranges should avoid heap allocation"
        );
    }

    #[test]
    fn claim_unresolved_ranges_reuses_spilled_buffers_for_fragmented_reads() {
        let mut unresolved = ReadRangeList::new();
        for i in 0..12 {
            unresolved.push(read_range(i * 10, i * 10 + 5));
        }
        let mut buffers = ReadClaimBuffers::new();

        DataReader::claim_unresolved_ranges(&mut unresolved, read_range(12, 97), &mut buffers);

        assert!(buffers.claimed.spilled());
        assert!(buffers.scratch.spilled());
        let claimed_capacity = buffers.claimed.capacity();
        let scratch_capacity = buffers.scratch.capacity();
        assert_eq!(buffers.claimed.len(), 9);
        assert_eq!(unresolved.len(), 4);

        DataReader::claim_unresolved_ranges(&mut unresolved, read_range(0, 200), &mut buffers);

        assert!(buffers.claimed.capacity() >= claimed_capacity);
        assert!(unresolved.capacity() >= scratch_capacity);
        assert_eq!(buffers.claimed.len(), 4);
        assert!(unresolved.is_empty());
    }

    #[test]
    fn published_plan_sparse_seeks_across_handles() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "published-sparse-seeks");
        let _guard = rt.enter();
        rt.block_on(async {
            let ino = vfs.create(ROOT_INO, b"sparse", 0, 0, 0o644).unwrap().ino;
            let mut expected = [0; 64];
            for start in [4, 16, 20, 60] {
                let bytes = [start as u8, 2, 3, 4];
                expected[start..start + 4].copy_from_slice(&bytes);
                vfs.write(ino, start as u64, &bytes).await.unwrap();
            }
            vfs.flush(ino).await.unwrap();
            let (epoch, blocks) = mark_all_overlay_objects_uploaded(&vfs, &meta, ino);
            publish_current_file_graph(&meta, ino, epoch, &blocks);
            vfs.cancel_pending_uploads_for_inode(ino);
            vfs.state.namespace.dirty_attrs.lock().remove(&ino);
            vfs.invalidate_attr_read_cache([ino]);
            let a = vfs.open_file(ino, OpenFlags::RDONLY, false).unwrap();
            let b = vfs.open_file(ino, OpenFlags::RDONLY, false).unwrap();
            let prepared = vfs.prepare_foreground_read(ino, 0, 12).await.unwrap();
            let first = prepared.resolved_slices.unwrap();
            assert!(first.ordered_base);
            let cached = vfs
                .prepare_foreground_read(ino, 17, 12)
                .await
                .unwrap()
                .resolved_slices
                .unwrap();
            assert!(cached.ordered_base && Arc::ptr_eq(&first.spans, &cached.spans));
            let dirty = ReadMetadataResolver::new(&vfs, ino)
                .resolve_slices_for_attr(&prepared.context.attr, 17, 12, true)
                .await
                .unwrap();
            assert!(!dirty.ordered_base && Arc::ptr_eq(&first.spans, &dirty.spans));
            for (fh, offset) in [(a, 0), (b, 62), (a, 17), (b, 8), (a, 64), (b, 3)] {
                let mut out = [0xaa; 12];
                let n = vfs
                    .read_into_fh(fh, ino, offset as u64, &mut out)
                    .await
                    .unwrap() as usize;
                assert_eq!(n, out.len().min(expected.len() - offset));
                assert_eq!(&out[..n], &expected[offset..offset + n]);
                assert!(out[n..].iter().all(|&byte| byte == 0xaa));
            }
            vfs.release_fh(a).await.unwrap();
            vfs.release_fh(b).await.unwrap();
        });
    }

    #[test]
    fn published_plan_ordered_gaps_preserve_prior_claims() {
        let mut spans = published_fragments(8);
        spans.insert(
            1,
            ResolvedSliceSpan {
                chunk_id: ChunkId(0),
                range: SliceRange::new(4, 8).unwrap(),
                source: ResolvedSliceSource::Hole,
                slice_id: None,
                slice_order: None,
                payload: None,
            },
        );
        let snapshot = super::ReadSlices::published(spans.clone().into());
        assert!(snapshot.ordered_base);
        for claims in [
            vec![],
            vec![read_range(2, 9)],
            vec![read_range(2, 3), read_range(5, 7), read_range(9, 10)],
        ] {
            let mut reference = ReadDataPlanner::new(1, 14).unwrap();
            let mut actual = ReadDataPlanner::new(1, 14).unwrap();
            for range in claims {
                reference.claim_range(range);
                actual.claim_range(range);
            }
            // Count only metadata traversal after higher-priority claims.
            actual.interval_visits = 0;
            reference.claim_resolved_metadata_in_place(&spans).unwrap();
            actual.claim_prepared(snapshot.view()).unwrap();
            assert!(
                actual.span_visits <= 13,
                "span visits {}",
                actual.span_visits
            );
            assert!(actual.interval_visits <= 7);
            let mut expected = reference.finish();
            expected.sort_by_key(|s| s.range.start());
            let mut result = actual.finish();
            result.sort_by_key(|s| s.range.start());
            assert_eq!(result, expected);
        }
        spans.swap(0, 2);
        assert!(!super::ReadSlices::published(spans.clone().into()).ordered_base);
        spans.swap(0, 2);
        spans[0].source = ResolvedSliceSource::Overlay;
        assert!(!super::ReadSlices::published(spans.into()).ordered_base);
    }

    fn published_fragments(stride: u32) -> Vec<ResolvedSliceSpan> {
        (0..32)
            .map(|i| ResolvedSliceSpan {
                chunk_id: ChunkId(0),
                range: SliceRange::new(i * stride, i * stride + 4).unwrap(),
                source: ResolvedSliceSource::Base,
                slice_id: Some(SliceId(u64::from(i))),
                slice_order: Some(SliceOrder(u64::from(i))),
                payload: Some(PayloadRef {
                    object_id: u64::from(i + 1),
                    offset: 12 + i,
                    length: 4,
                    flags: MetaBlockFlags::PARTIAL_BLOCK,
                }),
            })
            .collect()
    }

    #[test]
    fn published_plan_bounds_fragment_and_gap_visits() {
        for stride in [8, 4] {
            let spans = published_fragments(stride);
            let snapshot = super::ReadSlices::published(spans.clone().into());
            assert!(snapshot.ordered_base);
            for (offset, len) in [(0, 32 * stride), (30 * stride + 1, 2), (5, 9)] {
                let planner = || ReadDataPlanner::new(offset.into(), len.into()).unwrap();
                let reference = planner().claim_resolved_metadata(&spans);
                let mut actual = planner();
                actual.claim_prepared(snapshot.view()).unwrap();
                let visits = (actual.span_visits, actual.interval_visits);
                if stride == 8 && offset == 0 {
                    assert_eq!(
                        (reference.span_visits, reference.interval_visits),
                        (64, 497)
                    );
                    assert!(visits.0 <= 38 && visits.1 == 32, "visits {visits:?}");
                }
                let mut expected = reference.finish();
                expected.sort_by_key(|s| s.range.start());
                let mut result = actual.finish();
                result.sort_by_key(|s| s.range.start());
                assert_eq!(result, expected);
                assert!(visits.1 <= result.len() + 1, "visits {visits:?}");
                assert!(visits.0 <= result.len() + 8, "visits {visits:?}");
            }
        }
    }

    #[test]
    fn data_planner_builds_metadata_segments_without_vfs_reads() {
        let overlay_payload = PayloadRef {
            object_id: 7,
            offset: 4,
            length: 4,
            flags: MetaBlockFlags::PARTIAL_BLOCK,
        };
        let base_payload = PayloadRef {
            object_id: 8,
            offset: 10,
            length: 4,
            flags: MetaBlockFlags::PARTIAL_BLOCK,
        };
        let resolved = vec![
            ResolvedSliceSpan {
                chunk_id: ChunkId(0),
                range: SliceRange::new(0, 4).expect("overlay range"),
                source: ResolvedSliceSource::Overlay,
                slice_id: Some(SliceId(1)),
                slice_order: Some(SliceOrder(1)),
                payload: Some(overlay_payload),
            },
            ResolvedSliceSpan {
                chunk_id: ChunkId(0),
                range: SliceRange::new(8, 12).expect("base range"),
                source: ResolvedSliceSource::Base,
                slice_id: Some(SliceId(2)),
                slice_order: Some(SliceOrder(2)),
                payload: Some(base_payload),
            },
        ];

        let segments = ReadDataPlanner::new(0, 12)
            .expect("valid planner")
            .claim_resolved_metadata(&resolved)
            .finish();

        assert_eq!(segments.len(), 3);
        assert!(matches!(
            &segments[0].source,
            ReadSegmentSource::Overlay { payload }
                if segments[0].range == read_range(0, 4)
                    && payload.object_id == overlay_payload.object_id
                    && payload.offset == overlay_payload.offset
                    && payload.length == overlay_payload.length
        ));
        assert!(matches!(
            &segments[1].source,
            ReadSegmentSource::Base { payload }
                if segments[1].range == read_range(8, 12)
                    && payload.object_id == base_payload.object_id
                    && payload.offset == base_payload.offset
                    && payload.length == base_payload.length
        ));
        assert!(matches!(&segments[2].source, ReadSegmentSource::Zero));
        assert_eq!(segments[2].range, read_range(4, 8));
    }

    #[test]
    fn metadata_refresh_decision_separates_drained_attrs_from_active_local_state() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "metadata-refresh-decision");
        let _guard = rt.enter();
        let created = vfs
            .create(ROOT_INO, b"refresh-decision.txt", 1000, 1000, 0o644)
            .expect("create file");
        let mut pending_attr = meta.get_attr(created.ino).expect("load attr");
        pending_attr.upload_state = MetaUploadState::Updating;
        pending_attr.content_epoch = pending_attr.committed_content_epoch + 1;

        let probes = std::cell::Cell::new(0_u32);

        assert_eq!(
            MetadataRefreshDecision::for_local_attr(&pending_attr, || {
                probes.set(probes.get() + 1);
                true
            }),
            MetadataRefreshDecision::UseLocal
        );
        assert_eq!(
            MetadataRefreshDecision::for_local_attr(&pending_attr, || {
                probes.set(probes.get() + 1);
                false
            }),
            MetadataRefreshDecision::RefreshAuthoritative
        );
        assert_eq!(probes.get(), 2, "pending attrs observe local state once");

        let mut published_attr = pending_attr.clone();
        published_attr.upload_state = MetaUploadState::Ready;
        published_attr.content_epoch = published_attr.committed_content_epoch;
        assert_eq!(
            MetadataRefreshDecision::for_local_attr(&published_attr, || {
                probes.set(probes.get() + 1);
                false
            }),
            MetadataRefreshDecision::UseLocal
        );
        assert_eq!(
            probes.get(),
            2,
            "published attrs must not probe pending local state"
        );

        let mut directory_attr = pending_attr.clone();
        directory_attr.kind = FileType::Directory;
        assert_eq!(
            MetadataRefreshDecision::for_local_attr(&directory_attr, || {
                probes.set(probes.get() + 1);
                false
            }),
            MetadataRefreshDecision::UseLocal
        );
        assert_eq!(
            probes.get(),
            2,
            "non-regular attrs must not probe pending local state"
        );
    }

    #[test]
    fn local_pending_state_summary_follows_dirty_write_and_supersede() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "local-pending-state-summary");
        let _guard = rt.enter();
        let created = vfs
            .create(ROOT_INO, b"pending-summary.txt", 1000, 1000, 0o644)
            .expect("create file");
        let ino = created.ino;
        let mut pending_attr = meta.get_attr(ino).expect("load attr");
        pending_attr.upload_state = MetaUploadState::Updating;
        pending_attr.content_epoch = pending_attr.committed_content_epoch + 1;

        let committed_epoch = pending_attr.committed_content_epoch;
        assert!(!vfs.has_local_pending_regular_file_state(ino, committed_epoch));

        rt.block_on(async {
            vfs.write(ino, 0, b"dirty")
                .await
                .expect("write dirty bytes");
        });
        assert!(vfs.has_local_pending_regular_file_state(ino, committed_epoch));
        assert_eq!(
            vfs.local_attr_refresh_decision(ino, &pending_attr),
            MetadataRefreshDecision::UseLocal
        );

        let local_epoch = vfs.getattr(ino).expect("local attr").content_epoch;
        let _ = vfs.clear_superseded_local_regular_file_state(ino, local_epoch, false, None);
        assert!(!vfs.has_local_pending_regular_file_state(ino, local_epoch));
    }

    #[test]
    fn resolve_read_metadata_async_prefers_dirty_attr_over_cached_attr() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, meta) = make_test_vfs(&tmp, "read-metadata-dirty-over-cache");
        let _guard = rt.enter();
        rt.block_on(async {
            let created = vfs
                .create(ROOT_INO, b"dirty-over-cache.txt", 1000, 1000, 0o644)
                .expect("create file");
            let ino = created.ino;

            let mut cached_attr = meta.get_attr(ino).expect("load cached attr baseline");
            cached_attr.size = 1;
            vfs.state.namespace.attr_read_cache.lock().put(
                ino,
                cached_attr,
                ATTR_CACHE_TTL,
                Instant::now(),
            );

            let mut dirty_attr = meta.get_attr(ino).expect("load dirty attr baseline");
            dirty_attr.size = 5;
            vfs.state
                .namespace
                .dirty_attrs
                .lock()
                .insert(ino, dirty_attr);

            let (resolved_attr, resolved_slices) = vfs
                .resolve_read_metadata_async(ino, 0, 0)
                .await
                .expect("resolve read metadata");

            assert_eq!(resolved_attr.size, 5);
            assert!(resolved_slices.is_empty());
        });
    }

    #[test]
    fn resolve_read_metadata_async_reuses_published_read_plan_cache_for_hot_window() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "read-metadata-plan-cache");
        let _guard = rt.enter();
        rt.block_on(async {
            let created = vfs
                .create(ROOT_INO, b"published-read-plan-cache.txt", 1000, 1000, 0o644)
                .expect("create file");
            let ino = created.ino;
            let payload = vec![0x4A_u8; 512 * 1024];

            vfs.write(ino, 0, &payload).await.expect("write payload");
            vfs.flush(ino).await.expect("flush durable local payload");

            let (content_epoch, blocks) = mark_all_overlay_objects_uploaded(&vfs, &meta, ino);
            publish_current_file_graph(&meta, ino, content_epoch, &blocks);
            vfs.state.namespace.dirty_attrs.lock().remove(&ino);
            vfs.state.namespace.attr_read_cache.lock().remove(ino);

            let (_, first_slices) = vfs
                .resolve_read_metadata_async(ino, 0, 64 * 1024)
                .await
                .expect("resolve first read");
            let (_, second_slices) = vfs
                .resolve_read_metadata_async(ino, 64 * 1024, 64 * 1024)
                .await
                .expect("resolve second read");

            assert!(
                Arc::ptr_eq(&first_slices, &second_slices),
                "sequential reads inside the widened published window should reuse the cached slice plan"
            );
        });
    }

    #[test]
    fn resolve_read_metadata_async_keeps_multiple_published_read_plan_windows_per_inode() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "read-metadata-plan-cache-windows");
        let _guard = rt.enter();
        rt.block_on(async {
            let created = vfs
                .create(
                    ROOT_INO,
                    b"published-read-plan-cache-windows.txt",
                    1000,
                    1000,
                    0o644,
                )
                .expect("create file");
            let ino = created.ino;
            let block_size = vfs.block_size as u64;
            let read_len = block_size.min(128 * 1024);
            let second_window_start =
                block_size.saturating_mul(PUBLISHED_READ_PLAN_CACHE_WINDOW_BLOCKS + 1);
            let payload = vec![0x4B_u8; (second_window_start + read_len) as usize];

            vfs.write(ino, 0, &payload).await.expect("write payload");
            vfs.flush(ino).await.expect("flush durable local payload");

            let (content_epoch, blocks) = mark_all_overlay_objects_uploaded(&vfs, &meta, ino);
            publish_current_file_graph(&meta, ino, content_epoch, &blocks);
            vfs.state.namespace.dirty_attrs.lock().remove(&ino);
            vfs.state.namespace.attr_read_cache.lock().remove(ino);

            let (_, first_window_slices) = vfs
                .resolve_read_metadata_async(ino, 0, read_len)
                .await
                .expect("resolve first window");
            let (_, second_window_slices) = vfs
                .resolve_read_metadata_async(ino, second_window_start, read_len)
                .await
                .expect("resolve second window");
            let (_, first_window_again_slices) = vfs
                .resolve_read_metadata_async(ino, read_len, read_len)
                .await
                .expect("resolve first window again");

            assert!(
                !Arc::ptr_eq(&first_window_slices, &second_window_slices),
                "disjoint hot windows should have separate resolved slice plans"
            );
            assert!(
                Arc::ptr_eq(&first_window_slices, &first_window_again_slices),
                "adding another hot window for the same inode must not evict the first window"
            );
        });
    }

    #[test]
    fn metadata_invalidation_clears_published_read_plan_cache_without_attr_change() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "read-metadata-plan-cache-invalidate");
        let _guard = rt.enter();
        rt.block_on(async {
            let created = vfs
                .create(ROOT_INO, b"published-read-plan-cache-invalidate.txt", 1000, 1000, 0o644)
                .expect("create file");
            let ino = created.ino;
            let payload = b"prefix payload";

            vfs.write(ino, 0, payload).await.expect("write payload");
            vfs.flush(ino).await.expect("flush durable local payload");

            let (content_epoch, blocks) = mark_all_overlay_objects_uploaded(&vfs, &meta, ino);
            publish_current_file_graph(&meta, ino, content_epoch, &blocks);

            let tail_start = 3_145_900_u64;
            let tail_len = 26_u32;
            let mut attr = meta.get_attr(ino).expect("load published attr");
            attr.size = tail_start + u64::from(tail_len);
            attr.committed_size = attr.size;
            attr.upload_state = MetaUploadState::Ready;
            meta.set_attr(&attr).expect("extend logical EOF");
            vfs.state.namespace.dirty_attrs.lock().remove(&ino);
            vfs.state.namespace.attr_read_cache.lock().remove(ino);

            let (_, stale_slices) = vfs
                .resolve_read_metadata_async(ino, tail_start, u64::from(tail_len))
                .await
                .expect("resolve stale tail hole");
            assert!(
                stale_slices.iter().all(|span| span.payload.is_none()),
                "setup should cache the old hole-only tail plan: {stale_slices:?}"
            );

            let tail_payload = PayloadRef::new_partial(93_301, tail_len);
            meta.apply_replica_aux_state(&[studiofs_meta::events::MetaEvent::PublishRegularFileBaseSlices {
                ino,
                chunk_slices: vec![(
                    ChunkId(0),
                    vec![SliceRecord {
                        slice_id: SliceId(0),
                        order: SliceOrder(0),
                        range: SliceRange::new(tail_start as u32, tail_start as u32 + tail_len)
                            .expect("tail range fits in chunk"),
                        payload: Some(tail_payload),
                        payload_state: PayloadRefState::Published,
                    }],
                )],
            }])
            .expect("apply foreign base graph update");

            vfs.invalidate_attr_read_cache([ino]);
            let (_, fresh_slices) = vfs
                .resolve_read_metadata_async(ino, tail_start, u64::from(tail_len))
                .await
                .expect("resolve fresh tail payload");
            assert!(
                fresh_slices
                    .iter()
                    .any(|span| span.payload.as_ref().map(|payload| payload.object_id)
                        == Some(tail_payload.object_id)),
                "metadata invalidation should drop the stale published read-plan cache: {fresh_slices:?}"
            );
        });
    }

    #[test]
    fn published_read_plan_lookup_crossing_invalidation_is_not_cached() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "read-metadata-plan-cache-race");
        let _guard = rt.enter();
        rt.block_on(async {
            let created = vfs
                .create(ROOT_INO, b"published-read-plan-cache-race.txt", 1000, 1000, 0o644)
                .expect("create file");
            let ino = created.ino;

            vfs.write(ino, 0, b"prefix payload")
                .await
                .expect("write payload");
            vfs.flush(ino).await.expect("flush durable local payload");
            let (content_epoch, blocks) = mark_all_overlay_objects_uploaded(&vfs, &meta, ino);
            publish_current_file_graph(&meta, ino, content_epoch, &blocks);

            let tail_start = 3_145_900_u64;
            let tail_len = 26_u32;
            let mut attr = meta.get_attr(ino).expect("load published attr");
            attr.size = tail_start + u64::from(tail_len);
            attr.committed_size = attr.size;
            attr.upload_state = MetaUploadState::Ready;
            meta.set_attr(&attr).expect("extend logical EOF");
            vfs.state.namespace.dirty_attrs.lock().remove(&ino);
            vfs.state.namespace.attr_read_cache.lock().remove(ino);

            // Publish the tail and invalidate between this read's graph lookup
            // and its cache admission, as a concurrent overlay commit can.
            let tail_payload = PayloadRef::new_partial(93_302, tail_len);
            let hook_meta = Arc::clone(&meta);
            let hook_vfs = Arc::downgrade(&vfs);
            *vfs.state.read.before_published_read_plan_cache_put.lock() =
                Some(Box::new(move || {
                    hook_meta
                        .apply_replica_aux_state(&[
                            studiofs_meta::events::MetaEvent::PublishRegularFileBaseSlices {
                                ino,
                                chunk_slices: vec![(
                                    ChunkId(0),
                                    vec![SliceRecord {
                                        slice_id: SliceId(0),
                                        order: SliceOrder(0),
                                        range: SliceRange::new(
                                            tail_start as u32,
                                            tail_start as u32 + tail_len,
                                        )
                                        .expect("tail range fits in chunk"),
                                        payload: Some(tail_payload),
                                        payload_state: PayloadRefState::Published,
                                    }],
                                )],
                            },
                        ])
                        .expect("publish tail graph update");
                    hook_vfs
                        .upgrade()
                        .expect("vfs alive during hook")
                        .invalidate_attr_read_cache([ino]);
                }));

            let (_, raced_slices) = vfs
                .resolve_read_metadata_async(ino, tail_start, u64::from(tail_len))
                .await
                .expect("resolve racing tail read");
            assert!(
                raced_slices.iter().all(|span| span.payload.is_none()),
                "setup should resolve the graph before the concurrent publication: {raced_slices:?}"
            );

            let (_, fresh_slices) = vfs
                .resolve_read_metadata_async(ino, tail_start, u64::from(tail_len))
                .await
                .expect("resolve tail after invalidation");
            assert!(
                fresh_slices
                    .iter()
                    .any(|span| span.payload.as_ref().map(|payload| payload.object_id)
                        == Some(tail_payload.object_id)),
                "a plan resolved before a concurrent invalidation must not be cached: {fresh_slices:?}"
            );
        });
    }

    #[test]
    fn local_write_clears_stale_published_read_plan_cache() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "read-metadata-plan-cache-write");
        let _guard = rt.enter();
        rt.block_on(async {
            let created = vfs
                .create(
                    ROOT_INO,
                    b"published-read-plan-cache-write.txt",
                    1000,
                    1000,
                    0o644,
                )
                .expect("create file");
            let ino = created.ino;
            let tail_start = 64 * 1024_u64;
            let tail_payload = b"tail payload after cached hole";

            let mut attr = meta.get_attr(ino).expect("load attr");
            attr.size = tail_start + tail_payload.len() as u64;
            attr.committed_size = attr.size;
            attr.upload_state = MetaUploadState::Ready;
            attr.content_epoch = 7;
            attr.committed_content_epoch = 7;
            meta.set_attr(&attr).expect("publish sparse hole attr");
            vfs.state.namespace.dirty_attrs.lock().remove(&ino);
            vfs.state.namespace.attr_read_cache.lock().remove(ino);

            let (_, stale_slices) = vfs
                .resolve_read_metadata_async(ino, tail_start, tail_payload.len() as u64)
                .await
                .expect("resolve stale hole");
            assert!(
                stale_slices.iter().all(|span| span.payload.is_none()),
                "setup should cache the hole-only read plan: {stale_slices:?}"
            );
            assert!(
                vfs.state
                    .read
                    .published_read_plan_cache
                    .lock()
                    .contains(&ino),
                "setup should leave a published read-plan cache entry"
            );

            vfs.write_with_local_sync_policy(
                ino,
                tail_start,
                tail_payload,
                LocalSyncPolicy::Strict,
            )
            .await
            .expect("write tail payload");

            assert!(
                !vfs.state
                    .read
                    .published_read_plan_cache
                    .lock()
                    .contains(&ino),
                "local writes must evict cached hole read plans for the same inode"
            );
        });
    }

    #[test]
    fn resolve_read_metadata_async_reuses_dirty_attr_read_plan_when_local_dirty_is_drained() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "read-metadata-dirty-plan-cache");
        let _guard = rt.enter();
        rt.block_on(async {
            let created = vfs
                .create(ROOT_INO, b"dirty-read-plan-cache.txt", 1000, 1000, 0o644)
                .expect("create file");
            let ino = created.ino;
            let payload = vec![0x51_u8; 512 * 1024];

            vfs.write(ino, 0, &payload).await.expect("write payload");
            vfs.flush(ino).await.expect("flush durable local payload");

            let (content_epoch, blocks) = mark_all_overlay_objects_uploaded(&vfs, &meta, ino);
            publish_current_file_graph(&meta, ino, content_epoch, &blocks);
            vfs.state.namespace.attr_read_cache.lock().remove(ino);

            let mut dirty_attr = meta.get_attr(ino).expect("load published attr");
            dirty_attr.upload_state = MetaUploadState::Updating;
            dirty_attr.content_epoch = dirty_attr.content_epoch.saturating_add(1);
            vfs.state
                .namespace
                .dirty_attrs
                .lock()
                .insert(ino, dirty_attr);

            assert!(
                !vfs.has_pending_local_dirty_payloads_for_inode(ino),
                "setup should leave no pending local payloads after flush"
            );
            let (_, first_slices) = vfs
                .resolve_read_metadata_async(ino, 0, 64 * 1024)
                .await
                .expect("resolve first read");
            let (_, second_slices) = vfs
                .resolve_read_metadata_async(ino, 64 * 1024, 64 * 1024)
                .await
                .expect("resolve second read");

            assert!(
                Arc::ptr_eq(&first_slices, &second_slices),
                "dirty attrs with drained local payload state should reuse the widened slice plan"
            );
        });
    }

    #[test]
    fn resolve_read_metadata_async_reuses_dirty_attr_read_plan_with_pending_local_payloads() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta) =
            make_unstarted_test_vfs(&tmp, "read-metadata-pending-local-plan-cache");
        let _guard = rt.enter();
        rt.block_on(async {
            let created = vfs
                .create(
                    ROOT_INO,
                    b"pending-local-read-plan-cache.txt",
                    1000,
                    1000,
                    0o644,
                )
                .expect("create file");
            let ino = created.ino;
            let payload = vec![0x52_u8; 512 * 1024];

            vfs.write_with_local_sync_policy(ino, 0, &payload, LocalSyncPolicy::Opportunistic)
                .await
                .expect("write payload");

            assert!(
                vfs.has_pending_local_dirty_payloads_for_inode(ino),
                "setup should keep local payloads pending materialization"
            );
            assert!(
                !vfs.inode_has_dirty_writer_stack(ino),
                "flushed payloads should not leave active writer-stack state"
            );

            let (_, first_slices) = vfs
                .resolve_read_metadata_async(ino, 0, 64 * 1024)
                .await
                .expect("resolve first read");
            let (_, second_slices) = vfs
                .resolve_read_metadata_async(ino, 64 * 1024, 64 * 1024)
                .await
                .expect("resolve second read");

            assert!(
                Arc::ptr_eq(&first_slices, &second_slices),
                "dirty attrs with pending local payloads should reuse the widened slice plan"
            );
        });
    }

    #[test]
    fn ready_remote_attr_supersedes_matching_local_dirty_read_state() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, meta) =
            make_unstarted_test_vfs(&tmp, "ready-remote-supersedes-local-read-state");
        let _guard = rt.enter();
        rt.block_on(async {
            let created = vfs
                .create(
                    ROOT_INO,
                    b"ready-remote-supersedes-local-read-state.txt",
                    1000,
                    1000,
                    0o644,
                )
                .expect("create file");
            let ino = created.ino;
            let published_payload = b"published winner";

            vfs.write(ino, 0, published_payload)
                .await
                .expect("write published payload");
            vfs.flush(ino).await.expect("flush published payload");
            let (published_epoch, published_blocks) =
                mark_all_overlay_objects_uploaded(&vfs, &meta, ino);
            publish_current_file_graph(&meta, ino, published_epoch, &published_blocks);
            vfs.cancel_pending_uploads_for_inode(ino);

            let published_attr = meta.get_attr(ino).expect("load published attr");
            assert_eq!(published_attr.upload_state, MetaUploadState::Ready);
            assert_eq!(
                published_attr.content_epoch,
                published_attr.committed_content_epoch
            );

            let mut stale_dirty_attr = published_attr.clone();
            stale_dirty_attr.size = 5;
            stale_dirty_attr.upload_state = MetaUploadState::Updating;
            vfs.state
                .namespace
                .dirty_attrs
                .lock()
                .insert(ino, stale_dirty_attr.clone());
            vfs.state.namespace.attr_read_cache.lock().put(
                ino,
                stale_dirty_attr,
                ATTR_CACHE_TTL,
                Instant::now(),
            );
            vfs.state.local_dirty.pending_payloads.lock().insert(
                (ino, 0),
                PendingPayload {
                    data: Bytes::from_static(b"stale"),
                    dirty: true,
                    reserved_object_id: None,
                    persisted_len: None,
                },
            );
            vfs.state
                .local_dirty
                .pending_payload_indexes
                .lock()
                .entry(ino)
                .or_default()
                .insert(0);
            vfs.state
                .local_dirty
                .pending_bytes
                .fetch_add(5, AtomicOrdering::Relaxed);

            vfs.refresh_inode_incarnation_state_from_attr(ino, &published_attr);

            assert!(
                !vfs.has_pending_local_dirty_payloads_for_inode(ino),
                "authoritative ready attr should clear same-epoch stale local payloads"
            );
            assert!(
                !vfs.state.namespace.dirty_attrs.lock().contains_key(&ino),
                "authoritative ready attr should clear same-epoch dirty attrs"
            );
            assert!(
                !vfs.state.namespace.attr_read_cache.lock().contains(ino),
                "authoritative ready attr should drop cached stale attrs"
            );

            let read = vfs
                .read(ino, 0, published_payload.len() as u32)
                .await
                .expect("read published winner");
            assert_eq!(read.as_ref(), published_payload);
        });
    }

    #[test]
    fn ready_remote_attr_preserves_newer_local_dirty_read_state() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, meta) =
            make_unstarted_test_vfs(&tmp, "ready-remote-preserves-newer-local-read-state");
        let _guard = rt.enter();
        rt.block_on(async {
            let created = vfs
                .create(
                    ROOT_INO,
                    b"ready-remote-preserves-newer-local-read-state.txt",
                    1000,
                    1000,
                    0o644,
                )
                .expect("create file");
            let ino = created.ino;
            let published_payload = b"published winner";

            vfs.write(ino, 0, published_payload)
                .await
                .expect("write published payload");
            vfs.flush(ino).await.expect("flush published payload");
            let (published_epoch, published_blocks) =
                mark_all_overlay_objects_uploaded(&vfs, &meta, ino);
            publish_current_file_graph(&meta, ino, published_epoch, &published_blocks);
            vfs.cancel_pending_uploads_for_inode(ino);

            let published_attr = meta.get_attr(ino).expect("load published attr");
            let mut newer_dirty_attr = published_attr.clone();
            newer_dirty_attr.size = 5;
            newer_dirty_attr.upload_state = MetaUploadState::Updating;
            newer_dirty_attr.content_epoch = published_attr.committed_content_epoch + 1;
            vfs.state
                .namespace
                .dirty_attrs
                .lock()
                .insert(ino, newer_dirty_attr.clone());
            vfs.state.namespace.attr_read_cache.lock().put(
                ino,
                newer_dirty_attr,
                ATTR_CACHE_TTL,
                Instant::now(),
            );
            vfs.state.local_dirty.pending_payloads.lock().insert(
                (ino, 0),
                PendingPayload {
                    data: Bytes::from_static(b"local"),
                    dirty: true,
                    reserved_object_id: None,
                    persisted_len: None,
                },
            );
            vfs.state
                .local_dirty
                .pending_payload_indexes
                .lock()
                .entry(ino)
                .or_default()
                .insert(0);
            vfs.state
                .local_dirty
                .pending_bytes
                .fetch_add(5, AtomicOrdering::Relaxed);

            vfs.refresh_inode_incarnation_state_from_attr(ino, &published_attr);

            assert!(
                vfs.has_pending_local_dirty_payloads_for_inode(ino),
                "ready metadata must not clear newer local payloads"
            );
            assert!(
                vfs.state.namespace.dirty_attrs.lock().contains_key(&ino),
                "ready metadata must not clear newer dirty attrs"
            );
            assert!(
                vfs.state.namespace.attr_read_cache.lock().contains(ino),
                "ready metadata must not drop newer cached attrs"
            );
        });
    }

    #[test]
    fn ready_remote_attr_supersedes_newer_dirty_attr_after_local_payloads_drain() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, meta) =
            make_unstarted_test_vfs(&tmp, "ready-remote-supersedes-drained-dirty-attr");
        let _guard = rt.enter();
        rt.block_on(async {
            let created = vfs
                .create(
                    ROOT_INO,
                    b"ready-remote-supersedes-drained-dirty-attr.txt",
                    1000,
                    1000,
                    0o644,
                )
                .expect("create file");
            let ino = created.ino;
            let published_payload = b"published winner";

            vfs.write(ino, 0, published_payload)
                .await
                .expect("write published payload");
            vfs.flush(ino).await.expect("flush published payload");
            let (published_epoch, published_blocks) =
                mark_all_overlay_objects_uploaded(&vfs, &meta, ino);
            publish_current_file_graph(&meta, ino, published_epoch, &published_blocks);
            vfs.cancel_pending_uploads_for_inode(ino);

            let published_attr = meta.get_attr(ino).expect("load published attr");
            let mut drained_dirty_attr = published_attr.clone();
            drained_dirty_attr.size = 5;
            drained_dirty_attr.upload_state = MetaUploadState::Updating;
            drained_dirty_attr.content_epoch = published_attr.committed_content_epoch + 1;
            vfs.state
                .namespace
                .dirty_attrs
                .lock()
                .insert(ino, drained_dirty_attr.clone());
            vfs.state.namespace.attr_read_cache.lock().put(
                ino,
                drained_dirty_attr,
                ATTR_CACHE_TTL,
                Instant::now(),
            );

            assert!(
                !vfs.has_pending_local_dirty_payloads_for_inode(ino),
                "setup should model a dirty attr whose local payloads already drained"
            );
            assert!(
                vfs.pending_uploads_for_inode(ino).is_empty(),
                "setup should have no pending uploads"
            );
            assert!(
                !vfs.live_extent_records_for_inode(ino).is_empty(),
                "setup should keep stale live extents before authoritative ready refresh"
            );
            assert!(
                !vfs.state.writer_stack.has_dirty_writers(ino),
                "setup should have no dirty writer-stack state"
            );
            assert!(
                vfs.state
                    .upload
                    .pending_epoch_finalizations
                    .lock()
                    .iter()
                    .any(|pending| pending.0 == ino),
                "setup should keep stale pending finalization before authoritative ready refresh"
            );

            vfs.refresh_inode_incarnation_state_from_attr(ino, &published_attr);

            assert!(
                !vfs.state.namespace.dirty_attrs.lock().contains_key(&ino),
                "ready metadata should clear newer dirty attrs once local payloads are drained"
            );
            assert!(
                !vfs.state.namespace.attr_read_cache.lock().contains(ino),
                "ready metadata should drop cached drained dirty attrs"
            );
        });
    }

    #[test]
    fn resolve_read_metadata_async_refreshes_drained_dirty_attr_from_ready_meta() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "resolve-refreshes-drained-dirty-attr");
        let _guard = rt.enter();
        rt.block_on(async {
            let created = vfs
                .create(
                    ROOT_INO,
                    b"resolve-refreshes-drained-dirty-attr.txt",
                    1000,
                    1000,
                    0o644,
                )
                .expect("create file");
            let ino = created.ino;
            let published_payload = b"published winner";

            vfs.write(ino, 0, published_payload)
                .await
                .expect("write published payload");
            vfs.flush(ino).await.expect("flush published payload");
            let (published_epoch, published_blocks) =
                mark_all_overlay_objects_uploaded(&vfs, &meta, ino);
            publish_current_file_graph(&meta, ino, published_epoch, &published_blocks);
            vfs.cancel_pending_uploads_for_inode(ino);

            let published_attr = meta.get_attr(ino).expect("load published attr");
            let mut drained_dirty_attr = published_attr.clone();
            drained_dirty_attr.size = 5;
            drained_dirty_attr.upload_state = MetaUploadState::Updating;
            drained_dirty_attr.content_epoch = published_attr.committed_content_epoch + 1;
            vfs.state
                .namespace
                .dirty_attrs
                .lock()
                .insert(ino, drained_dirty_attr.clone());
            vfs.state.namespace.attr_read_cache.lock().put(
                ino,
                drained_dirty_attr,
                ATTR_CACHE_TTL,
                Instant::now(),
            );
            let invalidator = Arc::new(RecordingReadPathKernelInvalidator::default());
            vfs.set_kernel_invalidator(invalidator.clone());

            let (resolved_attr, _) = vfs
                .resolve_read_metadata_async(ino, 0, published_payload.len() as u64)
                .await
                .expect("resolve published metadata");

            assert_eq!(
                resolved_attr.size, published_attr.size,
                "read resolution must refresh drained dirty attrs from authoritative ready metadata"
            );
            assert!(
                !vfs.state.namespace.dirty_attrs.lock().contains_key(&ino),
                "refresh should clear stale dirty attrs before serving the read"
            );
            assert_eq!(
                invalidator.snapshot(),
                Vec::<Ino>::new(),
                "read-path refresh must not call WinFSP kernel invalidation while a mounted syscall is in flight"
            );
        });
    }

    #[test]
    fn resolve_read_metadata_async_refreshes_drained_cached_pending_attr_from_ready_meta() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, meta) =
            make_unstarted_test_vfs(&tmp, "resolve-refreshes-drained-cached-pending-attr");
        let _guard = rt.enter();
        rt.block_on(async {
            let created = vfs
                .create(
                    ROOT_INO,
                    b"resolve-refreshes-drained-cached-pending-attr.txt",
                    1000,
                    1000,
                    0o644,
                )
                .expect("create file");
            let ino = created.ino;
            let published_payload = b"published winner";

            vfs.write(ino, 0, published_payload)
                .await
                .expect("write published payload");
            vfs.flush(ino).await.expect("flush published payload");
            let (published_epoch, published_blocks) =
                mark_all_overlay_objects_uploaded(&vfs, &meta, ino);
            publish_current_file_graph(&meta, ino, published_epoch, &published_blocks);
            vfs.cancel_pending_uploads_for_inode(ino);

            let published_attr = meta.get_attr(ino).expect("load published attr");
            let mut stale_cached_attr = published_attr.clone();
            stale_cached_attr.size = 5;
            stale_cached_attr.upload_state = MetaUploadState::Updating;
            stale_cached_attr.content_epoch = published_attr.committed_content_epoch + 1;
            vfs.state.namespace.attr_read_cache.lock().put(
                ino,
                stale_cached_attr,
                ATTR_CACHE_TTL,
                Instant::now(),
            );
            let invalidator = Arc::new(RecordingReadPathKernelInvalidator::default());
            vfs.set_kernel_invalidator(invalidator.clone());

            let (resolved_attr, _) = vfs
                .resolve_read_metadata_async(ino, 0, published_payload.len() as u64)
                .await
                .expect("resolve published metadata");

            assert_eq!(
                resolved_attr.size, published_attr.size,
                "read resolution must refresh drained cached pending attrs from authoritative ready metadata"
            );
            assert_eq!(
                vfs.state
                    .namespace
                    .attr_read_cache
                    .lock()
                    .get(ino, Instant::now())
                    .expect("cached attr should be repopulated from ready metadata")
                    .size,
                published_attr.size,
                "stale pending attr cache should be replaced with authoritative ready metadata"
            );
            assert_eq!(
                invalidator.snapshot(),
                Vec::<Ino>::new(),
                "read-path cache refresh must not call WinFSP kernel invalidation while a mounted syscall is in flight"
            );
        });
    }

    #[test]
    fn cached_attr_async_refreshes_drained_cached_attr_from_unpublished_meta() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, meta) =
            make_unstarted_test_vfs(&tmp, "resolve-refreshes-drained-unpublished-cached-attr");
        let _guard = rt.enter();
        rt.block_on(async {
            let created = vfs
                .create(
                    ROOT_INO,
                    b"resolve-refreshes-drained-unpublished-cached-attr.txt",
                    1000,
                    1000,
                    0o644,
                )
                .expect("create file");
            let ino = created.ino;
            let mut remote_attr = meta.get_attr(ino).expect("load remote attr");
            remote_attr.size = 0;
            remote_attr.upload_state = MetaUploadState::Updating;
            remote_attr.content_epoch = remote_attr.committed_content_epoch + 1;
            meta.set_attr(&remote_attr)
                .expect("persist unpublished remote attr");

            let mut stale_cached_attr = remote_attr.clone();
            stale_cached_attr.size = 5;
            vfs.state.namespace.attr_read_cache.lock().put(
                ino,
                stale_cached_attr,
                ATTR_CACHE_TTL,
                Instant::now(),
            );

            let resolved_attr = ReadMetadataResolver::new(&vfs, ino)
                .cached_attr_async()
                .await
                .expect("resolve cached attr")
                .expect("cached attr");

            assert_eq!(
                resolved_attr.size, remote_attr.size,
                "a drained local cache must not keep a private unpublished payload after restart"
            );
        });
    }

    #[test]
    fn resolve_read_metadata_async_reuses_dirty_attr_read_plan_when_local_dirty_exists() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, meta) =
            make_unstarted_test_vfs(&tmp, "read-metadata-dirty-plan-cache-bypass");
        let _guard = rt.enter();
        rt.block_on(async {
            let created = vfs
                .create(
                    ROOT_INO,
                    b"dirty-read-plan-cache-bypass.txt",
                    1000,
                    1000,
                    0o644,
                )
                .expect("create file");
            let ino = created.ino;
            let payload = vec![0x52_u8; 512 * 1024];

            vfs.write(ino, 0, &payload).await.expect("write payload");
            vfs.flush(ino).await.expect("flush durable local payload");

            let (content_epoch, blocks) = mark_all_overlay_objects_uploaded(&vfs, &meta, ino);
            publish_current_file_graph(&meta, ino, content_epoch, &blocks);
            vfs.state.namespace.attr_read_cache.lock().remove(ino);

            let mut dirty_attr = meta.get_attr(ino).expect("load published attr");
            dirty_attr.upload_state = MetaUploadState::Updating;
            dirty_attr.content_epoch = dirty_attr.content_epoch.saturating_add(1);
            vfs.state
                .namespace
                .dirty_attrs
                .lock()
                .insert(ino, dirty_attr);

            let (_, cached_slices) = vfs
                .resolve_read_metadata_async(ino, 0, 64 * 1024)
                .await
                .expect("resolve cached read plan");

            vfs.state.local_dirty.pending_payloads.lock().insert(
                (ino, 1),
                PendingPayload {
                    data: Bytes::copy_from_slice(&payload[64 * 1024..128 * 1024]),
                    dirty: true,
                    reserved_object_id: None,
                    persisted_len: None,
                },
            );
            vfs.state
                .local_dirty
                .pending_payload_indexes
                .lock()
                .entry(ino)
                .or_default()
                .insert(1);
            vfs.state
                .local_dirty
                .pending_bytes
                .fetch_add(64 * 1024, AtomicOrdering::Relaxed);

            let (_, local_dirty_slices) = vfs
                .resolve_read_metadata_async(ino, 64 * 1024, 64 * 1024)
                .await
                .expect("resolve while local dirty state is active");

            assert!(
                Arc::ptr_eq(&cached_slices, &local_dirty_slices),
                "active local dirty payloads should reuse the dirty-attr read-plan cache"
            );
        });
    }

    #[test]
    fn resolve_read_metadata_async_bypasses_dirty_attr_read_plan_when_writer_stack_exists() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, meta) = make_test_vfs(&tmp, "read-metadata-writer-stack-plan-cache-bypass");
        let _guard = rt.enter();
        rt.block_on(async {
            let created = vfs
                .create(
                    ROOT_INO,
                    b"writer-stack-read-plan-cache-bypass.txt",
                    1000,
                    1000,
                    0o644,
                )
                .expect("create file");
            let ino = created.ino;
            let payload = vec![0x53_u8; 512 * 1024];

            vfs.write(ino, 0, &payload).await.expect("write payload");
            vfs.flush(ino).await.expect("flush durable local payload");

            let (content_epoch, blocks) = mark_all_overlay_objects_uploaded(&vfs, &meta, ino);
            publish_current_file_graph(&meta, ino, content_epoch, &blocks);
            vfs.state.namespace.attr_read_cache.lock().remove(ino);

            let mut dirty_attr = meta.get_attr(ino).expect("load published attr");
            dirty_attr.upload_state = MetaUploadState::Updating;
            dirty_attr.content_epoch = dirty_attr.content_epoch.saturating_add(1);
            vfs.state
                .namespace
                .dirty_attrs
                .lock()
                .insert(ino, dirty_attr.clone());

            let (_, cached_slices) = vfs
                .resolve_read_metadata_async(ino, 0, 64 * 1024)
                .await
                .expect("resolve cached read plan");

            let fh = vfs
                .open_file(ino, OpenFlags::RDWR, false)
                .expect("open file");
            vfs.write_fh(fh, ino, 64 * 1024, b"writer-stack-dirty")
                .await
                .expect("stage writer-stack dirty bytes");

            dirty_attr.size = dirty_attr.size.max(64 * 1024 + 18);
            vfs.state
                .namespace
                .dirty_attrs
                .lock()
                .insert(ino, dirty_attr);

            assert!(
                vfs.state.writer_stack.has_dirty_writers(ino),
                "setup should leave active writer-stack state"
            );

            let (_, bypassed_slices) = vfs
                .resolve_read_metadata_async(ino, 64 * 1024, 64 * 1024)
                .await
                .expect("resolve while writer-stack state is active");

            assert!(
                !Arc::ptr_eq(&cached_slices, &bypassed_slices),
                "active writer-stack state must bypass the dirty-attr read-plan cache"
            );

            vfs.release_fh(fh).await.expect("release file handle");
        });
    }

    #[test]
    fn getattr_unchecked_prefers_dirty_attr_over_cached_attr() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (_rt, vfs, meta) = make_test_vfs(&tmp, "getattr-dirty-over-cache");
        let created = vfs
            .create(ROOT_INO, b"getattr-dirty-over-cache.txt", 1000, 1000, 0o644)
            .expect("create file");
        let ino = created.ino;

        let mut cached_attr = meta.get_attr(ino).expect("load cached attr baseline");
        cached_attr.size = 1;
        vfs.state.namespace.attr_read_cache.lock().put(
            ino,
            cached_attr,
            ATTR_CACHE_TTL,
            Instant::now(),
        );

        let mut dirty_attr = meta.get_attr(ino).expect("load dirty attr baseline");
        dirty_attr.size = 7;
        vfs.state
            .namespace
            .dirty_attrs
            .lock()
            .insert(ino, dirty_attr);

        let resolved_attr = vfs.getattr_unchecked(ino).expect("getattr_unchecked");
        assert_eq!(resolved_attr.size, 7);
    }

    #[test]
    fn cache_attr_skips_deleted_inode_tombstones() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (_rt, vfs, _meta) = make_test_vfs(&tmp, "cache-attr-deleted");
        let ino = 9_201;
        let mut attr = InodeAttr::new_file(ino, ROOT_INO, 1000, 1000, 0o644);
        attr.upload_state = MetaUploadState::Updating;
        attr.content_epoch = attr.committed_content_epoch + 1;

        vfs.mark_inode_deleted_for_uploads(ino);
        ReadMetadataResolver::new(&vfs, ino).cache_attr(&attr);

        assert!(
            !vfs.state.namespace.attr_read_cache.lock().contains(ino),
            "deleted inode tombstones must reject late attr-cache fills"
        );
    }

    #[test]
    fn getattr_unchecked_rejects_cached_pending_attr_after_inode_delete() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (_rt, vfs, meta) = make_test_vfs(&tmp, "getattr-stale-cache-delete");
        let created = vfs
            .create(
                ROOT_INO,
                b"getattr-stale-cache-delete.txt",
                1000,
                1000,
                0o644,
            )
            .expect("create file");
        let ino = created.ino;
        let mut cached_attr = meta.get_attr(ino).expect("load attr");
        cached_attr.upload_state = MetaUploadState::Updating;
        cached_attr.content_epoch = cached_attr.committed_content_epoch + 1;
        vfs.state.namespace.attr_read_cache.lock().put(
            ino,
            cached_attr,
            ATTR_CACHE_TTL,
            Instant::now(),
        );
        meta.remove_attr(ino).expect("remove inode attr");

        let err = vfs
            .getattr_unchecked(ino)
            .expect_err("stale pending cache should not hide deleted metadata");

        assert!(matches!(
            err,
            VfsError::Meta(MetaError::InodeNotFound(found)) if found == ino
        ));
        assert!(!vfs.state.namespace.attr_read_cache.lock().contains(ino));
    }

    fn seed_pending_read_state(vfs: &StudioVfs, ino: Ino) -> InodeAttr {
        let mut cached_attr = InodeAttr::new_file(ino, ROOT_INO, 1000, 1000, 0o644);
        cached_attr.size = 5;
        vfs.state.local_dirty.pending_payloads.lock().insert(
            (ino, 0),
            PendingPayload {
                data: Bytes::from_static(b"stale"),
                dirty: true,
                reserved_object_id: None,
                persisted_len: None,
            },
        );
        vfs.state
            .local_dirty
            .pending_payload_indexes
            .lock()
            .entry(ino)
            .or_default()
            .insert(0);
        vfs.state
            .local_dirty
            .pending_bytes
            .fetch_add(5, AtomicOrdering::Relaxed);
        vfs.refresh_inode_incarnation_state_from_attr(ino, &cached_attr);
        cached_attr
    }

    #[test]
    fn stale_metadata_preserves_open_orphan_until_last_release() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "stale-open-orphan");
        let _guard = rt.enter();
        rt.block_on(async {
            let name = b"open-orphan";
            let ino = vfs.create(ROOT_INO, name, 0, 0, 0o644).unwrap().ino;
            let fh = vfs.open_file(ino, OpenFlags::RDWR, false).unwrap();
            vfs.write(ino, 0, b"payload").await.unwrap();
            vfs.flush(ino).await.unwrap();
            vfs.unlink(ROOT_INO, name).unwrap();
            let mut data = [0; 7];
            assert_eq!(vfs.read_into_fh(fh, ino, 0, &mut data).await.unwrap(), 7);
            assert_eq!(&data, b"payload");

            // Model metadata disappearing before the open handle is released.
            meta.remove_attr(ino).unwrap();
            vfs.invalidate_attr_read_cache([ino]);
            assert!(matches!(
                vfs.getattr(ino),
                Err(VfsError::Meta(MetaError::InodeNotFound(found))) if found == ino
            ));
            assert!(matches!(
                vfs.resolve_read_metadata_async(ino, 0, 7).await,
                Err(VfsError::Meta(MetaError::InodeNotFound(found))) if found == ino
            ));

            // A lookup already past the cache probes can miss after a writer
            // has installed newer local state. Only its cached attr is stale.
            let resolver = ReadMetadataResolver::new(&vfs, ino);
            let attr = seed_pending_read_state(&vfs, ino);
            vfs.state
                .namespace
                .dirty_attrs
                .lock()
                .insert(ino, attr.clone());
            vfs.state.namespace.attr_read_cache.lock().put(
                ino,
                attr,
                ATTR_CACHE_TTL,
                Instant::now(),
            );
            assert!(matches!(
                resolver.load_attr_from_meta().await,
                Err(VfsError::Meta(MetaError::InodeNotFound(found))) if found == ino
            ));
            assert!(!vfs.state.namespace.attr_read_cache.lock().contains(ino));
            assert_eq!(vfs.getattr(ino).unwrap().size, 5);
            assert!(vfs.has_pending_local_dirty_payloads_for_inode(ino));
            assert!(
                vfs.state
                    .incarnation
                    .inode_incarnations
                    .lock()
                    .contains_key(&ino)
            );
            assert!(!vfs.live_extent_records_for_inode(ino).is_empty());
            vfs.release_fh(fh).await.unwrap();
            assert!(vfs.live_extent_records_for_inode(ino).is_empty());
            assert!(!vfs.has_pending_local_dirty_payloads_for_inode(ino));
            assert!(vfs.peek_dirty_attr(ino).is_none());
            assert!(
                !vfs.state
                    .incarnation
                    .inode_incarnations
                    .lock()
                    .contains_key(&ino)
            );
        });
    }

    #[test]
    fn stale_metadata_preserves_orphan_while_last_release_waits_for_read() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "stale-closing-orphan");
        let _guard = rt.enter();
        rt.block_on(async {
            let name = b"closing-orphan";
            let ino = vfs.create(ROOT_INO, name, 0, 0, 0o644).unwrap().ino;
            let fh = vfs.open_file(ino, OpenFlags::RDWR, false).unwrap();
            vfs.write(ino, 0, b"payload").await.unwrap();
            vfs.flush(ino).await.unwrap();
            vfs.unlink(ROOT_INO, name).unwrap();
            meta.remove_attr(ino).unwrap();
            vfs.invalidate_attr_read_cache([ino]);

            let read = vfs
                .state
                .file_session
                .enter_op(ino, FileSessionOperation::Read)
                .await;
            let mut release = std::pin::pin!(vfs.release_fh(fh));
            assert!(futures::poll!(&mut release).is_pending());
            assert_eq!(vfs.handle_table.open_count(ino), 0);
            assert!(matches!(
                vfs.getattr(ino),
                Err(VfsError::Meta(MetaError::InodeNotFound(found))) if found == ino
            ));
            assert!(!vfs.live_extent_records_for_inode(ino).is_empty());
            drop(read);
            tokio::time::timeout(Duration::from_secs(5), release)
                .await
                .unwrap()
                .unwrap();
            assert!(vfs.live_extent_records_for_inode(ino).is_empty());
        });
    }

    #[test]
    fn stale_cleanup_resumes_after_deferred_last_release() {
        // Observe the exact wakeup, before the release task can drop any more guards.
        struct CleanupProbe {
            vfs: Arc<StudioVfs>,
            ino: Ino,
            result: tokio::sync::mpsc::UnboundedSender<bool>,
        }
        impl std::task::Wake for CleanupProbe {
            fn wake(self: Arc<Self>) {
                // Probe ownership with a fresh marker after the release consumed its own.
                self.vfs.handle_table.mark_orphan(self.ino);
                let _ = self
                    .result
                    .send(self.vfs.handle_table.begin_stale_cleanup(self.ino));
            }
        }

        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "stale-deferred-orphan");
        let _guard = rt.enter();
        rt.block_on(async {
            let name = b"deferred-orphan";
            let ino = vfs.create(ROOT_INO, name, 0, 0, 0o644).unwrap().ino;
            let fh = vfs.open_file(ino, OpenFlags::RDWR, false).unwrap();
            vfs.write(ino, 0, b"payload").await.unwrap();
            vfs.flush(ino).await.unwrap();
            vfs.unlink(ROOT_INO, name).unwrap();
            meta.remove_attr(ino).unwrap();
            vfs.invalidate_attr_read_cache([ino]);

            let read = vfs
                .state
                .file_session
                .enter_op(ino, FileSessionOperation::Read)
                .await;
            let outcome = vfs.release_fh_with_deferred_last_handle_barrier(fh, rt.handle());
            assert!(outcome.closed_last_handle);
            assert!(matches!(
                vfs.getattr(ino),
                Err(VfsError::Meta(MetaError::InodeNotFound(found))) if found == ino
            ));
            assert!(!vfs.live_extent_records_for_inode(ino).is_empty());
            let (result, mut observed) = tokio::sync::mpsc::unbounded_channel();
            let waker = std::task::Waker::from(Arc::new(CleanupProbe {
                vfs: Arc::clone(&vfs),
                ino,
                result,
            }));
            let mut waiter = std::pin::pin!(vfs.wait_for_deferred_release_inflight(ino));
            assert!(
                waiter
                    .as_mut()
                    .poll(&mut std::task::Context::from_waker(&waker))
                    .is_pending()
            );
            drop(read);
            let cleanup = tokio::time::timeout(Duration::from_secs(5), observed.recv())
                .await
                .expect("deferred release must wake the waiter");
            assert!(vfs.live_extent_records_for_inode(ino).is_empty());
            assert_eq!(
                cleanup,
                Some(true),
                "last release still owns the inode at wakeup"
            );
        });
    }

    #[test]
    fn resolve_read_metadata_async_clears_stale_runtime_state_when_inode_is_missing() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta) = make_test_vfs(&tmp, "read-metadata-stale-cache-missing-ino");
        let _guard = rt.enter();
        rt.block_on(async {
            let ino = 9_001;
            seed_pending_read_state(&vfs, ino);
            vfs.handle_table.mark_orphan(ino);

            let err = vfs
                .resolve_read_metadata_async(ino, 0, 16)
                .await
                .expect_err("missing inode should fail");

            assert!(matches!(
                err,
                VfsError::Meta(MetaError::InodeNotFound(found)) if found == ino
            ));
            assert!(!vfs.state.namespace.attr_read_cache.lock().contains(ino));
            assert!(!vfs.state.namespace.dirty_attrs.lock().contains_key(&ino));
            assert!(
                !vfs.state
                    .local_dirty
                    .pending_payloads
                    .lock()
                    .contains_key(&(ino, 0))
            );
            assert!(
                !vfs.state
                    .incarnation
                    .inode_incarnations
                    .lock()
                    .contains_key(&ino)
            );
            assert!(!vfs.handle_table.take_orphan(ino));
        });
    }

    #[test]
    fn getattr_unchecked_clears_stale_runtime_state_when_inode_is_missing() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (_rt, vfs, _meta) = make_test_vfs(&tmp, "getattr-stale-runtime-missing-ino");
        let ino = 9_101;
        seed_pending_read_state(&vfs, ino);
        vfs.handle_table.mark_orphan(ino);

        let err = vfs
            .getattr_unchecked(ino)
            .expect_err("missing inode should fail");

        assert!(matches!(
            err,
            VfsError::Meta(MetaError::InodeNotFound(found)) if found == ino
        ));
        assert!(!vfs.state.namespace.attr_read_cache.lock().contains(ino));
        assert!(!vfs.state.namespace.dirty_attrs.lock().contains_key(&ino));
        assert!(
            !vfs.state
                .local_dirty
                .pending_payloads
                .lock()
                .contains_key(&(ino, 0))
        );
        assert!(
            !vfs.state
                .incarnation
                .inode_incarnations
                .lock()
                .contains_key(&ino)
        );
        assert!(!vfs.handle_table.take_orphan(ino));
    }

    #[test]
    fn prefetch_read_context_from_attr_uses_pending_content_epoch() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta) = make_test_vfs(&tmp, "prefetch-read-context-pending-epoch");
        let _guard = rt.enter();
        rt.block_on(async {
            let created = vfs
                .create(ROOT_INO, b"prefetch-pending-epoch.bin", 1000, 1000, 0o644)
                .expect("create file");
            vfs.write(created.ino, 0, b"pending epoch")
                .await
                .expect("stage dirty write");

            let pending_attr = vfs.getattr(created.ino).expect("load pending attr");
            let expected_pending_epoch = vfs
                .refresh_inode_incarnation_state_from_attr(created.ino, &pending_attr)
                .pending_incarnation
                .as_ref()
                .map(|pending| pending.content_epoch);
            let read_context = vfs.prefetch_read_context_from_attr(created.ino, &pending_attr);

            assert!(expected_pending_epoch.is_some());
            assert_eq!(read_context.pending_content_epoch, expected_pending_epoch);
            assert_eq!(read_context.size, pending_attr.size);
        });
    }

    #[test]
    fn committed_local_cache_hit_uses_direct_backend_read_path() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, mut vfs, _meta) = make_unstarted_test_vfs(&tmp, "assemble-read-plan-written");
        let inner = vfs.local_payload_backend.clone();
        let counting_backend = Arc::new(CountingLocalPayloadBackend::new(inner));
        Arc::get_mut(&mut vfs)
            .expect("unstarted test VFS should be uniquely owned")
            .local_payload_backend = counting_backend.clone();
        rt.block_on(async {
            let object_id = 0xCC77;
            vfs.payload_store_put_async(object_id, Bytes::from_static(b"0123456789"), false)
                .await
                .expect("payload store put");

            let mut payload = PayloadRef::new_full(object_id, 10);
            payload.offset = 2;
            payload.length = 4;
            let segments = vec![ReadSegment {
                range: read_range(0, 4),
                source: ReadSegmentSource::Base { payload },
            }];
            let mut buffer = [0_u8; 4];
            counting_backend.reset_counters();
            let written = DataReader::new(&vfs, ROOT_INO, 0, buffer.len() as u64, None, None)
                .assemble_into(&segments, &mut buffer)
                .await
                .expect("assemble data reader output");
            assert_eq!(written, 4);
            let counters = vfs.runtime_stats_snapshot().cache.counters;
            assert_eq!(counters["direct_read_bytes"].value, 4);
            assert_eq!(
                counters["direct_read_calls"].value,
                counting_backend.read_into_calls()
            );
            assert_eq!(&buffer, b"2345");
            assert_eq!(
                counting_backend.get_calls(),
                0,
                "committed local hits should stay on direct partial read_into()"
            );
            assert!(
                counting_backend.read_into_calls() > 0,
                "committed local hits should use direct partial read_into()"
            );
        });
    }

    #[test]
    fn local_schedule_serial_extents_respect_source_and_offsets() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta, backend) = gated_test_vfs(&tmp, "serial-extents");
        backend.put(71, b"0123456789", false).unwrap();
        let segments: Vec<_> = [1, 3, 5, 7, 0]
            .into_iter()
            .enumerate()
            .map(|(i, start)| {
                let pos = 100 + i as u64 * 2;
                ReadSegment {
                    range: read_range(pos, pos + 2),
                    source: if i < 2 {
                        ReadSegmentSource::LocalPayload {
                            object_id: 71,
                            data_offset: start,
                        }
                    } else {
                        ReadSegmentSource::PendingExtent {
                            object_id: 71,
                            block_offset: start,
                        }
                    },
                }
            })
            .collect();
        let mut out = [0; 10];
        let reader = DataReader::new(&vfs, ROOT_INO, 100, 10, None, None);
        assert_eq!(
            rt.block_on(reader.assemble_into(&segments, &mut out))
                .unwrap(),
            10
        );
        assert_eq!(&out, b"1234567801");
        assert_eq!(backend.read_into_calls(), 3);
        assert_eq!(
            vfs.runtime_stats_snapshot().cache.counters["direct_read_bytes"].value,
            10
        );
    }

    #[test]
    fn local_schedule_single_object_demand_still_fans_out_across_runs() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta, backend) = gated_test_vfs(&tmp, "packed-demand");
        let half = super::PARALLEL_LOCAL_READ_MIN_BYTES / 2;
        let mut data = vec![1; half * 2];
        data[half..].fill(2);
        backend.put(72, &data, false).unwrap();
        let segments = [0, half].map(|start| {
            let mut payload = PayloadRef::new_full(72, half as u32);
            payload.offset = (half - start) as u32;
            ReadSegment {
                range: read_range(start as u64, (start + half) as u64),
                source: ReadSegmentSource::Base { payload },
            }
        });
        rt.block_on(DataReader::fetch_missing_remote_blocks(&vfs, &segments))
            .unwrap();
        let mut out = vec![0; data.len()];
        let reader = DataReader::new(&vfs, ROOT_INO, 0, out.len() as u64, None, None);
        rt.block_on(reader.assemble_into(&segments, &mut out))
            .unwrap();
        data.rotate_left(half);
        assert_eq!(out, data);
        assert_eq!(backend.read_into_calls(), 2);
        assert_eq!(backend.read_thread_count(), 2);
        assert_eq!(backend.contains_gate.entered(), 0);
    }

    #[test]
    fn local_schedule_prefetch_probes_and_advises_local_object_once() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta, backend) = gated_test_vfs(&tmp, "local-advice");
        backend.put(73, b"abc", false).unwrap();
        let segments = [ReadSegment {
            range: read_range(0, 3),
            source: ReadSegmentSource::Base {
                payload: PayloadRef::new_full(73, 3),
            },
        }];
        assert!(
            rt.block_on(DataReader::fetch_remote_blocks(
                &vfs,
                &segments,
                RemoteFetchMode::BestEffortPrefetch
            ))
            .unwrap()
        );
        assert_eq!(backend.advise_will_need_calls(), 1);
        assert_eq!(backend.contains_gate.entered(), 1);
    }

    #[test]
    fn local_schedule_skips_planning_below_either_minimum() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta, _) = gated_test_vfs(&tmp, "skip-plan");
        let mut out = vec![0; super::PARALLEL_LOCAL_READ_MIN_BYTES];
        let segments = [0, 1].map(|i| ReadSegment {
            range: read_range(i, i + 1),
            source: ReadSegmentSource::PendingExtent {
                object_id: i,
                block_offset: 0,
            },
        });
        PLANS.set(0);
        rt.block_on(DataReader::read_committed_local_runs_concurrently(
            &vfs,
            0,
            &segments,
            &mut out[..2],
        ));
        rt.block_on(DataReader::read_committed_local_runs_concurrently(
            &vfs,
            0,
            &segments[..1],
            &mut out,
        ));
        assert_eq!(PLANS.get(), 0);
    }

    thread_local! {
        pub(super) static PLANS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    #[test]
    fn committed_adjacent_local_segments_use_one_backend_read() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, mut vfs, _meta) = make_unstarted_test_vfs(&tmp, "assemble-adjacent-read-plan");
        let inner = vfs.local_payload_backend.clone();
        let counting_backend = Arc::new(CountingLocalPayloadBackend::new(inner));
        Arc::get_mut(&mut vfs)
            .expect("unstarted test VFS should be uniquely owned")
            .local_payload_backend = counting_backend.clone();
        rt.block_on(async {
            let object_id = 0xACED;
            vfs.payload_store_put_async(object_id, Bytes::from_static(b"0123456789"), false)
                .await
                .expect("payload store put");

            let mut first = PayloadRef::new_full(object_id, 10);
            first.offset = 2;
            first.length = 2;
            let mut second = PayloadRef::new_full(object_id, 10);
            second.offset = 4;
            second.length = 3;
            let segments = vec![
                ReadSegment {
                    range: read_range(0, 2),
                    source: ReadSegmentSource::Base { payload: first },
                },
                ReadSegment {
                    range: read_range(2, 5),
                    source: ReadSegmentSource::Base { payload: second },
                },
            ];
            let mut buffer = [0_u8; 5];
            counting_backend.reset_counters();
            let written = DataReader::new(&vfs, ROOT_INO, 0, buffer.len() as u64, None, None)
                .assemble_into(&segments, &mut buffer)
                .await
                .expect("assemble data reader output");

            assert_eq!(written, 5);
            assert_eq!(&buffer, b"23456");
            assert_eq!(
                counting_backend.get_calls(),
                0,
                "adjacent committed local hits should stay on direct partial read_into()"
            );
            assert_eq!(
                counting_backend.read_into_calls(),
                1,
                "adjacent committed local hits for the same object should coalesce into one backend read"
            );
        });
    }

    #[test]
    fn multi_object_committed_read_fans_out_and_keeps_fallback() {
        const OBJECT_LEN: usize = 1024 * 1024;
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, mut vfs, _meta) = make_unstarted_test_vfs(&tmp, "assemble-concurrent-runs");
        let inner = vfs.local_payload_backend.clone();
        let counting_backend = Arc::new(CountingLocalPayloadBackend::new(inner));
        Arc::get_mut(&mut vfs)
            .expect("unstarted test VFS should be uniquely owned")
            .local_payload_backend = counting_backend.clone();
        let _guard = rt.enter();
        rt.block_on(async {
            let object_ids = [0xD001_u64, 0xD002, 0xD003];
            let fixtures: Vec<Vec<u8>> = object_ids
                .iter()
                .enumerate()
                .map(|(i, _)| {
                    (0..OBJECT_LEN + 16)
                        .map(|byte| ((byte + i * 37) % 251) as u8)
                        .collect()
                })
                .collect();
            for (object_id, data) in object_ids.iter().zip(&fixtures) {
                vfs.local_payload_backend()
                    .put(*object_id, data, false)
                    .expect("persist local payload");
            }
            // The middle object is only in the upload stage, so its run must fall
            // back to the serial path after the concurrent pass misses it.
            vfs.cached_store()
                .link_upload_stage_batch(&[object_ids[1]])
                .expect("link payload into upload stage");
            vfs.payload_store_remove_async(object_ids[1])
                .await
                .expect("evict primary local payload");

            let segments: Vec<ReadSegment> = object_ids
                .iter()
                .enumerate()
                .map(|(i, object_id)| {
                    let mut payload = PayloadRef::new_full(*object_id, OBJECT_LEN as u32);
                    payload.offset = 16;
                    payload.length = OBJECT_LEN as u32;
                    ReadSegment {
                        range: read_range((i * OBJECT_LEN) as u64, ((i + 1) * OBJECT_LEN) as u64),
                        source: ReadSegmentSource::Base { payload },
                    }
                })
                .collect();
            let mut buffer = vec![0_u8; OBJECT_LEN * 3];
            counting_backend.reset_counters();
            let written = DataReader::new(&vfs, ROOT_INO, 0, buffer.len() as u64, None, None)
                .assemble_into(&segments, &mut buffer)
                .await
                .expect("assemble data reader output");

            assert_eq!(written, buffer.len());
            for (i, data) in fixtures.iter().enumerate() {
                assert!(
                    buffer[i * OBJECT_LEN..(i + 1) * OBJECT_LEN] == data[16..],
                    "object {i} bytes must land in order"
                );
            }
            // Serial would issue 3 backend reads; the concurrent pass issues 3 and
            // the missed middle run is re-read serially before the stage fallback.
            assert_eq!(counting_backend.read_into_calls(), 4);
            assert_eq!(
                counting_backend.read_thread_count(),
                3,
                "each run must be read on its own thread"
            );
        });
    }

    #[test]
    fn published_resident_file_read_fans_out_across_block_objects() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, mut vfs, meta) = make_unstarted_test_vfs(&tmp, "published-resident-fan-out");
        let inner = vfs.local_payload_backend.clone();
        let counting_backend = Arc::new(CountingLocalPayloadBackend::new(inner));
        Arc::get_mut(&mut vfs)
            .expect("unstarted test VFS should be uniquely owned")
            .local_payload_backend = counting_backend.clone();
        let _guard = rt.enter();
        rt.block_on(async {
            let block_len = DEFAULT_BLOCK_SIZE as usize;
            let created = vfs
                .create(ROOT_INO, b"published-resident-fan-out.bin", 0, 0, 0o644)
                .expect("create test file");
            let ino = created.ino;
            let object_ids = [0xE001_u64, 0xE002];
            let fixtures: Vec<Vec<u8>> = (0..object_ids.len())
                .map(|i| {
                    (0..block_len)
                        .map(|byte| ((byte + i * 53) % 241) as u8)
                        .collect()
                })
                .collect();

            let mut staged_attr = meta.get_attr(ino).expect("load staged attr");
            staged_attr.size = (block_len * 2) as u64;
            staged_attr.committed_size = staged_attr.size;
            staged_attr.upload_state = MetaUploadState::Ready;
            meta.set_attr(&staged_attr).expect("persist committed attr");
            for (i, (object_id, data)) in object_ids.iter().zip(&fixtures).enumerate() {
                vfs.local_payload_backend()
                    .put(*object_id, data, false)
                    .expect("persist resident payload");
                meta.stage_payload_slice(
                    ino,
                    i as u32,
                    &PayloadRef::new_full(*object_id, DEFAULT_BLOCK_SIZE),
                )
                .expect("stage published payload");
            }

            let cache_io_before = vfs
                .state
                .metrics
                .local_cache_io_calls
                .load(AtomicOrdering::Relaxed);
            counting_backend.reset_counters();
            let read = vfs
                .read(ino, 0, (block_len * 2) as u32)
                .await
                .expect("read resident file");

            assert_eq!(read.len(), block_len * 2);
            assert!(read[..block_len] == fixtures[0][..]);
            assert!(read[block_len..] == fixtures[1][..]);
            assert_eq!(counting_backend.read_into_calls(), 2);
            assert_eq!(
                vfs.state
                    .metrics
                    .local_cache_io_calls
                    .load(AtomicOrdering::Relaxed)
                    - cache_io_before,
                1,
                "one fan-out is one local cache io section"
            );
            assert_eq!(
                counting_backend.read_thread_count(),
                2,
                "published Base runs of one request must be read concurrently"
            );
        });
    }

    #[test]
    fn unpublished_local_file_read_fans_out_across_pending_extents_and_base() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, mut vfs, meta) = make_unstarted_test_vfs(&tmp, "pending-extent-fan-out");
        let inner = vfs.local_payload_backend.clone();
        let counting_backend = Arc::new(CountingLocalPayloadBackend::new(inner));
        Arc::get_mut(&mut vfs)
            .expect("unstarted test VFS should be uniquely owned")
            .local_payload_backend = counting_backend.clone();
        let _guard = rt.enter();
        rt.block_on(async {
            let block_len = DEFAULT_BLOCK_SIZE as usize;
            let created = vfs
                .create(ROOT_INO, b"pending-extent-fan-out.bin", 0, 0, 0o644)
                .expect("create test file");
            let ino = created.ino;
            // Blocks 0 and 1 are unpublished pending extents; block 1 only has an
            // upload-stage copy, so it must fall back. Block 2 is a committed run.
            let object_ids = [0xF001_u64, 0xF002, 0xF003];
            let fixtures: Vec<Vec<u8>> = (0..object_ids.len())
                .map(|i| {
                    (0..block_len)
                        .map(|byte| ((byte + i * 71) % 239) as u8)
                        .collect()
                })
                .collect();
            for (object_id, data) in object_ids.iter().zip(&fixtures) {
                vfs.local_payload_backend()
                    .put(*object_id, data, false)
                    .expect("persist local payload");
            }
            vfs.cached_store()
                .link_upload_stage_batch(&[object_ids[1]])
                .expect("link payload into upload stage");
            vfs.payload_store_remove_async(object_ids[1])
                .await
                .expect("evict primary local payload");

            let mut staged_attr = meta.get_attr(ino).expect("load staged attr");
            staged_attr.size = (block_len * 3) as u64;
            staged_attr.committed_size = staged_attr.size;
            staged_attr.upload_state = MetaUploadState::Updating;
            staged_attr.committed_content_epoch = 1;
            staged_attr.content_epoch = 2;
            meta.set_attr(&staged_attr).expect("persist staged attr");
            for (i, object_id) in object_ids.iter().enumerate() {
                meta.stage_payload_slice(
                    ino,
                    i as u32,
                    &PayloadRef::new_full(*object_id, DEFAULT_BLOCK_SIZE),
                )
                .expect("persist payload slice");
            }
            for (i, object_id) in object_ids.iter().take(2).enumerate() {
                vfs.state.incarnation.live_extent_records.lock().insert(
                    (ino, i as u32),
                    crate::vfs::overlay::ExtentRecordId {
                        object_id: *object_id,
                        content_epoch: staged_attr.content_epoch,
                    },
                );
            }
            let resolved_slices = meta
                .lookup_regular_file_slices(ino, 0, (block_len * 3) as u64)
                .expect("resolve slice snapshot");
            let reader = DataReader::new(
                &vfs,
                ino,
                0,
                (block_len * 3) as u64,
                Some(staged_attr.content_epoch),
                Some(resolved_slices.as_slice()),
            );
            let segments = reader.build_segments().await.expect("build segments");
            assert_eq!(
                segments
                    .iter()
                    .filter(|segment| matches!(
                        segment.source,
                        ReadSegmentSource::PendingExtent { .. }
                    ))
                    .count(),
                2,
                "setup must produce pending-extent segments: {segments:?}"
            );
            assert!(
                segments
                    .iter()
                    .any(|segment| matches!(segment.source, ReadSegmentSource::Base { .. })),
                "setup must keep one committed segment: {segments:?}"
            );

            counting_backend.reset_counters();
            let mut buffer = vec![0_u8; block_len * 3];
            let written = reader
                .read_into(&mut buffer)
                .await
                .expect("read unpublished file");

            assert_eq!(written, buffer.len());
            for (i, data) in fixtures.iter().enumerate() {
                assert!(
                    buffer[i * block_len..(i + 1) * block_len] == data[..],
                    "block {i} bytes must land in order"
                );
            }
            // 3 concurrent reads plus the serial retry of the staged-only extent.
            assert_eq!(counting_backend.read_into_calls(), 4);
            assert_eq!(
                counting_backend.read_thread_count(),
                3,
                "pending extents and committed runs must share one fan-out"
            );
        });
    }

    #[test]
    fn data_reader_prefers_local_unpublished_bytes_over_published_base() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, meta) = make_test_vfs(&tmp, "data-reader-dirty-over-base");
        rt.block_on(async {
            let attr = vfs
                .create(ROOT_INO, b"data-reader-dirty-over-base.bin", 0, 0, 0o644)
                .expect("create test file");
            let ino = attr.ino;
            let object_id = 0xDADA;
            vfs.payload_store_put_async(object_id, Bytes::from_static(b"abcdefgh"), false)
                .await
                .expect("seed committed payload object");

            let mut staged_attr = meta.get_attr(ino).expect("load staged attr");
            staged_attr.size = 8;
            staged_attr.committed_size = 8;
            staged_attr.upload_state = MetaUploadState::Ready;
            meta.set_attr(&staged_attr).expect("persist committed attr");
            meta.stage_payload_slice(ino, 0, &PayloadRef::new_partial(object_id, 8))
                .expect("persist committed payload slice");

            vfs.write(ino, 2, b"XY").await.expect("stage dirty patch");

            let (resolved_attr, resolved_slices) = vfs
                .resolve_read_metadata_async(ino, 0, 8)
                .await
                .expect("resolve read metadata");
            let read_context = ReadRequestContext::from_attr(&vfs, ino, resolved_attr);
            let mut buffer = [0_u8; 8];

            let written = DataReader::new(
                &vfs,
                ino,
                0,
                8,
                read_context.pending_content_epoch,
                Some(resolved_slices.as_ref()),
            )
            .read_into(&mut buffer)
            .await
            .expect("read via data reader");

            assert_eq!(written, 8);
            assert_eq!(&buffer, b"abXYefgh");
        });
    }

    #[test]
    fn pending_descriptor_selection_recovers_partial_boundary_blocks_in_one_snapshot() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (_rt, vfs, _) = make_unstarted_test_vfs(&tmp, "pending-range");
        let size = vfs.block_size;
        let store = vfs.cached_store();
        for index in 0..4 {
            store.submit_upload(41, index * u64::from(size), 100 + index, 2);
        }
        store.submit_upload(41, u64::from(size), 201, 3);
        let spans = [1, 2].map(|index| ResolvedSliceSpan {
            chunk_id: ChunkId(0),
            range: SliceRange::new(index * size, (index + 1) * size).unwrap(),
            source: ResolvedSliceSource::Overlay,
            slice_id: None,
            slice_order: None,
            payload: Some(PayloadRef::new_full(100 + u64::from(index), size)),
        });
        let requested = read_range(u64::from(size) + 7, 2 * u64::from(size) + 9);
        let snapshots = || {
            store
                .cache_pipeline_metrics()
                .upload_queue
                .snapshot_pending_calls
        };
        let before = snapshots();
        let mut catalog = None;
        let blocks = [1, 2];
        for (position, expected) in [101, 102].into_iter().enumerate() {
            let source = DataReader::resolve_pending_overlay_block_source(
                &vfs,
                41,
                &blocks[position..],
                Some(2),
                Some(&spans),
                &mut catalog,
                requested,
            );
            assert!(
                matches!(source, Some(super::PendingOverlayBlockSource::Extent(id)) if id == expected)
            );
            assert_eq!(catalog.as_ref().unwrap().ops_for_inode(41).len(), 3);
        }
        assert_eq!(snapshots() - before, 1);
    }

    #[test]
    fn prepared_pending_extent_read_uses_resolved_slice_snapshot() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, meta) = make_test_vfs(&tmp, "pending-extent-prepared-snapshot");
        rt.block_on(async {
            let attr = vfs
                .create(ROOT_INO, b"pending-extent-prepared-snapshot.bin", 0, 0, 0o644)
                .expect("create test file");
            let ino = attr.ino;
            let pending_object_id = 0xAA11;
            let newer_object_id = 0xBB22;

            vfs.payload_store_put_async(pending_object_id, Bytes::from_static(b"pending"), false)
                .await
                .expect("seed pending payload object");
            vfs.cached_store()
                .link_upload_stage_batch(&[pending_object_id])
                .expect("link pending payload into upload stage");
            vfs.payload_store_remove_async(pending_object_id)
                .await
                .expect("evict primary pending payload");
            assert!(
                vfs.cached_store().has_staged_upload(pending_object_id),
                "test setup must retain the upload-stage copy"
            );
            assert!(
                !vfs.local_payload_backend().contains(pending_object_id),
                "test setup must remove only the primary local payload"
            );

            vfs.payload_store_put_async(newer_object_id, Bytes::from_static(b"newer!!"), false)
                .await
                .expect("seed newer payload object");

            let mut staged_attr = meta.get_attr(ino).expect("load staged attr");
            staged_attr.size = 7;
            staged_attr.committed_size = 7;
            staged_attr.upload_state = MetaUploadState::Updating;
            staged_attr.committed_content_epoch = 1;
            staged_attr.content_epoch = 2;
            meta.set_attr(&staged_attr).expect("persist staged attr");
            meta.stage_payload_slice(ino, 0, &PayloadRef::new_partial(pending_object_id, 7))
                .expect("persist prepared pending payload slice");

            let resolved_slices = meta
                .lookup_regular_file_slices(ino, 0, 7)
                .expect("resolve prepared slice snapshot");
            vfs.state.incarnation.live_extent_records.lock().insert(
                (ino, 0),
                crate::vfs::overlay::ExtentRecordId {
                    object_id: pending_object_id,
                    content_epoch: staged_attr.content_epoch,
                },
            );

            meta.stage_payload_slice(ino, 0, &PayloadRef::new_partial(newer_object_id, 7))
                .expect("mutate live slice graph after preparing read");

            let segments = DataReader::new(
                &vfs,
                ino,
                0,
                7,
                Some(staged_attr.content_epoch),
                Some(resolved_slices.as_slice()),
            )
            .build_segments()
            .await
            .expect("resolve data reader segments");

            assert!(
                segments.iter().any(|segment| matches!(
                    segment.source,
                    ReadSegmentSource::PendingExtent { object_id, .. }
                        if object_id == pending_object_id
                )),
                "prepared pending reads should keep the pending extent classification from their resolved slice snapshot: {segments:?}"
            );
        });
    }

    #[test]
    fn prepared_read_survives_local_overlay_publication_before_execution() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "prepared-read-overlay-transition");
        let _guard = rt.enter();
        rt.block_on(async {
            let created = vfs
                .create(
                    ROOT_INO,
                    b"prepared-read-overlay-transition.bin",
                    1000,
                    1000,
                    0o644,
                )
                .expect("create file");
            let ino = created.ino;
            let payload = b"accepted bytes must survive prepared-read transition";

            vfs.write(ino, 0, payload).await.expect("accept payload");
            let deferred = vfs
                .prepare_foreground_read(ino, 0, payload.len())
                .await
                .expect("prepare foreground read before materialization");
            assert!(
                deferred.resolved_slices.is_none(),
                "local pending state should defer slice resolution to the data reader"
            );
            // Model slices resolved just before the local pending state appeared.
            let (_, stale_slices) = vfs
                .resolve_read_metadata_async(ino, 0, payload.len() as u64)
                .await
                .expect("resolve slices before materialization");
            assert!(
                stale_slices.len() == 1
                    && stale_slices[0].source == ResolvedSliceSource::Hole
                    && stale_slices[0].range.start == 0
                    && u64::from(stale_slices[0].range.end) == payload.len() as u64
                    && stale_slices[0].payload.is_none(),
                "new file should have one hole covering the prepared range: {stale_slices:?}"
            );
            let prepared = super::PreparedForegroundRead {
                ram_fill: false,
                resolved_slices: Some(stale_slices.into()),
                ..deferred
            };

            vfs.flush(ino)
                .await
                .expect("materialize and commit local overlay");
            assert!(
                !vfs.has_pending_local_dirty_payloads_for_inode(ino),
                "flush should remove the local dirty slice after overlay commit"
            );
            assert!(
                !vfs.live_extent_records_for_inode(ino).is_empty(),
                "flush should leave the newly committed local overlay available"
            );

            let mut out = vec![0; payload.len()];
            let read = vfs
                .execute_prepared_foreground_read(None, ino, 0, &mut out, &prepared, None)
                .await
                .expect("execute prepared read after overlay commit");

            assert_eq!(read, payload.len());
            assert_eq!(out, payload);
        });
    }

    #[test]
    fn prepared_published_read_uses_new_local_write_after_overlay_commit() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, meta) =
            make_unstarted_test_vfs(&tmp, "prepared-published-read-overlay-transition");
        let _guard = rt.enter();
        rt.block_on(async {
            let created = vfs
                .create(
                    ROOT_INO,
                    b"prepared-published-read-overlay-transition.bin",
                    1000,
                    1000,
                    0o644,
                )
                .expect("create file");
            let ino = created.ino;
            let original = b"original published bytes";
            let replacement = b"replacement local bytes";

            vfs.write(ino, 0, original)
                .await
                .expect("write initial payload");
            vfs.flush(ino).await.expect("flush initial payload");
            let (epoch, object_ids) = mark_all_overlay_objects_uploaded(&vfs, &meta, ino);
            publish_current_file_graph(&meta, ino, epoch, &object_ids);
            for op in vfs.pending_uploads_snapshot() {
                vfs.cached_store().complete_upload(&op);
            }
            vfs.cancel_pending_uploads_for_inode(ino);

            let prepared = vfs
                .prepare_foreground_read(ino, 0, replacement.len())
                .await
                .expect("prepare read against published payload");
            assert_eq!(prepared.context.pending_content_epoch, None);

            vfs.write(ino, 0, replacement)
                .await
                .expect("accept replacement payload");
            vfs.flush(ino)
                .await
                .expect("commit replacement as local overlay");
            assert!(
                !vfs.has_pending_local_dirty_payloads_for_inode(ino)
                    && !vfs.live_extent_records_for_inode(ino).is_empty(),
                "replacement should be represented by a locally readable pending overlay"
            );

            let mut out = vec![0; replacement.len()];
            let read = vfs
                .execute_prepared_foreground_read(None, ino, 0, &mut out, &prepared, None)
                .await
                .expect("execute pre-existing read after replacement commit");

            assert_eq!(read, replacement.len());
            assert_eq!(out, replacement);
        });
    }

    #[test]
    fn prepared_pending_extent_read_prefers_newer_dirty_payload() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, meta) = make_test_vfs(&tmp, "pending-extent-dirty-over-snapshot");
        rt.block_on(async {
            let attr = vfs
                .create(
                    ROOT_INO,
                    b"pending-extent-dirty-over-snapshot.bin",
                    0,
                    0,
                    0o644,
                )
                .expect("create test file");
            let ino = attr.ino;
            let object_id = 0xDD44;

            vfs.payload_store_put_async(object_id, Bytes::from_static(b"snapshot"), false)
                .await
                .expect("seed pending payload object");

            let mut staged_attr = meta.get_attr(ino).expect("load staged attr");
            staged_attr.size = 8;
            staged_attr.committed_size = 8;
            staged_attr.upload_state = MetaUploadState::Updating;
            staged_attr.committed_content_epoch = 1;
            staged_attr.content_epoch = 2;
            meta.set_attr(&staged_attr).expect("persist staged attr");
            meta.stage_payload_slice(ino, 0, &PayloadRef::new_partial(object_id, 8))
                .expect("persist prepared pending payload slice");

            let resolved_slices = meta
                .lookup_regular_file_slices(ino, 0, 8)
                .expect("resolve prepared slice snapshot");
            vfs.state.incarnation.live_extent_records.lock().insert(
                (ino, 0),
                crate::vfs::overlay::ExtentRecordId {
                    object_id,
                    content_epoch: staged_attr.content_epoch,
                },
            );
            vfs.state.local_dirty.pending_payloads.lock().insert(
                (ino, 0),
                PendingPayload {
                    data: Bytes::from_static(b"dirty!!!"),
                    dirty: true,
                    reserved_object_id: None,
                    persisted_len: None,
                },
            );
            vfs.state
                .local_dirty
                .pending_payload_indexes
                .lock()
                .entry(ino)
                .or_default()
                .insert(0);

            let segments = DataReader::new(
                &vfs,
                ino,
                0,
                8,
                Some(staged_attr.content_epoch),
                Some(resolved_slices.as_slice()),
            )
            .build_segments()
            .await
            .expect("resolve data reader segments");

            assert!(
                segments
                    .iter()
                    .any(|segment| matches!(segment.source, ReadSegmentSource::Dirty { .. })),
                "newer dirty payload must stay ahead of prepared pending extents: {segments:?}"
            );
        });
    }

    #[test]
    fn prepared_pending_extent_read_requires_full_requested_coverage() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, meta) = make_test_vfs(&tmp, "pending-extent-prepared-partial");
        rt.block_on(async {
            let attr = vfs
                .create(ROOT_INO, b"pending-extent-prepared-partial.bin", 0, 0, 0o644)
                .expect("create test file");
            let ino = attr.ino;
            let object_id = 0xCC33;

            vfs.payload_store_put_async(object_id, Bytes::from_static(b"abcdefgh"), false)
                .await
                .expect("seed pending payload object");

            let mut staged_attr = meta.get_attr(ino).expect("load staged attr");
            staged_attr.size = 8;
            staged_attr.committed_size = 8;
            staged_attr.upload_state = MetaUploadState::Updating;
            staged_attr.committed_content_epoch = 1;
            staged_attr.content_epoch = 2;
            meta.set_attr(&staged_attr).expect("persist staged attr");
            vfs.state.incarnation.live_extent_records.lock().insert(
                (ino, 0),
                crate::vfs::overlay::ExtentRecordId {
                    object_id,
                    content_epoch: staged_attr.content_epoch,
                },
            );

            let resolved_slices = vec![ResolvedSliceSpan {
                chunk_id: ChunkId(0),
                range: SliceRange::new(0, 4).expect("slice range"),
                source: ResolvedSliceSource::Overlay,
                slice_id: None,
                slice_order: None,
                payload: Some(PayloadRef::new_partial(object_id, 4)),
            }];

            let segments = DataReader::new(
                &vfs,
                ino,
                0,
                8,
                Some(staged_attr.content_epoch),
                Some(resolved_slices.as_slice()),
            )
            .build_segments()
            .await
            .expect("resolve data reader segments");

            assert!(
                !segments.iter().any(|segment| matches!(
                    segment.source,
                    ReadSegmentSource::PendingExtent { object_id: pending, .. }
                        if pending == object_id
                )),
                "partial prepared coverage must not promote the whole block to a pending extent: {segments:?}"
            );
        });
    }

    #[test]
    fn data_reader_zero_fills_sparse_gaps() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta) = make_test_vfs(&tmp, "data-reader-zero-fill");
        rt.block_on(async {
            let created = vfs
                .create(ROOT_INO, b"data-reader-zero-fill.bin", 1000, 1000, 0o644)
                .expect("create file");

            vfs.write(created.ino, 4, b"XY")
                .await
                .expect("write sparse payload");

            let (resolved_attr, resolved_slices) = vfs
                .resolve_read_metadata_async(created.ino, 0, 6)
                .await
                .expect("resolve read metadata");
            let read_context = ReadRequestContext::from_attr(&vfs, created.ino, resolved_attr);
            let mut buffer = [0xAB_u8; 6];

            let written = DataReader::new(
                &vfs,
                created.ino,
                0,
                6,
                read_context.pending_content_epoch,
                Some(resolved_slices.as_ref()),
            )
            .read_into(&mut buffer)
            .await
            .expect("read sparse range");

            assert_eq!(written, 6);
            assert_eq!(buffer, [0, 0, 0, 0, b'X', b'Y']);
        });
    }

    #[test]
    fn data_reader_resolution_prefers_local_unpublished_span_over_committed_base_coverage() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, meta) = make_test_vfs(&tmp, "build-read-plan-dirty-over-base");
        rt.block_on(async {
            let attr = vfs
                .create(ROOT_INO, b"dirty-over-base.bin", 0, 0, 0o644)
                .expect("create test file");
            let ino = attr.ino;
            let object_id = 0xA11CE;
            vfs.payload_store_put_async(object_id, Bytes::from_static(b"abcdefgh"), false)
                .await
                .expect("seed committed payload object");

            let mut staged_attr = meta.get_attr(ino).expect("load staged attr");
            staged_attr.size = 8;
            staged_attr.committed_size = 8;
            staged_attr.upload_state = MetaUploadState::Ready;
            meta.set_attr(&staged_attr).expect("persist committed attr");
            meta.stage_payload_slice(ino, 0, &PayloadRef::new_partial(object_id, 8))
                .expect("persist committed payload slice");

            vfs.write(ino, 2, b"XY").await.expect("stage dirty patch");

            let pending_attr = vfs.getattr(ino).expect("load pending attr");
            let pending_content_epoch = vfs
                .refresh_inode_incarnation_state_from_attr(ino, &pending_attr)
                .pending_incarnation
                .as_ref()
                .map(|pending| pending.content_epoch);
            let segments = DataReader::new(&vfs, ino, 0, 8, pending_content_epoch, None)
                .build_segments()
                .await
                .expect("resolve data reader segments");

            assert!(segments.iter().any(|segment| {
                matches!(
                    &segment.source,
                    ReadSegmentSource::Dirty { .. }
                        | ReadSegmentSource::PendingOverlay { .. }
                        | ReadSegmentSource::PendingExtent { .. }
                        | ReadSegmentSource::Overlay { .. }
                        if segment.range.start() < 4 && segment.range.end() > 2
                )
            }));
            assert!(!segments.iter().any(|segment| {
                matches!(&segment.source, ReadSegmentSource::Base { .. })
                    && segment.range.start() < 4
                    && segment.range.end() > 2
            }));
        });
    }

    #[test]
    fn partial_writer_handle_merges_fresh_published_spans() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "fresh-partial-writer");
        let _guard = rt.enter();
        rt.block_on(async {
            let ino = vfs.create(ROOT_INO, b"partial", 0, 0, 0o644).unwrap().ino;
            let mut expected = [0; 60];
            let mut slices = Vec::new();
            for start in (0..60_u32).step_by(8) {
                let bytes = [1, start as u8, 3, 4];
                expected[start as usize..start as usize + 4].copy_from_slice(&bytes);
                let id = 93_400 + u64::from(start);
                vfs.payload_store_put_async(id, Bytes::copy_from_slice(&bytes), false)
                    .await
                    .unwrap();
                slices.push(SliceRecord {
                    slice_id: SliceId(id),
                    order: SliceOrder(id),
                    range: SliceRange::new(start, start + 4).unwrap(),
                    payload: Some(PayloadRef::new_partial(id, 4)),
                    payload_state: PayloadRefState::Published,
                });
            }
            let mut attr = meta.get_attr(ino).unwrap();
            attr.size = 60;
            attr.committed_size = 60;
            attr.committed_content_epoch = attr.content_epoch;
            attr.upload_state = MetaUploadState::Ready;
            meta.set_attr(&attr).unwrap();
            meta.apply_replica_aux_state(&[
                studiofs_meta::events::MetaEvent::PublishRegularFileBaseSlices {
                    ino,
                    chunk_slices: vec![(ChunkId(0), slices)],
                },
            ])
            .unwrap();
            vfs.state.namespace.dirty_attrs.lock().remove(&ino);
            vfs.invalidate_attr_read_cache([ino]);
            let fh = vfs.open_file(ino, OpenFlags::RDWR, false).unwrap();
            for start in [9, 26] {
                vfs.write_fh_with_local_sync_policy(
                    fh,
                    ino,
                    start,
                    b"local",
                    LocalSyncPolicy::Opportunistic,
                )
                .await
                .unwrap();
                expected[start as usize..start as usize + 5].copy_from_slice(b"local");
            }
            let prepared = vfs.prepare_foreground_read(ino, 1, 64).await.unwrap();
            assert!(prepared.resolved_slices.is_none());
            // Snapshot-only planning retains the original two-pass resolver.
            DataReader::new(
                &vfs,
                ino,
                1,
                59,
                prepared.context.pending_content_epoch,
                None,
            )
            .build_segments()
            .await
            .unwrap();
            let reference = vfs.state.read.fresh_plan_visits.lock().take().unwrap();
            assert_eq!(reference, (15, 30, 35));
            let mut out = [0xaa; 64];
            let n = vfs.read_into_fh(fh, ino, 1, &mut out).await.unwrap() as usize;
            assert_eq!(n, 59);
            assert_eq!(&out[..n], &expected[1..]);
            assert_eq!(&out[n..], &[0xaa; 5]);
            let (count, spans, intervals) = vfs
                .state
                .read
                .fresh_plan_visits
                .lock()
                .expect("fresh partial writer lookup");
            assert_eq!(count, reference.0);
            // These visits cover the merge after one full proof pass.
            assert!(
                intervals <= count + 3,
                "{count} spans, {spans} visits, {intervals} intervals"
            );
            assert!(spans <= count + 6, "{spans} visits for {count} spans");
            vfs.release_fh(fh).await.unwrap();
        });
    }

    #[test]
    fn writer_coverage_skips_snapshots_only_for_complete_reads() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _) = make_unstarted_test_vfs(&tmp, "writer-coverage");
        rt.block_on(async {
            let ino = vfs.create(ROOT_INO, b"coverage", 0, 0, 0o644).unwrap().ino;
            let fh = vfs.open_file(ino, OpenFlags::RDWR, false).unwrap();
            vfs.write_fh_with_local_sync_policy(
                fh,
                ino,
                2,
                b"hello",
                LocalSyncPolicy::Opportunistic,
            )
            .await
            .unwrap();
            for (offset, expected, calls) in
                [(0, &b"\0\0hello"[..], (1, 1)), (2, &b"hello"[..], (0, 0))]
            {
                *vfs.state.read.read_snapshot_calls.lock() = (0, 0);
                let mut out = [0xaa; 9];
                let n = vfs.read_into_fh(fh, ino, offset, &mut out).await.unwrap() as usize;
                assert_eq!(n, expected.len());
                assert_eq!(&out[..n], expected);
                assert!(out[n..].iter().all(|&b| b == 0xaa));
                assert_eq!(*vfs.state.read.read_snapshot_calls.lock(), calls);
            }
            vfs.release_fh(fh).await.unwrap();
        });
    }

    #[test]
    fn data_reader_excludes_writer_stack_claims_from_fallback_segments() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta) = make_test_vfs(&tmp, "writer-stack-direct-read-plan");
        rt.block_on(async {
            let attr = vfs
                .create(ROOT_INO, b"writer-stack-direct-read-plan.bin", 0, 0, 0o644)
                .expect("create test file");
            let ino = attr.ino;
            let fh = vfs.open_file(ino, OpenFlags::RDWR, false).expect("open file");

            vfs.write_fh_with_local_sync_policy(
                fh,
                ino,
                0,
                b"hello",
                LocalSyncPolicy::Opportunistic,
            )
            .await
            .expect("write through writer stack");
            vfs.clear_pending_payloads_for_inode(ino);

            let pending_attr = vfs.getattr(ino).expect("load pending attr");
            let pending_content_epoch = vfs
                .refresh_inode_incarnation_state_from_attr(ino, &pending_attr)
                .pending_incarnation
                .as_ref()
                .map(|pending| pending.content_epoch);
            let segments = DataReader::new(&vfs, ino, 0, 5, pending_content_epoch, None)
                .build_segments()
                .await
                .expect("resolve data reader segments");

            assert!(
                !segments.iter().any(|segment| {
                    matches!(&segment.source, ReadSegmentSource::Dirty { .. })
                        && segment.range.start() < 5
                        && segment.range.end() > 0
                }),
                "writer-stack bytes should be copied into the caller read buffer before fallback segments are assembled: {segments:?}"
            );

            vfs.release_fh(fh).await.expect("release file");
        });
    }

    #[test]
    fn data_reader_missing_pending_extent_falls_back_to_committed_base() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, meta) = make_test_vfs(&tmp, "missing-pending-extent-fallback");
        rt.block_on(async {
            let attr = vfs
                .create(ROOT_INO, b"pending-extent-fallback.bin", 0, 0, 0o644)
                .expect("create test file");
            let ino = attr.ino;
            let committed_object_id = 0xC0FFEE;
            let missing_pending_object_id = 0xDEADBEEF;

            vfs.payload_store_put_async(
                committed_object_id,
                Bytes::from_static(b"abcdefgh"),
                false,
            )
            .await
            .expect("seed committed payload object");

            let mut staged_attr = meta.get_attr(ino).expect("load staged attr");
            staged_attr.size = 8;
            staged_attr.committed_size = 8;
            staged_attr.upload_state = MetaUploadState::Updating;
            staged_attr.committed_content_epoch = 1;
            staged_attr.content_epoch = 2;
            meta.set_attr(&staged_attr).expect("persist staged attr");
            meta.stage_payload_slice(ino, 0, &PayloadRef::new_partial(committed_object_id, 8))
                .expect("persist committed payload slice");

            vfs.state.incarnation.live_extent_records.lock().insert(
                (ino, 0),
                crate::vfs::overlay::ExtentRecordId {
                    object_id: missing_pending_object_id,
                    content_epoch: staged_attr.content_epoch,
                },
            );

            let read = vfs.read(ino, 0, 8).await.expect("read committed fallback");
            assert_eq!(
                read.as_ref(),
                b"abcdefgh",
                "a missing local pending extent on another mount must not shadow the committed base view"
            );
        });
    }

    #[test]
    fn materialized_pending_local_read_uses_direct_backend_read_path() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, mut vfs, _meta) = make_unstarted_test_vfs(&tmp, "pending-local-read-fast-path");
        let inner = vfs.local_payload_backend.clone();
        let counting_backend = Arc::new(CountingLocalPayloadBackend::new(inner));
        Arc::get_mut(&mut vfs)
            .expect("unstarted test VFS should be uniquely owned")
            .local_payload_backend = counting_backend.clone();

        rt.block_on(async {
            let created = vfs
                .create(ROOT_INO, b"pending-local-read.bin", 1000, 1000, 0o644)
                .expect("create file");
            let payload = vec![0x5Au8; 512 * 1024];

            vfs.write(created.ino, 0, &payload)
                .await
                .expect("write payload");
            vfs.flush(created.ino)
                .await
                .expect("materialize pending local state");

            assert!(
                !vfs.has_pending_local_dirty_payloads_for_inode(created.ino),
                "explicit flush should materialize local pending extents before read"
            );
            assert!(
                !vfs.pending_uploads_for_inode(created.ino).is_empty(),
                "file should remain unpublished so the read stays on the pending incarnation path"
            );
            assert!(
                vfs.inode_incarnation_state(created.ino)
                    .await
                    .expect("load incarnation state")
                    .pending_incarnation
                    .is_some(),
                "newly written file should still expose a pending incarnation locally"
            );

            let pending_object_ids: Vec<_> = vfs
                .pending_uploads_for_inode(created.ino)
                .into_iter()
                .map(|(_, object_id, _)| object_id)
                .collect();
            vfs.upload_hot_remove_batch(&pending_object_ids);

            counting_backend.reset_counters();

            let read = vfs
                .read(created.ino, 0, payload.len() as u32)
                .await
                .expect("read payload");
            assert_eq!(read.as_ref(), payload.as_slice());
        });

        assert_eq!(
            counting_backend.get_calls(),
            0,
            "materialized pending local reads should not fall back to whole-block get()"
        );
        assert!(
            counting_backend.read_into_calls() > 0,
            "materialized pending local reads should use direct partial read_into()"
        );
    }

    #[test]
    fn materialized_pending_local_read_uses_live_extent_records_without_queue_snapshot() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "pending-local-read-no-snapshot");

        rt.block_on(async {
            let created = vfs
                .create(ROOT_INO, b"pending-local-read-no-snapshot.bin", 1000, 1000, 0o644)
                .expect("create file");
            let payload = vec![0x6Bu8; 512 * 1024];

            vfs.write(created.ino, 0, &payload)
                .await
                .expect("write payload");
            vfs.flush(created.ino)
                .await
                .expect("materialize pending local state");

            assert!(
                vfs.cached_store().pending_upload_count() > 0,
                "unstarted VFS should retain uploads in the runtime queue"
            );
            assert!(
                !vfs.live_extent_records_for_inode(created.ino).is_empty(),
                "flush should record live extents for the pending incarnation"
            );

            let snapshot_calls_before = vfs
                .cached_store()
                .cache_pipeline_metrics()
                .upload_queue
                .snapshot_pending_calls;

            let read = vfs
                .read(created.ino, 0, payload.len() as u32)
                .await
                .expect("read payload");
            assert_eq!(read.as_ref(), payload.as_slice());

            let snapshot_calls_after = vfs
                .cached_store()
                .cache_pipeline_metrics()
                .upload_queue
                .snapshot_pending_calls;
            assert_eq!(
                snapshot_calls_after, snapshot_calls_before,
                "hot foreground reads backed by live extent records must not clone the pending upload queue"
            );
        });
    }

    #[test]
    fn published_read_clears_stale_live_extents_without_queue_snapshot() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "published-read-no-snapshot");

        rt.block_on(async {
            let created = vfs
                .create(
                    ROOT_INO,
                    b"published-read-no-snapshot.bin",
                    1000,
                    1000,
                    0o644,
                )
                .expect("create file");
            let payload = vec![0xC3u8; 256 * 1024];

            vfs.write(created.ino, 0, &payload)
                .await
                .expect("write payload");
            vfs.flush(created.ino)
                .await
                .expect("materialize pending local state");

            for op in vfs.pending_uploads_snapshot() {
                vfs.cached_store().complete_upload(&op);
            }
            let (published_epoch, published_blocks) =
                mark_all_overlay_objects_uploaded(&vfs, &meta, created.ino);
            publish_current_file_graph(&meta, created.ino, published_epoch, &published_blocks);

            assert_eq!(vfs.cached_store().pending_upload_count(), 0);
            assert!(
                !vfs.live_extent_records_for_inode(created.ino).is_empty(),
                "test needs stale live extents to exercise ready-attr cleanup"
            );

            let snapshot_calls_before = vfs
                .cached_store()
                .cache_pipeline_metrics()
                .upload_queue
                .snapshot_pending_calls;

            let read = vfs
                .read(created.ino, 0, payload.len() as u32)
                .await
                .expect("read published payload");
            assert_eq!(read.as_ref(), payload.as_slice());

            let snapshot_calls_after = vfs
                .cached_store()
                .cache_pipeline_metrics()
                .upload_queue
                .snapshot_pending_calls;
            assert_eq!(
                snapshot_calls_after, snapshot_calls_before,
                "published foreground reads must not clone an empty pending upload queue"
            );
            assert!(
                vfs.live_extent_records_for_inode(created.ino).is_empty(),
                "ready metadata should clear stale live extents after upload completion"
            );
        });
    }

    #[test]
    fn foreground_cold_read_starts_multiple_missing_remote_fetches_before_first_completes() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, meta) = make_test_vfs(&tmp, "foreground-cold-read-parallel");
        rt.block_on(async {
            let created = vfs
                .create(
                    ROOT_INO,
                    b"foreground-cold-read-parallel.bin",
                    1000,
                    1000,
                    0o644,
                )
                .expect("create test file");
            let ino = created.ino;
            let block_size = u64::from(DEFAULT_BLOCK_SIZE);
            let object_a = 0x000C_01DA;
            let object_b = 0x000C_01DB;

            let mut staged_attr = meta.get_attr(ino).expect("load staged attr");
            staged_attr.size = block_size + 4;
            staged_attr.committed_size = staged_attr.size;
            staged_attr.upload_state = MetaUploadState::Ready;
            meta.set_attr(&staged_attr).expect("persist committed attr");
            meta.stage_payload_slice(ino, 0, &PayloadRef::new_partial(object_a, 4))
                .expect("stage first published payload");
            meta.stage_payload_slice(ino, 1, &PayloadRef::new_partial(object_b, 4))
                .expect("stage second published payload");

            let scheduler = vfs.fetch_scheduler().clone();
            let inflight_a = scheduler.test_insert_inflight_fetch(object_a);
            let inflight_b = scheduler.test_insert_inflight_fetch(object_b);
            let joins_before = scheduler
                .metrics
                .singleflight_joins
                .load(AtomicOrdering::Relaxed);

            let read_task = tokio::spawn({
                let vfs = vfs.clone();
                async move { vfs.read(ino, 0, (block_size + 4) as u32).await }
            });

            tokio::time::timeout(std::time::Duration::from_millis(250), async {
                loop {
                    let joins = scheduler
                        .metrics
                        .singleflight_joins
                        .load(AtomicOrdering::Relaxed);
                    if joins >= joins_before + 2 {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("foreground cold read should start both missing block fetches concurrently");

            vfs.local_payload_backend()
                .put(object_a, b"ABCD", false)
                .expect("seed first fetched payload");
            vfs.local_payload_backend()
                .put(object_b, b"WXYZ", false)
                .expect("seed second fetched payload");
            let _ = inflight_a.send(crate::fetch::BroadcastResult::Success(Bytes::from_static(
                b"ABCD",
            )));
            let _ = inflight_b.send(crate::fetch::BroadcastResult::Success(Bytes::from_static(
                b"WXYZ",
            )));

            let read = read_task
                .await
                .expect("read task should join cleanly")
                .expect("foreground read should complete");
            assert_eq!(&read[..4], b"ABCD");
            assert_eq!(&read[read.len() - 4..], b"WXYZ");
        });
    }

    #[test]
    fn sequential_single_block_read_starts_next_prefetch_before_current_fetch_completes() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, meta) = make_test_vfs(&tmp, "sequential-single-block-prefetch-ahead");
        rt.block_on(async {
            let created = vfs
                .create(
                    ROOT_INO,
                    b"sequential-single-block-prefetch-ahead.bin",
                    1000,
                    1000,
                    0o644,
                )
                .expect("create test file");
            let ino = created.ino;
            let block_size = u64::from(DEFAULT_BLOCK_SIZE);
            let object_0 = 0x5001;
            let object_1 = 0x5002;
            let object_2 = 0x5003;

            let mut staged_attr = meta.get_attr(ino).expect("load staged attr");
            staged_attr.size = block_size.saturating_mul(2).saturating_add(4);
            staged_attr.committed_size = staged_attr.size;
            staged_attr.upload_state = MetaUploadState::Ready;
            meta.set_attr(&staged_attr).expect("persist committed attr");
            meta.stage_payload_slice(ino, 0, &PayloadRef::new_partial(object_0, 4))
                .expect("stage first published payload");
            meta.stage_payload_slice(ino, 1, &PayloadRef::new_partial(object_1, 4))
                .expect("stage second published payload");
            meta.stage_payload_slice(ino, 2, &PayloadRef::new_partial(object_2, 4))
                .expect("stage third published payload");

            vfs.payload_store_put_async(object_0, Bytes::from_static(b"AAAA"), false)
                .await
                .expect("seed first local payload");
            let first_read = vfs.read(ino, 0, 4).await.expect("read first block");
            assert_eq!(first_read.as_ref(), b"AAAA");

            let scheduler = vfs.fetch_scheduler().clone();
            let current_fetch = scheduler.test_insert_inflight_fetch(object_1);
            let next_prefetch = scheduler.test_insert_inflight_fetch(object_2);
            let joins_before = scheduler
                .metrics
                .singleflight_joins
                .load(AtomicOrdering::Relaxed);

            let read_task = tokio::spawn({
                let vfs = vfs.clone();
                async move { vfs.read(ino, block_size, 4).await }
            });

            tokio::time::timeout(std::time::Duration::from_secs(1), async {
                loop {
                    let joins = scheduler
                        .metrics
                        .singleflight_joins
                        .load(AtomicOrdering::Relaxed);
                    if joins >= joins_before + 2 {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("sequential read should start next-block prefetch while the current cold fetch is still pending");

            vfs.local_payload_backend()
                .put(object_1, b"BBBB", false)
                .expect("seed current fetched payload");
            vfs.local_payload_backend()
                .put(object_2, b"CCCC", false)
                .expect("seed next prefetched payload");
            let _ = current_fetch.send(crate::fetch::BroadcastResult::Success(
                Bytes::from_static(b"BBBB"),
            ));
            let _ = next_prefetch.send(crate::fetch::BroadcastResult::Success(
                Bytes::from_static(b"CCCC"),
            ));

            let read = read_task
                .await
                .expect("read task should join cleanly")
                .expect("foreground read should complete");
            assert_eq!(read.as_ref(), b"BBBB");
        });
    }

    #[test]
    fn prefetch_batch_resolves_one_snapshot_for_contiguous_pending_extents() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta) =
            make_unstarted_test_vfs(&tmp, "prefetch-contiguous-pending-snapshot");
        let _guard = rt.enter();
        rt.block_on(async {
            let created = vfs
                .create(
                    ROOT_INO,
                    b"prefetch-contiguous-pending-snapshot.bin",
                    1000,
                    1000,
                    0o644,
                )
                .expect("create test file");
            let ino = created.ino;
            let block_size = vfs.block_size as usize;
            let payload = vec![0x6B; block_size.saturating_mul(2).saturating_add(4)];

            vfs.write(ino, 0, &payload).await.expect("write payload");
            vfs.flush(ino)
                .await
                .expect("materialize pending local extents");

            assert_eq!(
                vfs.live_extent_records_for_inode(ino).len(),
                3,
                "setup should materialize three pending extents"
            );
            let attr = vfs.getattr(ino).expect("load pending attr");
            let mut read_context = vfs.prefetch_read_context_from_attr(ino, &attr);
            read_context.size = read_context.size.saturating_add(vfs.block_size as u64);
            vfs.state
                .namespace
                .dirty_attrs
                .lock()
                .insert(ino, attr.clone());
            vfs.state
                .read
                .published_read_plan_cache
                .lock()
                .pop(&ino);

            vfs.read_prefetch_batch(PrefetchBatch::new(
                ino,
                vec![0, 1, 2, 3],
                Some(read_context),
            ))
            .await;

            let key = PublishedReadPlanCacheKey::from_locally_stable_attr(&attr)
                .expect("regular pending attr should be cacheable");
            assert!(
                vfs.state
                    .read
                    .published_read_plan_cache_get(ino, key, 0, attr.size)
                    .is_some(),
                "one contiguous prefetch range should resolve and reuse one canonical slice snapshot"
            );
        });
    }

    #[test]
    fn sequential_prefetch_warms_existing_local_payloads() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, mut vfs, meta) =
            make_unstarted_test_vfs(&tmp, "sequential-prefetch-warms-local-payloads");
        let inner = vfs.local_payload_backend.clone();
        let counting_backend = Arc::new(CountingLocalPayloadBackend::new(inner));
        Arc::get_mut(&mut vfs)
            .expect("unstarted test VFS should be uniquely owned")
            .local_payload_backend = counting_backend.clone();
        let _guard = rt.enter();
        vfs.start().expect("start vfs background workers");
        rt.block_on(async {
            let created = vfs
                .create(
                    ROOT_INO,
                    b"sequential-prefetch-warms-local-payloads.bin",
                    1000,
                    1000,
                    0o644,
                )
                .expect("create test file");
            let ino = created.ino;
            let block_size = u64::from(DEFAULT_BLOCK_SIZE);
            let object_0 = 0x5101;
            let object_1 = 0x5102;
            let object_2 = 0x5103;

            let mut staged_attr = meta.get_attr(ino).expect("load staged attr");
            staged_attr.size = block_size.saturating_mul(2).saturating_add(4);
            staged_attr.committed_size = staged_attr.size;
            staged_attr.upload_state = MetaUploadState::Ready;
            meta.set_attr(&staged_attr).expect("persist committed attr");
            meta.stage_payload_slice(ino, 0, &PayloadRef::new_partial(object_0, 4))
                .expect("stage first published payload");
            meta.stage_payload_slice(ino, 1, &PayloadRef::new_partial(object_1, 4))
                .expect("stage second published payload");
            meta.stage_payload_slice(ino, 2, &PayloadRef::new_partial(object_2, 4))
                .expect("stage third published payload");

            vfs.payload_store_put_async(object_0, Bytes::from_static(b"AAAA"), false)
                .await
                .expect("seed first local payload");
            vfs.payload_store_put_async(object_1, Bytes::from_static(b"BBBB"), false)
                .await
                .expect("seed second local payload");
            vfs.payload_store_put_async(object_2, Bytes::from_static(b"CCCC"), false)
                .await
                .expect("seed third local payload");

            let first_read = vfs.read(ino, 0, 4).await.expect("read first block");
            assert_eq!(first_read.as_ref(), b"AAAA");
            let second_read = vfs
                .read(ino, block_size, 4)
                .await
                .expect("read second block");
            assert_eq!(second_read.as_ref(), b"BBBB");

            tokio::time::timeout(std::time::Duration::from_secs(1), async {
                loop {
                    if counting_backend.advise_will_need_calls() > 0 {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect(
                "prefetch should warm already-local payloads instead of treating them as a no-op",
            );
        });
    }

    #[test]
    fn prefetch_warms_persisted_local_dirty_extents_without_loading_them() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, mut vfs, _meta) = make_unstarted_test_vfs(&tmp, "prefetch-local-dirty-extents");
        let inner = vfs.local_payload_backend.clone();
        let counting_backend = Arc::new(CountingLocalPayloadBackend::new(inner));
        Arc::get_mut(&mut vfs)
            .expect("unstarted test VFS should be uniquely owned")
            .local_payload_backend = counting_backend.clone();
        let _guard = rt.enter();
        rt.block_on(async {
            let created = vfs
                .create(
                    ROOT_INO,
                    b"prefetch-local-dirty-extents.bin",
                    1000,
                    1000,
                    0o644,
                )
                .expect("create file");
            let ino = created.ino;
            let block_size = vfs.block_size as usize;
            let payload = vec![0x73; block_size.saturating_mul(2)];

            vfs.write(ino, 0, &payload)
                .await
                .expect("write fresh payload");
            counting_backend.reset_counters();

            let attr = vfs.getattr(ino).expect("load fresh attr");
            let pending_content_epoch = vfs
                .refresh_inode_incarnation_state_from_attr(ino, &attr)
                .pending_incarnation
                .as_ref()
                .map(|pending| pending.content_epoch);
            DataReader::new(
                &vfs,
                ino,
                0,
                payload.len() as u64,
                pending_content_epoch,
                None,
            )
            .prefetch_only()
            .await
            .expect("prefetch fresh local extents");

            assert_eq!(
                counting_backend.get_calls(),
                0,
                "prefetch must not synchronously load each local dirty extent into memory"
            );
            assert_eq!(
                counting_backend.advise_will_need_calls(),
                2,
                "prefetch must warm every local extent through the backend hint"
            );

            let object_ids: Vec<_> = vfs
                .snapshot_pending_dirty_slice_read_spans(ino, 0, payload.len() as u64)
                .into_iter()
                .filter_map(|span| span.object_id)
                .collect();
            assert_eq!(
                object_ids.len(),
                2,
                "fresh full blocks should have two local extents"
            );
            vfs.upload_hot_remove_batch(&object_ids);
            assert!(
                object_ids
                    .iter()
                    .all(|object_id| vfs.cached_store.get_hot_upload(*object_id).is_none()),
                "hot upload copies should be removable before the direct local read"
            );

            let mut readback = vec![0_u8; payload.len()];
            let read = DataReader::new(
                &vfs,
                ino,
                0,
                payload.len() as u64,
                pending_content_epoch,
                None,
            )
            .read_into(&mut readback)
            .await
            .expect("read fresh local extents");
            assert_eq!(read, payload.len());
            assert_eq!(readback, payload);
            assert_eq!(
                counting_backend.get_calls(),
                0,
                "foreground reads of persisted local extents should use range reads"
            );
            assert_eq!(
                counting_backend.read_into_calls(),
                2,
                "foreground reads should issue one range read per local extent"
            );
        });
    }

    #[test]
    fn foreground_cold_read_concurrency_caps_extreme_aimd_windows() {
        assert_eq!(
            DataReader::foreground_cold_read_concurrency(1024, 512),
            64,
            "foreground cold-prime should not create hundreds of active fetch futures for one oversized read"
        );
    }

    fn gated_test_vfs(
        tmp: &TempDir,
        suffix: &str,
    ) -> (
        Arc<Runtime>,
        Arc<StudioVfs>,
        Arc<RedbMetaEngine>,
        Arc<CountingLocalPayloadBackend>,
    ) {
        let (rt, mut vfs, meta) = make_unstarted_test_vfs(tmp, suffix);
        let backend = install_counting_backend(&mut vfs);
        (rt, vfs, meta, backend)
    }

    /// Proves the runtime still schedules work, which every WinFSP callback needs.
    fn assert_runtime_schedules_work(rt: &Runtime) {
        let (tx, rx) = std::sync::mpsc::channel();
        rt.spawn(async move { tx.send(()) });
        rx.recv_timeout(std::time::Duration::from_secs(10))
            .expect("a stalled local cache call must not stop the Tokio runtime");
    }

    #[test]
    fn stalled_payload_presence_checks_leave_runtime_workers_available() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta, backend) = gated_test_vfs(&tmp, "read-stalled-presence-check");
        let workers = rt.metrics().num_workers();
        backend.contains_gate.hold();
        let checks: Vec<_> = (0..workers as u64)
            .map(|object_id| {
                let vfs = vfs.clone();
                rt.spawn(async move { vfs.has_local_payload(object_id) })
            })
            .collect();
        backend.contains_gate.wait_entered(workers);

        assert_runtime_schedules_work(&rt);

        backend.contains_gate.release();
        for check in checks {
            assert!(!rt.block_on(check).expect("presence check task"));
        }
    }

    #[test]
    fn local_read_fan_out_takes_one_slot_per_concurrent_read() {
        const OBJECT_BYTES: usize = 2 * 1024 * 1024;
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta, backend) = gated_test_vfs(&tmp, "read-fan-out-slots");
        let object_ids = [8_110, 8_111];
        for object_id in object_ids {
            vfs.local_payload_backend()
                .put(object_id, &vec![7; OBJECT_BYTES], false)
                .expect("persist local payload");
        }
        let available = vfs.qos.foreground_local_io_available();
        backend.read_into_gate.hold();

        let read = rt.spawn({
            let vfs = vfs.clone();
            async move {
                let segments: Vec<_> = object_ids
                    .iter()
                    .enumerate()
                    .map(|(index, object_id)| {
                        let start = (index * OBJECT_BYTES) as u64;
                        ReadSegment {
                            range: read_range(start, start + OBJECT_BYTES as u64),
                            source: ReadSegmentSource::PendingExtent {
                                object_id: *object_id,
                                block_offset: 0,
                            },
                        }
                    })
                    .collect();
                let mut out = vec![0; OBJECT_BYTES * object_ids.len()];
                let reader = DataReader::new(&vfs, ROOT_INO, 0, out.len() as u64, None, None);
                reader.assemble_into(&segments, &mut out).await
            }
        });
        backend.read_into_gate.wait_entered(object_ids.len());

        assert_eq!(
            vfs.qos.foreground_local_io_available(),
            available - object_ids.len()
        );

        backend.read_into_gate.release();
        rt.block_on(read)
            .expect("fan-out task")
            .expect("fan-out read");
        assert_eq!(vfs.qos.foreground_local_io_available(), available);
    }

    #[test]
    fn write_path_staging_waits_for_a_local_io_slot() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "write-staging-slot");
        let available = vfs.qos.foreground_local_io_available();
        vfs.qos
            .forget_foreground_local_io_permits_for_test(available);
        // With no slots left, neither call can reach the backend before the timeout.
        let pending = std::time::Duration::from_millis(100);
        rt.block_on(async {
            assert!(
                tokio::time::timeout(
                    pending,
                    vfs.payload_store_put_batch_async(vec![LocalPayloadPut {
                        object_id: 8_120,
                        data: Bytes::from_static(b"staged"),
                        evictable: false,
                    }]),
                )
                .await
                .is_err()
            );
            assert!(
                tokio::time::timeout(pending, vfs.upload_stage_link_batch_async(vec![8_120]))
                    .await
                    .is_err()
            );
        });
        assert!(!vfs.local_payload_backend().contains(8_120));
    }

    #[test]
    fn stalled_local_reads_beyond_the_limit_wait_without_stopping_other_requests() {
        const LIMIT: usize = 2;
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta, backend) = gated_test_vfs(&tmp, "read-stalled-local-limit");
        let object_id = 8_100;
        let data = b"payload behind a stalled open";
        vfs.local_payload_backend()
            .put(object_id, data, false)
            .expect("persist local payload");
        let excess = vfs.qos.foreground_local_io_available() - LIMIT;
        vfs.qos.forget_foreground_local_io_permits_for_test(excess);
        backend.read_into_gate.hold();

        let reads: Vec<_> = (0..LIMIT * 2)
            .map(|_| {
                let vfs = vfs.clone();
                rt.spawn(async move {
                    let mut out = vec![0; data.len()];
                    let read = vfs
                        .payload_store_read_into_async(object_id, 0, &mut out)
                        .await
                        .expect("local read");
                    assert_eq!(read, Some(data.len()));
                    assert_eq!(out, data);
                })
            })
            .collect();
        backend.read_into_gate.wait_entered(LIMIT);

        // Metadata reads and runtime scheduling stay available for dispatcher threads.
        assert_runtime_schedules_work(&rt);
        let (attr_tx, attr_rx) = std::sync::mpsc::channel();
        let dispatcher_vfs = vfs.clone();
        std::thread::spawn(move || attr_tx.send(dispatcher_vfs.getattr(ROOT_INO)));
        let attr = attr_rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("getattr must not wait for a stalled local read")
            .expect("getattr during stall");
        assert_eq!(attr.ino, ROOT_INO);
        assert_eq!(vfs.qos.foreground_local_io_available(), 0);
        assert_eq!(backend.read_into_gate.entered(), LIMIT);

        backend.read_into_gate.release();
        for read in reads {
            rt.block_on(read).expect("limited read task");
        }
        assert_eq!(vfs.qos.foreground_local_io_available(), LIMIT);
    }
}
