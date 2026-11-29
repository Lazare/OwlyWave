// Copyright 2024 RisingWave Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::cmp::min;
use std::collections::VecDeque;
use std::future::{Future, pending, ready};
use std::mem::take;
use std::sync::Arc;
use std::time::Duration;

use anyhow::anyhow;
use futures::future::{Either, try_join_all};
use futures::{FutureExt, Stream, TryFutureExt, TryStreamExt, pin_mut};
use risingwave_common::array::StreamChunk;
use risingwave_common::hash::VnodeBitmapExt;
use risingwave_common::metrics::LabelGuardedIntCounter;
use risingwave_common::row::OwnedRow;
use risingwave_common::util::epoch::{Epoch, EpochPair};
use risingwave_common_rate_limit::{MonitoredRateLimiter, RateLimit, RateLimiter};
use risingwave_hummock_sdk::HummockReadEpoch;
use risingwave_pb::batch_plan::ScanRange;
use risingwave_pb::common::PbThrottleType;
use risingwave_storage::StateStore;
use risingwave_storage::store::PrefetchOptions;
use risingwave_storage::table::ChangeLogRow;
use risingwave_storage::table::batch_table::{BatchTable, PkScanRange};
use tokio::select;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::time::sleep;

use crate::executor::backfill::snapshot_backfill::receive_next_barrier;
use crate::executor::backfill::snapshot_backfill::state::{
    BackfillState, EpochBackfillProgress, VnodeBackfillProgress,
};
use crate::executor::backfill::snapshot_backfill::vnode_stream::VnodeStream;
use crate::executor::backfill::utils::{
    UpstreamStreamKeyUpdateNormalizer, create_builder, mapping_message,
};
use crate::executor::monitor::StreamingMetrics;
use crate::executor::prelude::{StateTable, StreamExt, try_stream};
use crate::executor::{
    ActorContextRef, Barrier, BoxedMessageStream, DispatcherBarrier, DispatcherMessage, Execute,
    MergeExecutorInput, Message, Mutation, StreamExecutorError, StreamExecutorResult,
    expect_first_barrier,
};
use crate::task::CreateMviewProgressReporter;

pub struct SnapshotBackfillExecutor<S: StateStore> {
    /// Upstream table
    upstream_table: BatchTable<S>,

    /// Backfill progress table
    progress_state_table: StateTable<S>,

    /// Upstream with the same schema with the upstream table.
    upstream: Option<MergeExecutorInput>,

    /// The column indices need to be forwarded to the downstream from the upstream and table scan.
    output_indices: Vec<usize>,

    /// Current executor stream-key indices in the output schema.
    stream_key: Vec<usize>,

    progress: CreateMviewProgressReporter,

    chunk_size: usize,
    rate_limiter: MonitoredRateLimiter,

    barrier_rx: UnboundedReceiver<Barrier>,

    actor_ctx: ActorContextRef,
    metrics: Arc<StreamingMetrics>,

    snapshot_epoch: Option<u64>,
    /// (`eq_prefix`, `range_bounds`) for pk scan range pushdown.
    pk_scan_range: PkScanRange,
}

impl<S: StateStore> SnapshotBackfillExecutor<S> {
    fn build_pk_scan_range(
        pb_scan_range: Option<&ScanRange>,
        upstream_table: &BatchTable<S>,
    ) -> StreamExecutorResult<PkScanRange> {
        match pb_scan_range {
            Some(scan_range) => Ok(PkScanRange::new(
                scan_range.clone(),
                upstream_table.pk_serializer().get_data_types().to_vec(),
            )?),
            None => Ok(PkScanRange::full()),
        }
    }

    #[expect(clippy::too_many_arguments)]
    pub(crate) fn new(
        upstream_table: BatchTable<S>,
        progress_state_table: StateTable<S>,
        upstream: Option<MergeExecutorInput>,
        pb_pk_scan_range: Option<&ScanRange>,
        output_indices: Vec<usize>,
        stream_key: Vec<usize>,
        actor_ctx: ActorContextRef,
        progress: CreateMviewProgressReporter,
        chunk_size: usize,
        rate_limit: RateLimit,
        barrier_rx: UnboundedReceiver<Barrier>,
        metrics: Arc<StreamingMetrics>,
        snapshot_epoch: Option<u64>,
    ) -> StreamExecutorResult<Self> {
        if let Some(upstream) = &upstream {
            assert_eq!(&upstream.info.schema, upstream_table.schema());
        }
        if upstream_table.pk_in_output_indices().is_none() {
            panic!(
                "storage table should include all pk columns in output: pk_indices: {:?}, output_indices: {:?}, schema: {:?}",
                upstream_table.pk_indices(),
                upstream_table.output_indices(),
                upstream_table.schema()
            )
        };
        assert!(
            stream_key.iter().all(|idx| *idx < output_indices.len()),
            "stream key indices should refer to output schema: stream_key: {:?}, output_indices: {:?}",
            stream_key,
            output_indices
        );
        let pk_scan_range = Self::build_pk_scan_range(pb_pk_scan_range, &upstream_table)?;
        if !matches!(rate_limit, RateLimit::Disabled) {
            trace!(
                ?rate_limit,
                "create snapshot backfill executor with rate limit"
            );
        }
        let rate_limiter = RateLimiter::new(rate_limit).monitored(upstream_table.table_id());
        Ok(Self {
            upstream_table,
            progress_state_table,
            upstream,
            output_indices,
            stream_key,
            progress,
            chunk_size,
            rate_limiter,
            barrier_rx,
            actor_ctx,
            metrics,
            snapshot_epoch,
            pk_scan_range,
        })
    }

    #[try_stream(ok = Message, error = StreamExecutorError)]
    async fn execute_inner(mut self) {
        trace!("snapshot backfill executor start");
        let upstream = if let Some(mut upstream) = self.upstream {
            let first_upstream_barrier = expect_first_barrier(&mut upstream).await?;
            trace!(epoch = ?first_upstream_barrier.epoch, "get first upstream barrier");
            Some((first_upstream_barrier, upstream))
        } else {
            None
        };
        let first_recv_barrier = receive_next_barrier(&mut self.barrier_rx).await?;
        trace!(epoch = ?first_recv_barrier.epoch, "get first inject barrier");
        let should_snapshot_backfill: Option<u64> = if let Some(snapshot_epoch) =
            self.snapshot_epoch
        {
            if let Some((first_upstream_barrier, _)) = &upstream {
                if first_upstream_barrier.epoch != first_recv_barrier.epoch {
                    assert!(snapshot_epoch <= first_upstream_barrier.epoch.prev);
                    Some(snapshot_epoch)
                } else {
                    None
                }
            } else {
                // must go through snapshot backfill when having no upstream
                Some(snapshot_epoch)
            }
        } else {
            // when snapshot epoch is not set, the StreamNode must be created previously and has finished the backfill
            if cfg!(debug_assertions) {
                panic!(
                    "snapshot epoch not set. first_upstream_epoch: {:?}, first_recv_epoch: {:?}",
                    upstream.map(|(first_upstream_barrier, _)| first_upstream_barrier.epoch),
                    first_recv_barrier.epoch
                );
            } else {
                let (first_upstream_barrier, _) = upstream
                    .as_ref()
                    .ok_or_else(|| anyhow!("no upstream while snapshot epoch not set"))?;
                warn!(first_upstream_epoch = ?first_upstream_barrier.epoch, first_recv_epoch=?first_recv_barrier.epoch, "snapshot epoch not set");
                assert_eq!(first_upstream_barrier.epoch, first_recv_barrier.epoch);
                None
            }
        };
        let first_recv_barrier_epoch = first_recv_barrier.epoch;
        let initial_backfill_paused =
            first_recv_barrier.is_backfill_pause_on_startup(self.actor_ctx.fragment_id);
        yield Message::Barrier(first_recv_barrier);
        let mut backfill_state = BackfillState::new(
            self.progress_state_table,
            first_recv_barrier_epoch,
            self.upstream_table.pk_serializer().clone(),
        )
        .await?;

        let (mut barrier_epoch, mut need_report_finish, upstream) = {
            if let Some(snapshot_epoch) = should_snapshot_backfill {
                let table_id_str = format!("{}", self.upstream_table.table_id());
                let actor_id_str = format!("{}", self.actor_ctx.id);

                let consume_upstream_row_count = self
                    .metrics
                    .snapshot_backfill_consume_row_count
                    .with_guarded_label_values(&[
                        table_id_str.as_str(),
                        actor_id_str.as_str(),
                        "consume_upstream",
                    ]);

                let upstream_buffer = if let Some((first_upstream_barrier, upstream)) = upstream {
                    SnapshotBackfillUpstream::Buffer(UpstreamBuffer::new(
                        upstream,
                        first_upstream_barrier,
                        consume_upstream_row_count,
                    ))
                } else {
                    SnapshotBackfillUpstream::Empty
                };

                // Phase 1: consume upstream snapshot
                let (mut barrier_epoch, upstream_buffer) = if first_recv_barrier_epoch.prev
                    < snapshot_epoch
                {
                    trace!(
                        table_id = %self.upstream_table.table_id(),
                        snapshot_epoch,
                        barrier_epoch = ?first_recv_barrier_epoch,
                        "start consuming snapshot"
                    );
                    // While the snapshot is consumed, a separate task drains the upstream, see
                    // `SnapshotPhaseUpstreamDrain`.
                    let mut upstream_drain = upstream_buffer.start_draining();
                    {
                        let consuming_snapshot_row_count = self
                            .metrics
                            .snapshot_backfill_consume_row_count
                            .with_guarded_label_values(&[
                                table_id_str.as_str(),
                                actor_id_str.as_str(),
                                "consuming_snapshot",
                            ]);
                        let snapshot_stream = make_consume_snapshot_stream(
                            &self.upstream_table,
                            snapshot_epoch,
                            self.chunk_size,
                            &self.rate_limiter,
                            &mut self.barrier_rx,
                            &mut self.progress,
                            &mut backfill_state,
                            first_recv_barrier_epoch,
                            initial_backfill_paused,
                            &self.actor_ctx,
                            &self.pk_scan_range,
                        );

                        pin_mut!(snapshot_stream);

                        while let Some(message) = upstream_drain
                            .run_future(snapshot_stream.try_next())
                            .await?
                        {
                            if let Message::Chunk(chunk) = &message {
                                consuming_snapshot_row_count.inc_by(chunk.cardinality() as _);
                            }
                            yield message;
                        }
                    }

                    let recv_barrier = self.barrier_rx.recv().await.expect("should exist");
                    let recv_barrier_epoch = recv_barrier.epoch;
                    assert_eq!(snapshot_epoch, recv_barrier_epoch.prev);
                    let post_commit = backfill_state.commit(recv_barrier.epoch).await?;
                    yield Message::Barrier(recv_barrier);
                    post_commit.post_yield_barrier(None).await?;
                    let upstream_buffer = upstream_drain.stop_draining().await?;
                    (
                        recv_barrier_epoch,
                        upstream_buffer.start_consuming_log_store(snapshot_epoch),
                    )
                } else {
                    trace!(
                        table_id = %self.upstream_table.table_id(),
                        snapshot_epoch,
                        barrier_epoch = ?first_recv_barrier_epoch,
                        "skip consuming snapshot"
                    );
                    (
                        first_recv_barrier_epoch,
                        upstream_buffer.start_consuming_log_store(first_recv_barrier_epoch.prev),
                    )
                };

                // Phase 2: consume upstream log store
                match upstream_buffer {
                    Either::Left(upstream_buffer) => {
                        let initial_pending_lag =
                            if let SnapshotBackfillUpstream::Buffer(upstream_buffer) =
                                &upstream_buffer
                            {
                                Some(Duration::from_millis(
                                    Epoch(upstream_buffer.pending_epoch_lag()).physical_time(),
                                ))
                            } else {
                                None
                            };
                        trace!(
                            ?barrier_epoch,
                            table_id = %self.upstream_table.table_id(),
                            ?initial_pending_lag,
                            "start consuming log store"
                        );
                        // While the log store is consumed, a separate task polls the upstream as
                        // far as the lag allows, see `LogStorePhaseUpstreamDrain`.
                        let mut upstream_buffer = upstream_buffer.start_draining();

                        let consuming_log_store_row_count = self
                            .metrics
                            .snapshot_backfill_consume_row_count
                            .with_guarded_label_values(&[
                                table_id_str.as_str(),
                                actor_id_str.as_str(),
                                "consuming_log_store",
                            ]);
                        let mut pending_non_checkpoint_barrier: Vec<EpochPair> = vec![];
                        loop {
                            let barrier = receive_next_barrier(&mut self.barrier_rx).await?;
                            assert_eq!(barrier_epoch.curr, barrier.epoch.prev);
                            let is_finished = upstream_buffer.consumed_epoch(barrier.epoch).await?;
                            // Disable calling next_epoch, because, if barrier_epoch.prev is a checkpoint epoch,
                            // next_epoch(barrier_epoch.prev) is actually waiting for the committed epoch.
                            // However, upstream_buffer's is_polling_epoch_data can be false, since just received
                            // the checkpoint barrier_epoch.prev. And then the upstream_buffer may stop polling upstream
                            // when the max_pending_epoch_lag is small. When upstream is not polled, the barrier of the next
                            // committed epoch cannot be collected.
                            // {
                            //     // we must call `next_epoch` after `consumed_epoch`, and otherwise in `next_epoch`
                            //     // we may block the upstream, and the upstream never get a chance to finish the `next_epoch`
                            //     let next_prev_epoch = upstream_buffer
                            //         .run_future(self.upstream_table.next_epoch(barrier_epoch.prev))
                            //         .await?;
                            //     assert_eq!(next_prev_epoch, barrier.epoch.prev);
                            // }
                            barrier_epoch = barrier.epoch;
                            if barrier.kind.is_checkpoint() {
                                let pending_non_checkpoint_barrier =
                                    take(&mut pending_non_checkpoint_barrier);
                                let end_epoch = barrier_epoch.prev;
                                let start_epoch = pending_non_checkpoint_barrier
                                    .first()
                                    .map(|epoch| epoch.prev)
                                    .unwrap_or(end_epoch);
                                trace!(?barrier_epoch, kind = ?barrier.kind, ?pending_non_checkpoint_barrier, "start consume epoch change log");
                                // The upstream is polled concurrently by the drain task so that we won't have back-pressure
                                // on the upstream. Otherwise, in `batch_iter_log_with_pk_bounds`, we may wait upstream epoch to be committed,
                                // and the back-pressure may cause the upstream unable to consume the barrier and then cause deadlock.
                                // `run_future` fails as soon as the drain task fails.
                                let mut stream = upstream_buffer
                                    .run_future(make_log_stream(
                                        &self.upstream_table,
                                        start_epoch,
                                        end_epoch,
                                        None,
                                        self.chunk_size,
                                    ))
                                    .await?;
                                while let Some(chunk) =
                                    upstream_buffer.run_future(stream.try_next()).await?
                                {
                                    trace!(
                                        ?barrier_epoch,
                                        size = chunk.cardinality(),
                                        "consume change log yield chunk",
                                    );
                                    consuming_log_store_row_count.inc_by(chunk.cardinality() as _);
                                    yield Message::Chunk(chunk);
                                }

                                trace!(?barrier_epoch, "after consume change log");

                                stream
                                    .for_vnode_pk_progress(|vnode, row_count, progress| {
                                        assert_eq!(progress, None);
                                        backfill_state.finish_epoch(
                                            vnode,
                                            barrier.epoch.prev,
                                            row_count,
                                        );
                                    })
                                    .await?;
                            } else {
                                pending_non_checkpoint_barrier.push(barrier.epoch);
                            }

                            if let Some(pending_epoch_lag) =
                                upstream_buffer.pending_epoch_lag().await?
                            {
                                if is_finished {
                                    assert_eq!(pending_epoch_lag, 0);
                                    assert!(pending_non_checkpoint_barrier.is_empty());
                                    self.progress.finish_consuming_log_store(barrier.epoch);
                                } else {
                                    self.progress.update_create_mview_log_store_progress(
                                        barrier.epoch,
                                        pending_epoch_lag,
                                    );
                                }
                            }

                            let post_commit = backfill_state.commit(barrier.epoch).await?;
                            let update_vnode_bitmap =
                                barrier.as_update_vnode_bitmap(self.actor_ctx.id);
                            yield Message::Barrier(barrier);
                            post_commit.post_yield_barrier(None).await?;
                            if update_vnode_bitmap.is_some() {
                                return Err(anyhow!(
                                    "should not update vnode bitmap during consuming log store"
                                )
                                .into());
                            }

                            if is_finished {
                                assert!(
                                    pending_non_checkpoint_barrier.is_empty(),
                                    "{pending_non_checkpoint_barrier:?}"
                                );
                                break;
                            }
                        }
                        trace!(
                            ?barrier_epoch,
                            table_id = %self.upstream_table.table_id(),
                            "finish consuming log store"
                        );

                        (
                            barrier_epoch,
                            false,
                            upstream_buffer.start_consuming_upstream().await?,
                        )
                    }
                    Either::Right(upstream) => {
                        trace!(
                            ?barrier_epoch,
                            table_id = %self.upstream_table.table_id(),
                            "skip consuming log store and start consuming upstream directly"
                        );

                        (barrier_epoch, true, upstream)
                    }
                }
            } else {
                let (first_upstream_barrier, _) = upstream
                    .as_ref()
                    .expect("should have upstream when skipping snapshot backfill");
                backfill_state
                    .latest_progress()
                    .for_each(|(vnode, progress)| {
                        let progress = progress.expect("should not be empty");
                        assert_eq!(
                            progress.epoch, first_upstream_barrier.epoch.prev,
                            "vnode: {:?}",
                            vnode
                        );
                        assert_eq!(
                            progress.progress,
                            EpochBackfillProgress::Consumed,
                            "vnode: {:?}",
                            vnode
                        );
                    });
                trace!(
                    table_id = %self.upstream_table.table_id(),
                    "skip backfill"
                );
                let (first_upstream_barrier, upstream) =
                    upstream.expect("should have upstream when skipping snapshot backfill");
                assert_eq!(first_upstream_barrier.epoch, first_recv_barrier_epoch);
                (first_upstream_barrier.epoch, true, upstream)
            }
        };
        let current_stream_key_indices = self
            .stream_key
            .iter()
            .map(|idx| self.output_indices[*idx])
            .collect();
        let update_normalizer = UpstreamStreamKeyUpdateNormalizer::new(
            &upstream.info.stream_key,
            current_stream_key_indices,
        );
        let mut upstream = upstream.into_executor(self.barrier_rx).execute();
        let mut epoch_row_count = 0;
        // Phase 3: consume upstream
        while let Some(msg) = upstream.try_next().await? {
            let Some(msg) = update_normalizer.normalize_message(msg) else {
                continue;
            };
            match msg {
                Message::Barrier(barrier) => {
                    assert_eq!(barrier.epoch.prev, barrier_epoch.curr);
                    self.upstream_table
                        .vnodes()
                        .iter_vnodes()
                        .for_each(|vnode| {
                            // Note: the `epoch_row_count` is the accumulated row count of all vnodes of the current
                            // executor.
                            backfill_state.finish_epoch(vnode, barrier.epoch.prev, epoch_row_count);
                        });
                    epoch_row_count = 0;
                    let update_vnode_bitmap = barrier.as_update_vnode_bitmap(self.actor_ctx.id);
                    barrier_epoch = barrier.epoch;
                    if need_report_finish {
                        need_report_finish = false;
                        self.progress.finish_consuming_log_store(barrier_epoch);
                    }
                    let post_commit = backfill_state.commit(barrier.epoch).await?;
                    yield Message::Barrier(barrier);
                    if let Some(new_vnode_bitmap) =
                        post_commit.post_yield_barrier(update_vnode_bitmap).await?
                    {
                        let _prev_vnode_bitmap =
                            self.upstream_table.update_vnode_bitmap(new_vnode_bitmap);
                        backfill_state
                            .latest_progress()
                            .for_each(|(vnode, progress)| {
                                let progress = progress.expect("should not be empty");
                                assert_eq!(
                                    progress.epoch, barrier_epoch.prev,
                                    "vnode {:?} has unexpected progress epoch",
                                    vnode
                                );
                                assert_eq!(
                                    progress.progress,
                                    EpochBackfillProgress::Consumed,
                                    "vnode {:?} has unexpected progress",
                                    vnode
                                );
                            });
                    }
                }
                msg => {
                    if let Message::Chunk(chunk) = &msg {
                        epoch_row_count += chunk.cardinality();
                    }
                    yield msg;
                }
            }
        }
    }
}

impl<S: StateStore> Execute for SnapshotBackfillExecutor<S> {
    fn execute(self: Box<Self>) -> BoxedMessageStream {
        let output_indices = self.output_indices.clone();
        self.execute_inner()
            .filter_map(move |result| {
                ready({
                    match result {
                        Ok(message) => mapping_message(message, &output_indices).map(Ok),
                        Err(e) => Some(Err(e)),
                    }
                })
            })
            .boxed()
    }
}

struct ConsumingSnapshot;
struct ConsumingLogStore;

#[derive(Debug)]
struct PendingBarriers {
    first_upstream_barrier_epoch: EpochPair,

    /// Pending non-checkpoint barriers before receiving the next checkpoint barrier
    /// Newer barrier at the front
    pending_non_checkpoint_barriers: VecDeque<DispatcherBarrier>,

    /// In the outer `VecDeque`, newer barriers at the front.
    /// In the inner `VecDeque`, newer barrier at the front, with the first barrier as checkpoint barrier,
    /// and others as non-checkpoint barrier
    checkpoint_barrier_groups: VecDeque<VecDeque<DispatcherBarrier>>,
}

impl PendingBarriers {
    fn new(first_upstream_barrier: DispatcherBarrier) -> Self {
        Self {
            first_upstream_barrier_epoch: first_upstream_barrier.epoch,
            pending_non_checkpoint_barriers: Default::default(),
            checkpoint_barrier_groups: VecDeque::from_iter([VecDeque::from_iter([
                first_upstream_barrier,
            ])]),
        }
    }

    fn add(&mut self, barrier: DispatcherBarrier) {
        let is_checkpoint = barrier.kind.is_checkpoint();
        self.pending_non_checkpoint_barriers.push_front(barrier);
        if is_checkpoint {
            self.checkpoint_barrier_groups
                .push_front(take(&mut self.pending_non_checkpoint_barriers));
        }
    }

    fn pop(&mut self) -> Option<VecDeque<DispatcherBarrier>> {
        self.checkpoint_barrier_groups.pop_back()
    }

    /// Whether no barrier received from upstream is pending.
    fn is_empty(&self) -> bool {
        self.checkpoint_barrier_groups.is_empty() && self.pending_non_checkpoint_barriers.is_empty()
    }

    fn consume_epoch(&mut self, epoch: EpochPair) {
        // The oldest pending barrier is in the oldest checkpoint group. When the next checkpoint
        // barrier has not been received from upstream yet, it is the oldest of the non-checkpoint
        // barriers received after the last checkpoint barrier.
        let in_checkpoint_group = !self.checkpoint_barrier_groups.is_empty();
        let barriers = if in_checkpoint_group {
            self.checkpoint_barrier_groups
                .back_mut()
                .expect("non-empty")
        } else {
            &mut self.pending_non_checkpoint_barriers
        };
        let oldest_upstream_barrier = barriers.back().expect("non-empty");
        assert!(
            oldest_upstream_barrier.epoch.prev >= epoch.prev,
            "oldest upstream barrier has epoch {:?} earlier than epoch to consume {:?}",
            oldest_upstream_barrier.epoch,
            epoch
        );
        if oldest_upstream_barrier.epoch.prev == epoch.prev {
            assert_eq!(oldest_upstream_barrier.epoch, epoch);
            barriers.pop_back();
            if in_checkpoint_group && barriers.is_empty() {
                self.checkpoint_barrier_groups.pop_back();
            }
        }
    }

    fn latest_epoch(&self) -> Option<EpochPair> {
        self.pending_non_checkpoint_barriers
            .front()
            .or_else(|| {
                self.checkpoint_barrier_groups
                    .front()
                    .and_then(|barriers| barriers.front())
            })
            .map(|barrier| barrier.epoch)
    }

    fn has_checkpoint_epoch(&self) -> bool {
        !self.checkpoint_barrier_groups.is_empty()
    }
}

enum SnapshotBackfillUpstream<S> {
    Empty,
    Buffer(UpstreamBuffer<S>),
}

impl SnapshotBackfillUpstream<ConsumingSnapshot> {
    fn start_draining(self) -> SnapshotPhaseUpstream {
        match self {
            SnapshotBackfillUpstream::Empty => SnapshotPhaseUpstream::Empty,
            SnapshotBackfillUpstream::Buffer(buffer) => {
                SnapshotPhaseUpstream::Draining(SnapshotPhaseUpstreamDrain::spawn(buffer))
            }
        }
    }

    fn start_consuming_log_store(
        self,
        consumed_epoch: u64,
    ) -> Either<SnapshotBackfillUpstream<ConsumingLogStore>, MergeExecutorInput> {
        match self {
            SnapshotBackfillUpstream::Empty => Either::Left(SnapshotBackfillUpstream::Empty),
            SnapshotBackfillUpstream::Buffer(buffer) => {
                match buffer.start_consuming_log_store(consumed_epoch) {
                    Either::Left(buffer) => Either::Left(SnapshotBackfillUpstream::Buffer(buffer)),
                    Either::Right(input) => Either::Right(input),
                }
            }
        }
    }
}

impl SnapshotBackfillUpstream<ConsumingLogStore> {
    fn start_draining(self) -> LogStorePhaseUpstream {
        match self {
            SnapshotBackfillUpstream::Empty => LogStorePhaseUpstream::Empty,
            SnapshotBackfillUpstream::Buffer(buffer) => {
                LogStorePhaseUpstream::Draining(LogStorePhaseUpstreamDrain::spawn(buffer))
            }
        }
    }
}

/// The upstream of the executor while the snapshot is consumed.
enum SnapshotPhaseUpstream {
    Empty,
    Draining(SnapshotPhaseUpstreamDrain),
}

impl SnapshotPhaseUpstream {
    async fn run_future<T, E: Into<StreamExecutorError>>(
        &mut self,
        future: impl Future<Output = Result<T, E>>,
    ) -> StreamExecutorResult<T> {
        match self {
            SnapshotPhaseUpstream::Empty => future.await.map_err(Into::into),
            SnapshotPhaseUpstream::Draining(drain) => drain.run_future(future).await,
        }
    }

    async fn stop_draining(
        self,
    ) -> StreamExecutorResult<SnapshotBackfillUpstream<ConsumingSnapshot>> {
        match self {
            SnapshotPhaseUpstream::Empty => Ok(SnapshotBackfillUpstream::Empty),
            SnapshotPhaseUpstream::Draining(drain) => {
                Ok(SnapshotBackfillUpstream::Buffer(drain.stop().await?))
            }
        }
    }
}

/// The upstream of the executor while the log store is consumed.
enum LogStorePhaseUpstream {
    Empty,
    Draining(LogStorePhaseUpstreamDrain),
}

impl LogStorePhaseUpstream {
    async fn run_future<T, E: Into<StreamExecutorError>>(
        &mut self,
        future: impl Future<Output = Result<T, E>>,
    ) -> StreamExecutorResult<T> {
        match self {
            LogStorePhaseUpstream::Empty => future.await.map_err(Into::into),
            LogStorePhaseUpstream::Draining(drain) => drain.run_future(future).await,
        }
    }

    async fn consumed_epoch(&mut self, epoch: EpochPair) -> StreamExecutorResult<bool> {
        match self {
            LogStorePhaseUpstream::Empty => Ok(false),
            LogStorePhaseUpstream::Draining(drain) => {
                drain
                    .request(|result_tx| LogStoreDrainRequest::ConsumedEpoch { epoch, result_tx })
                    .await
            }
        }
    }

    /// The lag of the upstream, or `None` without upstream.
    async fn pending_epoch_lag(&mut self) -> StreamExecutorResult<Option<u64>> {
        match self {
            LogStorePhaseUpstream::Empty => Ok(None),
            LogStorePhaseUpstream::Draining(drain) => drain
                .request(|result_tx| LogStoreDrainRequest::PendingEpochLag { result_tx })
                .await
                .map(Some),
        }
    }

    async fn start_consuming_upstream(self) -> StreamExecutorResult<MergeExecutorInput> {
        match self {
            LogStorePhaseUpstream::Empty => {
                unreachable!("unlike to start consuming upstream when having no upstream")
            }
            LogStorePhaseUpstream::Draining(drain) => {
                Ok(drain.stop().await?.start_consuming_upstream())
            }
        }
    }
}

/// Polls the upstream of the executor in a separate task.
///
/// The executor runs in the task of its actor, which only polls it when the downstream asks for
/// the next message, and which also runs the operators that follow it in the actor. While these
/// operators process the output of the executor (for example a join or an aggregation in the same
/// actor), or while the output of the actor is back-pressured, the executor is not polled at all.
/// Polling the upstream only from the executor then leaves the upstream actor blocked on its
/// dispatcher, and the upstream, which is part of the graph of the database, holds the barriers of
/// the whole database for as long as the job being created is busy.
///
/// The task owns the buffer of upstream barriers, and the executor sends it requests (`R`). The
/// task stops when the executor drops the sender of requests, and then returns the buffer.
struct UpstreamDrain<S, R> {
    request_tx: Option<UnboundedSender<R>>,
    handle: Option<tokio::task::JoinHandle<StreamExecutorResult<UpstreamBuffer<S>>>>,
}

impl<S: Send + 'static, R: Send + 'static> UpstreamDrain<S, R> {
    fn spawn_with<F>(drain: impl FnOnce(UnboundedReceiver<R>) -> F) -> Self
    where
        F: Future<Output = StreamExecutorResult<UpstreamBuffer<S>>> + Send + 'static,
    {
        let (request_tx, request_rx) = unbounded_channel();
        let handle = tokio::spawn(drain(request_rx));
        Self {
            request_tx: Some(request_tx),
            handle: Some(handle),
        }
    }

    fn handle_mut(
        &mut self,
    ) -> &mut tokio::task::JoinHandle<StreamExecutorResult<UpstreamBuffer<S>>> {
        self.handle
            .as_mut()
            .expect("the drain task runs until it is stopped")
    }

    /// Runs the future, and fails as soon as the drain task fails.
    async fn run_future<T, E: Into<StreamExecutorError>>(
        &mut self,
        future: impl Future<Output = Result<T, E>>,
    ) -> StreamExecutorResult<T> {
        let handle = self.handle_mut();
        select! {
            biased;
            result = handle => {
                // The task only ends by itself on error. It is not polled again: the error ends
                // the executor.
                Err(Self::exit_error(result))
            }
            result = future => {
                result.map_err(Into::into)
            }
        }
    }

    /// Sends a request to the drain task and waits for its result.
    async fn request<T>(
        &mut self,
        request: impl FnOnce(tokio::sync::oneshot::Sender<T>) -> R,
    ) -> StreamExecutorResult<T> {
        let (result_tx, result_rx) = tokio::sync::oneshot::channel();
        let sent = self
            .request_tx
            .as_ref()
            .expect("the drain task runs until it is stopped")
            .send(request(result_tx))
            .is_ok();
        if sent && let Ok(result) = result_rx.await {
            return Ok(result);
        }
        // The task has ended by itself on error.
        let result = self.handle_mut().await;
        Err(Self::exit_error(result))
    }

    fn exit_error(
        result: Result<StreamExecutorResult<UpstreamBuffer<S>>, tokio::task::JoinError>,
    ) -> StreamExecutorError {
        match result {
            Ok(Ok(_)) => anyhow!("snapshot backfill upstream drain stopped unexpectedly").into(),
            Ok(Err(e)) => e,
            Err(e) => anyhow!("snapshot backfill upstream drain failed: {}", e).into(),
        }
    }

    /// Stops the drain task and returns the buffer with the barriers received so far.
    async fn stop(mut self) -> StreamExecutorResult<UpstreamBuffer<S>> {
        // Dropping the sender stops the task, which may also have ended by itself on error.
        drop(self.request_tx.take().expect("stopped only once"));
        let handle = self.handle.take().expect("stopped only once");
        match handle.await {
            Ok(result) => result,
            Err(e) => Err(anyhow!("snapshot backfill upstream drain failed: {}", e).into()),
        }
    }
}

impl<S, R> Drop for UpstreamDrain<S, R> {
    fn drop(&mut self) {
        // The executor is dropped without stopping the drain (error or actor stopped).
        if let Some(handle) = self.handle.take() {
            handle.abort();
        }
    }
}

/// Drains the upstream while the snapshot is consumed.
///
/// The data received from the upstream during this phase is discarded anyway (it is read from the
/// log store afterwards), and the received barriers are only buffered without limit, so a task
/// that only does that keeps the upstream independent of the progress of the job, as intended for
/// this phase. The executor sends no request: it only stops the task.
type SnapshotPhaseUpstreamDrain = UpstreamDrain<ConsumingSnapshot, std::convert::Infallible>;

impl SnapshotPhaseUpstreamDrain {
    fn spawn(buffer: UpstreamBuffer<ConsumingSnapshot>) -> Self {
        Self::spawn_with(move |request_rx| Self::drain(buffer, request_rx))
    }

    async fn drain(
        mut buffer: UpstreamBuffer<ConsumingSnapshot>,
        mut request_rx: UnboundedReceiver<std::convert::Infallible>,
    ) -> StreamExecutorResult<UpstreamBuffer<ConsumingSnapshot>> {
        loop {
            // Stopping drops the pending poll of the upstream, which does not lose any message:
            // the buffer is updated as soon as a message is received.
            select! {
                biased;
                _ = request_rx.recv() => {
                    break;
                }
                result = buffer.consume_until_next_barrier() => {
                    result?;
                }
            }
        }
        Ok(buffer)
    }
}

enum LogStoreDrainRequest {
    /// See `UpstreamBuffer::consumed_epoch`.
    ConsumedEpoch {
        epoch: EpochPair,
        result_tx: tokio::sync::oneshot::Sender<bool>,
    },
    PendingEpochLag {
        result_tx: tokio::sync::oneshot::Sender<u64>,
    },
}

/// Polls the upstream while the log store is consumed, as far as the lag allows.
///
/// During this phase the upstream is back-pressured on purpose: it is only polled while
/// `UpstreamBuffer::can_consume_upstream`, i.e. until the next upstream checkpoint barrier when
/// some data of the current checkpoint interval has been received, or while its lag is below
/// `max_pending_epoch_lag`, which decreases as the executor consumes epochs so that the job
/// catches up with its upstream. The task polls the upstream under exactly these conditions,
/// including while the executor is not polled because its downstream processes the replayed
/// change log. Without it, the upstream is only polled while the executor waits for the change
/// log in `run_future`: an upstream allowed to go on stays blocked on its dispatcher for as long
/// as the job processes a large range of the change log.
type LogStorePhaseUpstreamDrain = UpstreamDrain<ConsumingLogStore, LogStoreDrainRequest>;

impl LogStorePhaseUpstreamDrain {
    fn spawn(buffer: UpstreamBuffer<ConsumingLogStore>) -> Self {
        Self::spawn_with(move |request_rx| Self::drain(buffer, request_rx))
    }

    async fn drain(
        mut buffer: UpstreamBuffer<ConsumingLogStore>,
        mut request_rx: UnboundedReceiver<LogStoreDrainRequest>,
    ) -> StreamExecutorResult<UpstreamBuffer<ConsumingLogStore>> {
        loop {
            let request = {
                // Polls the upstream while it is allowed. Dropping this future when a request is
                // received does not lose any message: the buffer is updated as soon as a message
                // is received.
                let consume_upstream = async {
                    if buffer.is_finished() {
                        // The executor is about to consume the upstream directly.
                        pending().await
                    } else {
                        buffer.concurrently_consume_upstream().await
                    }
                };
                select! {
                    biased;
                    request = request_rx.recv() => request,
                    e = consume_upstream => {
                        return Err(e);
                    }
                }
            };
            match request {
                None => break,
                Some(LogStoreDrainRequest::ConsumedEpoch { epoch, result_tx }) => {
                    let is_finished = buffer.consumed_epoch(epoch).await?;
                    let _ = result_tx.send(is_finished);
                }
                Some(LogStoreDrainRequest::PendingEpochLag { result_tx }) => {
                    let _ = result_tx.send(buffer.pending_epoch_lag());
                }
            }
        }
        Ok(buffer)
    }
}

struct UpstreamBuffer<S> {
    upstream: MergeExecutorInput,
    max_pending_epoch_lag: u64,
    consumed_epoch: u64,
    /// Barriers received from upstream but not yet received the barrier from local barrier worker.
    upstream_pending_barriers: PendingBarriers,
    /// Whether we have started polling any upstream data before the next checkpoint barrier.
    /// When `true`, we should continue polling until the next checkpoint barrier, because
    /// some data in this epoch have been discarded and data in this epoch
    /// must be read from log store
    is_polling_epoch_data: bool,
    consume_upstream_row_count: LabelGuardedIntCounter,
    _phase: S,
}

impl UpstreamBuffer<ConsumingSnapshot> {
    fn new(
        upstream: MergeExecutorInput,
        first_upstream_barrier: DispatcherBarrier,
        consume_upstream_row_count: LabelGuardedIntCounter,
    ) -> Self {
        Self {
            upstream,
            is_polling_epoch_data: false,
            consume_upstream_row_count,
            upstream_pending_barriers: PendingBarriers::new(first_upstream_barrier),
            // no limit on the number of pending barrier in the beginning
            max_pending_epoch_lag: u64::MAX,
            consumed_epoch: 0,
            _phase: ConsumingSnapshot {},
        }
    }

    fn start_consuming_log_store(
        mut self,
        consumed_epoch: u64,
    ) -> Either<UpstreamBuffer<ConsumingLogStore>, MergeExecutorInput> {
        if self
            .upstream_pending_barriers
            .first_upstream_barrier_epoch
            .prev
            == consumed_epoch
        {
            assert_eq!(
                1,
                self.upstream_pending_barriers
                    .pop()
                    .expect("non-empty")
                    .len()
            );
        }
        let max_pending_epoch_lag = self.pending_epoch_lag();
        let buffer = UpstreamBuffer {
            upstream: self.upstream,
            upstream_pending_barriers: self.upstream_pending_barriers,
            max_pending_epoch_lag,
            is_polling_epoch_data: self.is_polling_epoch_data,
            consume_upstream_row_count: self.consume_upstream_row_count,
            consumed_epoch,
            _phase: ConsumingLogStore {},
        };
        if buffer.is_finished() {
            Either::Right(buffer.upstream)
        } else {
            Either::Left(buffer)
        }
    }
}

impl<S> UpstreamBuffer<S> {
    fn can_consume_upstream(&self) -> bool {
        self.is_polling_epoch_data || self.pending_epoch_lag() < self.max_pending_epoch_lag
    }

    async fn concurrently_consume_upstream(&mut self) -> StreamExecutorError {
        {
            loop {
                if let Err(e) = try {
                    if !self.can_consume_upstream() {
                        // pause the future to block consuming upstream
                        sleep(Duration::from_secs(30)).await;
                        warn!(pending_barrier = ?self.upstream_pending_barriers, "not polling upstream but timeout");
                        return pending().await;
                    }
                    self.consume_until_next_checkpoint_barrier().await?;
                } {
                    break e;
                }
            }
        }
    }

    /// Consume the upstream until seeing the next checkpoint barrier.
    async fn consume_until_next_checkpoint_barrier(&mut self) -> StreamExecutorResult<()> {
        while !self.consume_until_next_barrier().await? {}
        Ok(())
    }

    /// Consume the upstream until seeing the next barrier. Return whether it is a checkpoint
    /// barrier.
    async fn consume_until_next_barrier(&mut self) -> StreamExecutorResult<bool> {
        loop {
            let msg: DispatcherMessage = self
                .upstream
                .try_next()
                .await?
                .ok_or_else(|| anyhow!("end of upstream"))?;
            match msg {
                DispatcherMessage::Chunk(chunk) => {
                    self.is_polling_epoch_data = true;
                    self.consume_upstream_row_count
                        .inc_by(chunk.cardinality() as _);
                }
                DispatcherMessage::Barrier(barrier) => {
                    let is_checkpoint = barrier.kind.is_checkpoint();
                    self.upstream_pending_barriers.add(barrier);
                    self.is_polling_epoch_data = !is_checkpoint;
                    return Ok(is_checkpoint);
                }
                DispatcherMessage::Watermark(_) => {
                    self.is_polling_epoch_data = true;
                }
            }
        }
    }
}

impl UpstreamBuffer<ConsumingLogStore> {
    #[await_tree::instrument("consumed_epoch: {:?}", epoch)]
    async fn consumed_epoch(&mut self, epoch: EpochPair) -> StreamExecutorResult<bool> {
        assert!(!self.is_finished());
        while self.upstream_pending_barriers.is_empty() {
            // when upstream_pending_barriers is empty and not polling any intermediate epoch data,
            // we must have returned true to indicate finish, and should not be called again.
            assert!(self.is_polling_epoch_data);
            // Only wait for the next upstream barrier, which is the one of this epoch or of a later
            // one, and not for the next checkpoint barrier. With non-checkpoint barriers, the
            // upstream may be unable to emit its next checkpoint barrier before this epoch is
            // consumed: another scan of the same upstream in this job, already consuming the
            // upstream directly, back-pressures the upstream actor when its own downstream waits
            // for the barrier of this epoch (e.g. through a join), which is a deadlock.
            self.consume_until_next_barrier().await?;
        }
        self.upstream_pending_barriers.consume_epoch(epoch);

        {
            {
                let prev_epoch = epoch.prev;
                assert!(self.consumed_epoch < prev_epoch);
                let elapsed_epoch = prev_epoch - self.consumed_epoch;
                self.consumed_epoch = prev_epoch;
                if self.upstream_pending_barriers.has_checkpoint_epoch() {
                    // try consuming ready upstreams when we haven't yielded all pending barriers yet.
                    while self.can_consume_upstream()
                        && let Some(result) =
                            self.consume_until_next_checkpoint_barrier().now_or_never()
                    {
                        result?;
                    }
                }
                // sub to ensure that the lag is monotonically decreasing.
                // here we subtract half the elapsed epoch, so that approximately when downstream progresses two epochs,
                // the upstream can at least progress for one epoch.
                self.max_pending_epoch_lag = min(
                    self.pending_epoch_lag(),
                    self.max_pending_epoch_lag.saturating_sub(elapsed_epoch / 2),
                );
            }
        }
        Ok(self.is_finished())
    }

    fn is_finished(&self) -> bool {
        if cfg!(debug_assertions) && !self.is_polling_epoch_data {
            assert!(
                self.upstream_pending_barriers
                    .pending_non_checkpoint_barriers
                    .is_empty()
            )
        }
        !self.upstream_pending_barriers.has_checkpoint_epoch() && !self.is_polling_epoch_data
    }

    fn start_consuming_upstream(self) -> MergeExecutorInput {
        assert!(self.is_finished());
        assert_eq!(self.pending_epoch_lag(), 0);
        self.upstream
    }
}

impl<S> UpstreamBuffer<S> {
    fn pending_epoch_lag(&self) -> u64 {
        self.upstream_pending_barriers
            .latest_epoch()
            .map(|epoch| {
                epoch
                    .prev
                    .checked_sub(self.consumed_epoch)
                    .expect("pending epoch must be later than consumed_epoch")
            })
            .unwrap_or(0)
    }
}

#[await_tree::instrument("make_log_stream: {start_epoch}-{end_epoch} table {}", upstream_table.table_id())]
async fn make_log_stream(
    upstream_table: &BatchTable<impl StateStore>,
    start_epoch: u64,
    end_epoch: u64,
    start_pk: Option<OwnedRow>,
    chunk_size: usize,
) -> StreamExecutorResult<VnodeStream<impl super::vnode_stream::ChangeLogRowStream>> {
    let data_types = upstream_table.schema().data_types();
    let start_pk = start_pk.as_ref();
    // TODO: may avoid polling all vnodes concurrently at the same time but instead with a limit on concurrency.
    let vnode_streams = try_join_all(upstream_table.vnodes().iter_vnodes().map(move |vnode| {
        upstream_table
            .batch_iter_vnode_log(
                start_epoch,
                HummockReadEpoch::Committed(end_epoch),
                start_pk,
                vnode,
            )
            .map_ok(move |stream| {
                let stream = stream.map_err(Into::into);
                (vnode, stream, 0)
            })
    }))
    .await?;
    let builder = create_builder(RateLimit::Disabled, chunk_size, data_types.clone());
    Ok(VnodeStream::new(
        vnode_streams,
        upstream_table.pk_in_output_indices().expect("should exist"),
        builder,
    ))
}

async fn make_snapshot_stream(
    upstream_table: &BatchTable<impl StateStore>,
    snapshot_epoch: u64,
    backfill_state: &BackfillState<impl StateStore>,
    rate_limit: RateLimit,
    chunk_size: usize,
    snapshot_rebuild_interval: Duration,
    pk_scan_range: &PkScanRange,
) -> StreamExecutorResult<VnodeStream<impl super::vnode_stream::ChangeLogRowStream>> {
    let data_types = upstream_table.schema().data_types();
    let vnode_streams = try_join_all(backfill_state.latest_progress().filter_map(
        move |(vnode, progress)| {
            let start_pk = match progress {
                None => Some((None, 0)),
                Some(VnodeBackfillProgress {
                    row_count,
                    progress: EpochBackfillProgress::Consuming { latest_pk },
                    ..
                }) => Some((Some(latest_pk), *row_count)),
                Some(VnodeBackfillProgress {
                    progress: EpochBackfillProgress::Consumed,
                    ..
                }) => None,
            };
            start_pk.map(|(start_pk, row_count)| {
                upstream_table
                    .batch_iter_vnode_with_pk_range(
                        HummockReadEpoch::Committed(snapshot_epoch),
                        start_pk,
                        &pk_scan_range.pk_prefix,
                        &pk_scan_range.range_bounds,
                        vnode,
                        PrefetchOptions::prefetch_for_large_range_scan(),
                        snapshot_rebuild_interval,
                    )
                    .map_ok(move |stream| {
                        let stream = stream.map_ok(ChangeLogRow::Insert).map_err(Into::into);
                        (vnode, stream, row_count)
                    })
            })
        },
    ))
    .await?;
    let builder = create_builder(rate_limit, chunk_size, data_types.clone());
    Ok(VnodeStream::new(
        vnode_streams,
        upstream_table.pk_in_output_indices().expect("should exist"),
        builder,
    ))
}

#[expect(clippy::too_many_arguments)]
#[try_stream(ok = Message, error = StreamExecutorError)]
async fn make_consume_snapshot_stream<'a, S: StateStore>(
    upstream_table: &'a BatchTable<S>,
    snapshot_epoch: u64,
    chunk_size: usize,
    rate_limiter: &'a MonitoredRateLimiter,
    barrier_rx: &'a mut UnboundedReceiver<Barrier>,
    progress: &'a mut CreateMviewProgressReporter,
    backfill_state: &'a mut BackfillState<S>,
    first_recv_barrier_epoch: EpochPair,
    initial_backfill_paused: bool,
    actor_ctx: &'a ActorContextRef,
    pk_scan_range: &'a PkScanRange,
) {
    let mut barrier_epoch = first_recv_barrier_epoch;

    // start consume upstream snapshot
    let mut snapshot_stream = make_snapshot_stream(
        upstream_table,
        snapshot_epoch,
        &*backfill_state,
        rate_limiter.rate_limit(),
        chunk_size,
        actor_ctx.config.developer.snapshot_iter_rebuild_interval(),
        pk_scan_range,
    )
    .await?;

    async fn select_barrier_and_snapshot_stream(
        barrier_rx: &mut UnboundedReceiver<Barrier>,
        snapshot_stream: &mut (impl Stream<Item = StreamExecutorResult<StreamChunk>> + Unpin),
        throttle_snapshot_stream: bool,
        backfill_paused: bool,
    ) -> StreamExecutorResult<Either<Barrier, Option<StreamChunk>>> {
        select! {
            biased;

            result = receive_next_barrier(barrier_rx) => {
                Ok(Either::Left(result?))
            },
            result = snapshot_stream.try_next(), if !throttle_snapshot_stream && !backfill_paused => {
                Ok(Either::Right(result?))
            }
        }
    }

    let mut backfill_paused = initial_backfill_paused;
    loop {
        let throttle_snapshot_stream = matches!(rate_limiter.rate_limit(), RateLimit::Pause);
        match select_barrier_and_snapshot_stream(
            barrier_rx,
            &mut snapshot_stream,
            throttle_snapshot_stream,
            backfill_paused,
        )
        .await?
        {
            Either::Left(barrier) => {
                assert_eq!(barrier.epoch.prev, barrier_epoch.curr);
                barrier_epoch = barrier.epoch;

                if barrier_epoch.curr >= snapshot_epoch {
                    return Err(anyhow!("should not receive barrier with epoch {barrier_epoch:?} later than snapshot epoch {snapshot_epoch}").into());
                }
                if barrier.should_start_fragment_backfill(actor_ctx.fragment_id) {
                    backfill_paused = false;
                }
                if let Some(chunk) = snapshot_stream.consume_builder() {
                    rate_limiter.wait(chunk.cardinality() as _).await;
                    yield Message::Chunk(chunk);
                }
                snapshot_stream
                    .for_vnode_pk_progress(|vnode, row_count, pk_progress| {
                        if let Some(pk) = pk_progress {
                            backfill_state.update_epoch_progress(
                                vnode,
                                snapshot_epoch,
                                row_count,
                                pk,
                            );
                        } else {
                            backfill_state.finish_epoch(vnode, snapshot_epoch, row_count);
                        }
                    })
                    .await?;
                let count = backfill_state.total_row_count();
                let post_commit = backfill_state.commit(barrier.epoch).await?;
                trace!(?barrier_epoch, count, "update progress");
                progress.update(barrier_epoch, barrier_epoch.prev, count as _);

                let new_rate_limit = barrier.mutation.as_ref().and_then(|m| {
                    if let Mutation::Throttle(config) = &**m
                        && let Some(config) = config.get(&actor_ctx.fragment_id)
                        && config.throttle_type() == PbThrottleType::Backfill
                    {
                        Some(config.rate_limit)
                    } else {
                        None
                    }
                });
                yield Message::Barrier(barrier);
                post_commit.post_yield_barrier(None).await?;

                if let Some(new_rate_limit) = new_rate_limit {
                    let new_rate_limit = new_rate_limit.into();
                    rate_limiter.update(new_rate_limit);
                    snapshot_stream.update_rate_limiter(new_rate_limit, chunk_size);
                }
            }
            Either::Right(Some(chunk)) => {
                if backfill_paused {
                    return Err(
                        anyhow!("snapshot backfill paused, but received snapshot chunk").into(),
                    );
                }
                rate_limiter.wait(chunk.cardinality() as _).await;
                yield Message::Chunk(chunk);
            }
            Either::Right(None) => {
                break;
            }
        }
    }

    // finish consuming upstream snapshot, report finish
    let barrier_to_report_finish = receive_next_barrier(barrier_rx).await?;
    assert_eq!(barrier_to_report_finish.epoch.prev, barrier_epoch.curr);
    barrier_epoch = barrier_to_report_finish.epoch;
    snapshot_stream
        .for_vnode_pk_progress(|vnode, row_count, pk_progress| {
            assert_eq!(pk_progress, None);
            backfill_state.finish_epoch(vnode, snapshot_epoch, row_count);
        })
        .await?;
    let count = backfill_state.total_row_count();
    trace!(?barrier_epoch, count, "report finish");
    let post_commit = backfill_state.commit(barrier_epoch).await?;
    progress.finish(barrier_epoch, count as _);
    yield Message::Barrier(barrier_to_report_finish);
    post_commit.post_yield_barrier(None).await?;

    // keep receiving remaining barriers until receiving a barrier with epoch as snapshot_epoch
    loop {
        let barrier = receive_next_barrier(barrier_rx).await?;
        assert_eq!(barrier.epoch.prev, barrier_epoch.curr);
        barrier_epoch = barrier.epoch;
        let post_commit = backfill_state.commit(barrier.epoch).await?;
        yield Message::Barrier(barrier);
        post_commit.post_yield_barrier(None).await?;
        if barrier_epoch.curr == snapshot_epoch {
            break;
        }
    }
    trace!(?barrier_epoch, "finish consuming snapshot");
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::sync::Arc;

    use risingwave_common::array::StreamChunk;
    use risingwave_common::catalog::{ColumnDesc, ColumnId, Field, Schema, TableId};
    use risingwave_common::row::OwnedRow;
    use risingwave_common::test_prelude::StreamChunkTestExt;
    use risingwave_common::types::DataType;
    use risingwave_common::util::epoch::{EpochPair, test_epoch};
    use risingwave_common::util::sort_util::OrderType;
    use risingwave_hummock_test::test_utils::{HummockTestEnv, prepare_hummock_test_env};
    use risingwave_rpc_client::HummockMetaClient;
    use risingwave_storage::hummock::HummockStorage;
    use risingwave_storage::table::batch_table::BatchTable;
    use tokio::sync::mpsc::unbounded_channel;
    use tokio::time::{Duration, timeout};

    use super::*;
    use crate::common::table::state_table::{
        StateTable, StateTableBuilder, StateTableOpConsistencyLevel,
    };
    use crate::common::table::test_utils::gen_pbtable_with_value_indices;
    use crate::executor::exchange::input::{Input, LocalInput};
    use crate::executor::exchange::permit::{
        ChannelMetrics, channel_for_test, channel_with_metrics,
    };
    use crate::executor::{
        ActorContext, BarrierKind, DispatcherMessage, ExecutorInfo, MergeExecutorUpstream,
    };
    use crate::task::LocalBarrierManager;

    const SOURCE_TABLE_ID: TableId = TableId::new(0x233);
    const PROGRESS_TABLE_ID: TableId = TableId::new(0x234);

    fn source_table_pb() -> risingwave_pb::catalog::PbTable {
        gen_pbtable_with_value_indices(
            SOURCE_TABLE_ID,
            vec![ColumnDesc::unnamed(ColumnId::new(0), DataType::Int64)],
            vec![OrderType::ascending()],
            vec![0],
            0,
            vec![0],
        )
    }

    fn progress_table_pb() -> risingwave_pb::catalog::PbTable {
        gen_pbtable_with_value_indices(
            PROGRESS_TABLE_ID,
            vec![
                ColumnDesc::unnamed(ColumnId::new(0), DataType::Int16),
                ColumnDesc::unnamed(ColumnId::new(1), DataType::Int64),
                ColumnDesc::unnamed(ColumnId::new(2), DataType::Int64),
                ColumnDesc::unnamed(ColumnId::new(3), DataType::Boolean),
                ColumnDesc::unnamed(ColumnId::new(4), DataType::Int64),
            ],
            vec![OrderType::ascending()],
            vec![0],
            1,
            vec![1, 2, 3, 4],
        )
    }

    fn source_batch_table(store: HummockStorage) -> BatchTable<HummockStorage> {
        BatchTable::for_test(
            store,
            SOURCE_TABLE_ID,
            vec![ColumnDesc::unnamed(ColumnId::new(0), DataType::Int64)],
            vec![OrderType::ascending()],
            vec![0],
            vec![0],
        )
    }

    async fn source_state_table(store: HummockStorage) -> StateTable<HummockStorage> {
        StateTableBuilder::new(&source_table_pb(), store, None)
            .with_op_consistency_level(StateTableOpConsistencyLevel::LogStoreEnabled)
            .forbid_preload_all_rows()
            .build()
            .await
    }

    async fn progress_state_table(store: HummockStorage) -> StateTable<HummockStorage> {
        StateTable::from_table_catalog(&progress_table_pb(), store, None).await
    }

    async fn commit_insert_epoch(
        test_env: &HummockTestEnv,
        source_state_table: &mut StateTable<HummockStorage>,
        epoch: &mut EpochPair,
        table_ids: HashSet<TableId>,
        values: &[i64],
    ) {
        for value in values {
            source_state_table.insert(OwnedRow::new(vec![Some((*value).into())]));
        }
        epoch.inc_for_test();
        test_env.storage.start_epoch(epoch.curr, table_ids);
        source_state_table.commit_for_test(*epoch).await.unwrap();
        let res = test_env
            .storage
            .seal_and_sync_epoch(epoch.prev, HashSet::from_iter([SOURCE_TABLE_ID]))
            .await
            .unwrap();
        test_env
            .meta_client
            .commit_epoch_with_change_log(epoch.prev, res, Some(vec![epoch.prev]))
            .await
            .unwrap();
        test_env
            .storage
            .wait_version(test_env.manager.get_current_version().await)
            .await;
    }

    fn start_progress_epochs(test_env: &HummockTestEnv, max_epoch: u64) {
        for epoch in 1..=max_epoch {
            test_env
                .storage
                .start_epoch(test_epoch(epoch), HashSet::from_iter([PROGRESS_TABLE_ID]));
        }
    }

    fn make_upstream_input(
        barrier_manager: LocalBarrierManager,
        actor_ctx: ActorContextRef,
        rx: crate::executor::exchange::permit::Receiver,
    ) -> MergeExecutorInput {
        MergeExecutorInput::new(
            MergeExecutorUpstream::Singleton(LocalInput::new(rx, 1001.into()).boxed_input()),
            actor_ctx,
            1919.into(),
            barrier_manager,
            Arc::new(StreamingMetrics::unused()),
            ExecutorInfo::for_test(
                Schema::new(vec![Field::unnamed(DataType::Int64)]),
                vec![0],
                "SnapshotBackfillUpstream".to_owned(),
                0,
            ),
        )
    }

    async fn expect_barrier_with_timeout(
        executor: &mut BoxedMessageStream,
        reason: &str,
    ) -> Barrier {
        let message = timeout(Duration::from_secs(10), executor.next())
            .await
            .unwrap_or_else(|_| panic!("timed out waiting for barrier: {reason}"))
            .unwrap()
            .unwrap();
        match message {
            Message::Barrier(barrier) => barrier,
            other => panic!("expected barrier for {reason}, got {other:?}"),
        }
    }

    async fn expect_chunk_with_timeout(
        executor: &mut BoxedMessageStream,
        reason: &str,
    ) -> StreamChunk {
        let message = timeout(Duration::from_secs(10), executor.next())
            .await
            .unwrap_or_else(|_| panic!("timed out waiting for chunk: {reason}"))
            .unwrap()
            .unwrap();
        match message {
            Message::Chunk(chunk) => chunk,
            other => panic!("expected chunk for {reason}, got {other:?}"),
        }
    }

    async fn expect_pending_with_timeout(executor: &mut BoxedMessageStream, reason: &str) {
        assert!(
            timeout(Duration::from_millis(200), executor.next())
                .await
                .is_err(),
            "executor unexpectedly produced a message while waiting for {reason}"
        );
    }

    #[tokio::test]
    async fn test_snapshot_backfill_without_upstream_on_hummock() {
        let source_env = prepare_hummock_test_env().await;
        source_env.register_table(source_table_pb()).await;
        let progress_env = prepare_hummock_test_env().await;
        progress_env.register_table(progress_table_pb()).await;

        let mut source_state_table = source_state_table(source_env.storage.clone()).await;
        let source_table = source_batch_table(source_env.storage.clone());
        let progress_state_table = progress_state_table(progress_env.storage.clone()).await;

        let mut epoch = EpochPair::new_test_epoch(test_epoch(1));
        source_env
            .storage
            .start_epoch(epoch.curr, HashSet::from_iter([SOURCE_TABLE_ID]));
        source_state_table.init_epoch(epoch).await.unwrap();

        commit_insert_epoch(
            &source_env,
            &mut source_state_table,
            &mut epoch,
            HashSet::from_iter([SOURCE_TABLE_ID]),
            &[1],
        )
        .await;
        commit_insert_epoch(
            &source_env,
            &mut source_state_table,
            &mut epoch,
            HashSet::from_iter([SOURCE_TABLE_ID]),
            &[2],
        )
        .await;
        commit_insert_epoch(
            &source_env,
            &mut source_state_table,
            &mut epoch,
            HashSet::from_iter([SOURCE_TABLE_ID]),
            &[3],
        )
        .await;
        commit_insert_epoch(
            &source_env,
            &mut source_state_table,
            &mut epoch,
            HashSet::from_iter([SOURCE_TABLE_ID]),
            &[],
        )
        .await;
        start_progress_epochs(&progress_env, 5);

        let barrier_manager = LocalBarrierManager::for_test();
        let progress = CreateMviewProgressReporter::for_test(barrier_manager);
        let actor_ctx = ActorContext::for_test(1234);
        let (barrier_tx, barrier_rx) = unbounded_channel();
        barrier_tx
            .send(Barrier::new_test_barrier(test_epoch(1)))
            .unwrap();

        let mut executor = SnapshotBackfillExecutor::new(
            source_table,
            progress_state_table,
            None,
            None,
            vec![0],
            vec![0],
            actor_ctx,
            progress,
            1024,
            RateLimit::Disabled,
            barrier_rx,
            Arc::new(StreamingMetrics::unused()),
            Some(test_epoch(3)),
        )
        .expect("snapshot backfill executor should be created")
        .boxed()
        .execute();

        assert_eq!(
            expect_barrier_with_timeout(&mut executor, "initial injected barrier")
                .await
                .epoch,
            Barrier::new_test_barrier(test_epoch(1)).epoch
        );
        assert_eq!(
            expect_chunk_with_timeout(&mut executor, "snapshot chunk without upstream").await,
            StreamChunk::from_pretty(
                " I
                + 1
                + 2
                + 3"
            )
        );
        expect_pending_with_timeout(&mut executor, "snapshot finish barrier 2").await;

        barrier_tx
            .send(Barrier::new_test_barrier(test_epoch(2)))
            .unwrap();
        assert_eq!(
            expect_barrier_with_timeout(&mut executor, "snapshot progress barrier 2")
                .await
                .epoch,
            Barrier::new_test_barrier(test_epoch(2)).epoch
        );

        barrier_tx
            .send(Barrier::new_test_barrier(test_epoch(3)))
            .unwrap();
        assert_eq!(
            expect_barrier_with_timeout(&mut executor, "snapshot progress barrier 3")
                .await
                .epoch,
            Barrier::new_test_barrier(test_epoch(3)).epoch
        );

        barrier_tx
            .send(Barrier::new_test_barrier(test_epoch(4)))
            .unwrap();
        assert_eq!(
            expect_barrier_with_timeout(&mut executor, "post-snapshot barrier 4")
                .await
                .epoch,
            Barrier::new_test_barrier(test_epoch(4)).epoch
        );

        barrier_tx
            .send(Barrier::new_test_barrier(test_epoch(5)))
            .unwrap();
        assert_eq!(
            expect_barrier_with_timeout(&mut executor, "steady-state barrier 5")
                .await
                .epoch,
            Barrier::new_test_barrier(test_epoch(5)).epoch
        );

        expect_pending_with_timeout(&mut executor, "next local barrier").await;
    }

    /// With non-checkpoint barriers (`checkpoint_frequency` > 1), consuming the barrier of an epoch
    /// must only depend on upstream barriers up to that epoch, and not on the next checkpoint
    /// barrier of the upstream. Otherwise the scan holds its barrier while the upstream actor may
    /// be back-pressured by another scan of the same job that waits for this barrier downstream
    /// (e.g. through a join), and the upstream never emits the checkpoint barrier.
    #[tokio::test]
    async fn test_consumed_epoch_does_not_wait_for_next_upstream_checkpoint() {
        fn non_checkpoint_barrier(epoch: u64) -> Barrier {
            Barrier {
                kind: BarrierKind::Barrier,
                ..Barrier::new_test_barrier(test_epoch(epoch))
            }
        }

        let barrier_manager = LocalBarrierManager::for_test();
        let actor_ctx = ActorContext::for_test(1235);
        let (upstream_tx, upstream_rx) = channel_for_test();
        let consume_upstream_row_count = StreamingMetrics::unused()
            .snapshot_backfill_consume_row_count
            .with_guarded_label_values(&["table", "actor", "consume_upstream"]);

        // The first upstream barrier (epoch 1 -> 2) is a checkpoint, followed by non-checkpoint
        // barriers (2 -> 3) and (3 -> 4).
        let mut buffer = UpstreamBuffer::new(
            make_upstream_input(barrier_manager, actor_ctx, upstream_rx),
            Barrier::new_test_barrier(test_epoch(2)).into_dispatcher(),
            consume_upstream_row_count,
        );
        for epoch in [3, 4] {
            upstream_tx
                .send(
                    DispatcherMessage::Barrier(non_checkpoint_barrier(epoch).into_dispatcher())
                        .into(),
                )
                .await
                .unwrap();
        }
        // Let the buffer receive the non-checkpoint barriers while consuming the snapshot.
        assert!(
            timeout(
                Duration::from_millis(200),
                buffer.concurrently_consume_upstream(),
            )
            .await
            .is_err()
        );

        // The snapshot is at epoch 1, so the checkpoint barrier (1 -> 2) is consumed already. The
        // buffer is in the middle of a checkpoint interval and cannot finish yet.
        let mut buffer = match buffer.start_consuming_log_store(test_epoch(1)) {
            Either::Left(buffer) => buffer,
            Either::Right(_) => panic!("should not finish in the middle of a checkpoint interval"),
        };

        // The upstream barriers of these epochs are received: no need to wait for the next
        // checkpoint barrier of the upstream, which is not sent yet.
        for epoch in [3, 4] {
            let is_finished = timeout(
                Duration::from_secs(10),
                buffer.consumed_epoch(EpochPair::new_test_epoch(test_epoch(epoch))),
            )
            .await
            .unwrap_or_else(|_| {
                panic!("epoch {epoch} waits for the next checkpoint barrier of the upstream")
            })
            .unwrap();
            assert!(!is_finished);
        }
        assert_eq!(buffer.pending_epoch_lag(), 0);

        // The upstream barrier (4 -> 5) is not received yet: the epoch cannot be consumed.
        assert!(
            timeout(
                Duration::from_millis(200),
                buffer.consumed_epoch(EpochPair::new_test_epoch(test_epoch(5))),
            )
            .await
            .is_err()
        );
        // Once the checkpoint barrier is received and consumed, the log store is caught up.
        upstream_tx
            .send(
                DispatcherMessage::Barrier(
                    Barrier::new_test_barrier(test_epoch(5)).into_dispatcher(),
                )
                .into(),
            )
            .await
            .unwrap();
        let is_finished = timeout(
            Duration::from_secs(10),
            buffer.consumed_epoch(EpochPair::new_test_epoch(test_epoch(5))),
        )
        .await
        .expect("checkpoint barrier is received")
        .unwrap();
        assert!(is_finished);
        let _upstream = buffer.start_consuming_upstream();
    }

    /// While the snapshot is consumed, the upstream must be drained even when the executor is not
    /// polled, i.e. when the downstream of the scan is busy or back-pressured. Otherwise the
    /// upstream actor blocks on its dispatcher and holds the barriers of the database graph.
    #[tokio::test]
    async fn test_upstream_drained_while_snapshot_output_is_back_pressured() {
        let source_env = prepare_hummock_test_env().await;
        source_env.register_table(source_table_pb()).await;
        let progress_env = prepare_hummock_test_env().await;
        progress_env.register_table(progress_table_pb()).await;

        let mut source_state_table = source_state_table(source_env.storage.clone()).await;
        let source_table = source_batch_table(source_env.storage.clone());
        let progress_state_table = progress_state_table(progress_env.storage.clone()).await;

        let mut epoch = EpochPair::new_test_epoch(test_epoch(1));
        source_env
            .storage
            .start_epoch(epoch.curr, HashSet::from_iter([SOURCE_TABLE_ID]));
        source_state_table.init_epoch(epoch).await.unwrap();
        // Rows 1 and 2 are in the snapshot (epoch 3). Epochs 4 to 6 are committed without data
        // so that the change log can be read up to epoch 6.
        for values in [&[1][..], &[2], &[], &[], &[], &[]] {
            commit_insert_epoch(
                &source_env,
                &mut source_state_table,
                &mut epoch,
                HashSet::from_iter([SOURCE_TABLE_ID]),
                values,
            )
            .await;
        }
        start_progress_epochs(&progress_env, 7);

        let barrier_manager = LocalBarrierManager::for_test();
        let progress = CreateMviewProgressReporter::for_test(barrier_manager.clone());
        let actor_ctx = ActorContext::for_test(1236);
        let (barrier_tx, barrier_rx) = unbounded_channel();
        // Like a real exchange channel, the upstream can only send one barrier ahead of the
        // receiver.
        let (upstream_tx, upstream_rx) = channel_with_metrics(
            crate::executor::exchange::permit::for_test::INITIAL_PERMITS,
            crate::executor::exchange::permit::for_test::BATCHED_PERMITS,
            1,
            ChannelMetrics::for_test(),
        );

        upstream_tx
            .send(
                DispatcherMessage::Barrier(
                    Barrier::new_test_barrier(test_epoch(5)).into_dispatcher(),
                )
                .into(),
            )
            .await
            .unwrap();
        barrier_tx
            .send(Barrier::new_test_barrier(test_epoch(1)))
            .unwrap();

        let mut executor = SnapshotBackfillExecutor::new(
            source_table,
            progress_state_table,
            Some(make_upstream_input(
                barrier_manager,
                actor_ctx.clone(),
                upstream_rx,
            )),
            None,
            vec![0],
            vec![0],
            actor_ctx,
            progress,
            1024,
            RateLimit::Disabled,
            barrier_rx,
            Arc::new(StreamingMetrics::unused()),
            Some(test_epoch(3)),
        )
        .expect("snapshot backfill executor should be created")
        .boxed()
        .execute();

        assert_eq!(
            expect_barrier_with_timeout(&mut executor, "initial injected barrier")
                .await
                .epoch,
            Barrier::new_test_barrier(test_epoch(1)).epoch
        );
        // The executor is suspended on its snapshot chunk: from now on, the downstream does not
        // poll it.
        assert_eq!(
            expect_chunk_with_timeout(&mut executor, "snapshot chunk").await,
            StreamChunk::from_pretty(
                " I
                + 1
                + 2"
            )
        );

        // The upstream keeps emitting data and barriers.
        for epoch in [6, 7] {
            timeout(
                Duration::from_secs(10),
                upstream_tx
                    .send(DispatcherMessage::Chunk(StreamChunk::from_pretty(" I\n + 9")).into()),
            )
            .await
            .unwrap_or_else(|_| panic!("upstream chunk before epoch {epoch} not drained"))
            .unwrap();
            timeout(
                Duration::from_secs(10),
                upstream_tx.send(
                    DispatcherMessage::Barrier(
                        Barrier::new_test_barrier(test_epoch(epoch)).into_dispatcher(),
                    )
                    .into(),
                ),
            )
            .await
            .unwrap_or_else(|_| panic!("upstream barrier of epoch {epoch} not drained"))
            .unwrap();
        }

        // The snapshot goes on, and the drained upstream barriers are kept for the log store.
        expect_pending_with_timeout(&mut executor, "snapshot finish barrier 2").await;
        // Barrier 2 reports the end of the snapshot, barrier 3 ends at the snapshot epoch, and
        // barrier 4 starts the log store at the snapshot epoch.
        for epoch in 2..=4 {
            barrier_tx
                .send(Barrier::new_test_barrier(test_epoch(epoch)))
                .unwrap();
            assert_eq!(
                expect_barrier_with_timeout(&mut executor, "snapshot barrier")
                    .await
                    .epoch,
                Barrier::new_test_barrier(test_epoch(epoch)).epoch
            );
        }
        // Epochs 5 to 7 are consumed from the log store with the upstream barriers received while
        // the executor was not polled: the upstream does not need to send anything more.
        for epoch in 5..=7 {
            barrier_tx
                .send(Barrier::new_test_barrier(test_epoch(epoch)))
                .unwrap();
            assert_eq!(
                expect_barrier_with_timeout(&mut executor, "log store barrier")
                    .await
                    .epoch,
                Barrier::new_test_barrier(test_epoch(epoch)).epoch
            );
        }
    }

    /// While the log store is consumed, the upstream must be polled as far as the lag allows even
    /// when the executor is not polled, i.e. while the downstream processes the replayed change
    /// log. Beyond the allowed lag, the upstream must still be back-pressured.
    #[tokio::test]
    async fn test_upstream_drained_within_lag_while_log_store_output_is_back_pressured() {
        fn non_checkpoint_barrier(epoch: u64) -> Barrier {
            Barrier {
                kind: BarrierKind::Barrier,
                ..Barrier::new_test_barrier(test_epoch(epoch))
            }
        }

        let source_env = prepare_hummock_test_env().await;
        source_env.register_table(source_table_pb()).await;
        let progress_env = prepare_hummock_test_env().await;
        progress_env.register_table(progress_table_pb()).await;

        let mut source_state_table = source_state_table(source_env.storage.clone()).await;
        let source_table = source_batch_table(source_env.storage.clone());
        let progress_state_table = progress_state_table(progress_env.storage.clone()).await;

        let mut epoch = EpochPair::new_test_epoch(test_epoch(1));
        source_env
            .storage
            .start_epoch(epoch.curr, HashSet::from_iter([SOURCE_TABLE_ID]));
        source_state_table.init_epoch(epoch).await.unwrap();
        // Rows 1 and 2 are in the snapshot (epoch 3). The change log of epoch 4 has six rows,
        // replayed in three chunks. Epochs 5 to 7 are committed without data.
        for values in [
            &[1][..],
            &[2],
            &[],
            &[10, 11, 12, 13, 14, 15],
            &[],
            &[],
            &[],
        ] {
            commit_insert_epoch(
                &source_env,
                &mut source_state_table,
                &mut epoch,
                HashSet::from_iter([SOURCE_TABLE_ID]),
                values,
            )
            .await;
        }
        start_progress_epochs(&progress_env, 9);

        let barrier_manager = LocalBarrierManager::for_test();
        let progress = CreateMviewProgressReporter::for_test(barrier_manager.clone());
        let actor_ctx = ActorContext::for_test(1237);
        let (barrier_tx, barrier_rx) = unbounded_channel();
        // Like a real exchange channel, the upstream can only send one barrier ahead of the
        // receiver.
        let (upstream_tx, upstream_rx) = channel_with_metrics(
            crate::executor::exchange::permit::for_test::INITIAL_PERMITS,
            crate::executor::exchange::permit::for_test::BATCHED_PERMITS,
            1,
            ChannelMetrics::for_test(),
        );
        let upstream_tx = Arc::new(upstream_tx);
        let send_upstream = |message: DispatcherMessage| {
            let upstream_tx = upstream_tx.clone();
            async move {
                timeout(Duration::from_secs(5), upstream_tx.send(message.into()))
                    .await
                    .map(|result| result.unwrap())
                    .is_ok()
            }
        };
        let upstream_chunk = || DispatcherMessage::Chunk(StreamChunk::from_pretty(" I\n + 9"));
        let upstream_barrier =
            |barrier: Barrier| DispatcherMessage::Barrier(barrier.into_dispatcher());

        // The upstream is at epoch 5 when the job starts: its checkpoint barrier (4 -> 5) is the
        // first one, and it has started the next checkpoint interval with (5 -> 6).
        assert!(send_upstream(upstream_barrier(Barrier::new_test_barrier(test_epoch(5)))).await);
        barrier_tx
            .send(Barrier::new_test_barrier(test_epoch(1)))
            .unwrap();

        let mut executor = SnapshotBackfillExecutor::new(
            source_table,
            progress_state_table,
            Some(make_upstream_input(
                barrier_manager,
                actor_ctx.clone(),
                upstream_rx,
            )),
            None,
            vec![0],
            vec![0],
            actor_ctx,
            progress,
            2,
            RateLimit::Disabled,
            barrier_rx,
            Arc::new(StreamingMetrics::unused()),
            Some(test_epoch(3)),
        )
        .expect("snapshot backfill executor should be created")
        .boxed()
        .execute();

        assert_eq!(
            expect_barrier_with_timeout(&mut executor, "initial injected barrier")
                .await
                .epoch,
            Barrier::new_test_barrier(test_epoch(1)).epoch
        );
        assert!(send_upstream(upstream_barrier(non_checkpoint_barrier(6))).await);
        assert_eq!(
            expect_chunk_with_timeout(&mut executor, "snapshot chunk").await,
            StreamChunk::from_pretty(
                " I
                + 1
                + 2"
            )
        );
        // Let the snapshot drain receive the barrier (5 -> 6).
        expect_pending_with_timeout(&mut executor, "snapshot finish barrier 2").await;
        for epoch in 2..=4 {
            barrier_tx
                .send(Barrier::new_test_barrier(test_epoch(epoch)))
                .unwrap();
            assert_eq!(
                expect_barrier_with_timeout(&mut executor, "snapshot barrier")
                    .await
                    .epoch,
                Barrier::new_test_barrier(test_epoch(epoch)).epoch
            );
        }

        // Barrier 5 consumes the change log of epoch 4. The executor is suspended on its first
        // chunk: from now on, the downstream does not poll it.
        barrier_tx
            .send(Barrier::new_test_barrier(test_epoch(5)))
            .unwrap();
        assert_eq!(
            expect_chunk_with_timeout(&mut executor, "first replayed chunk").await,
            StreamChunk::from_pretty(
                " I
                + 10
                + 11"
            )
        );

        // The upstream has received data in its current checkpoint interval, so it is allowed to
        // go on until its next checkpoint barrier (7 -> 8), even though the executor is busy.
        for (message, step) in [
            (upstream_chunk(), "chunk of epoch 6"),
            (upstream_barrier(non_checkpoint_barrier(7)), "barrier 7"),
            (upstream_chunk(), "chunk of epoch 7"),
            (
                upstream_barrier(Barrier::new_test_barrier(test_epoch(8))),
                "checkpoint barrier 8",
            ),
        ] {
            assert!(
                send_upstream(message).await,
                "upstream blocked within the allowed lag at {step}"
            );
        }
        // Beyond its next checkpoint barrier, the lag of the upstream exceeds the allowed lag: the
        // upstream is back-pressured. The channel takes one barrier, and the next one blocks.
        assert!(send_upstream(upstream_chunk()).await);
        assert!(send_upstream(upstream_barrier(Barrier::new_test_barrier(test_epoch(9)))).await);
        let blocked_upstream_tx = upstream_tx.clone();
        let mut blocked_send = tokio::spawn(async move {
            blocked_upstream_tx
                .send(
                    DispatcherMessage::Barrier(
                        Barrier::new_test_barrier(test_epoch(10)).into_dispatcher(),
                    )
                    .into(),
                )
                .await
                .unwrap();
        });
        assert!(
            timeout(Duration::from_millis(500), &mut blocked_send)
                .await
                .is_err(),
            "upstream not back-pressured beyond the allowed lag"
        );

        // The executor goes on with the change log of epoch 4.
        for expected in [" I\n + 12\n + 13", " I\n + 14\n + 15"] {
            assert_eq!(
                expect_chunk_with_timeout(&mut executor, "replayed chunk").await,
                StreamChunk::from_pretty(expected)
            );
        }
        assert_eq!(
            expect_barrier_with_timeout(&mut executor, "log store barrier 5")
                .await
                .epoch,
            Barrier::new_test_barrier(test_epoch(5)).epoch
        );
        // Epochs 6 to 8 are consumed with the upstream barriers received while the executor was
        // busy, and the log store is then caught up.
        for barrier in [
            non_checkpoint_barrier(6),
            non_checkpoint_barrier(7),
            Barrier::new_test_barrier(test_epoch(8)),
        ] {
            let epoch = barrier.epoch;
            barrier_tx.send(barrier).unwrap();
            assert_eq!(
                expect_barrier_with_timeout(&mut executor, "log store barrier")
                    .await
                    .epoch,
                epoch
            );
        }
        // The executor consumes the upstream directly: the chunk of epoch 8 and the barrier 9.
        barrier_tx
            .send(Barrier::new_test_barrier(test_epoch(9)))
            .unwrap();
        assert_eq!(
            expect_chunk_with_timeout(&mut executor, "upstream chunk of epoch 8").await,
            StreamChunk::from_pretty(" I\n + 9")
        );
        assert_eq!(
            expect_barrier_with_timeout(&mut executor, "upstream barrier 9")
                .await
                .epoch,
            Barrier::new_test_barrier(test_epoch(9)).epoch
        );
        timeout(Duration::from_secs(5), blocked_send)
            .await
            .expect("the upstream goes on once the job has caught up")
            .unwrap();
    }

    #[tokio::test]
    async fn test_snapshot_backfill_with_upstream_on_hummock() {
        let source_env = prepare_hummock_test_env().await;
        source_env.register_table(source_table_pb()).await;
        let progress_env = prepare_hummock_test_env().await;
        progress_env.register_table(progress_table_pb()).await;

        let mut source_state_table = source_state_table(source_env.storage.clone()).await;
        let source_table = source_batch_table(source_env.storage.clone());
        let progress_state_table = progress_state_table(progress_env.storage.clone()).await;

        let mut epoch = EpochPair::new_test_epoch(test_epoch(1));
        source_env
            .storage
            .start_epoch(epoch.curr, HashSet::from_iter([SOURCE_TABLE_ID]));
        source_state_table.init_epoch(epoch).await.unwrap();

        commit_insert_epoch(
            &source_env,
            &mut source_state_table,
            &mut epoch,
            HashSet::from_iter([SOURCE_TABLE_ID]),
            &[],
        )
        .await;
        commit_insert_epoch(
            &source_env,
            &mut source_state_table,
            &mut epoch,
            HashSet::from_iter([SOURCE_TABLE_ID]),
            &[],
        )
        .await;
        commit_insert_epoch(
            &source_env,
            &mut source_state_table,
            &mut epoch,
            HashSet::from_iter([SOURCE_TABLE_ID]),
            &[],
        )
        .await;
        commit_insert_epoch(
            &source_env,
            &mut source_state_table,
            &mut epoch,
            HashSet::from_iter([SOURCE_TABLE_ID]),
            &[4],
        )
        .await;
        start_progress_epochs(&progress_env, 6);

        let barrier_manager = LocalBarrierManager::for_test();
        let progress = CreateMviewProgressReporter::for_test(barrier_manager.clone());
        let actor_ctx = ActorContext::for_test(1235);
        let (barrier_tx, barrier_rx) = unbounded_channel();
        let (upstream_tx, upstream_rx) = channel_for_test();

        upstream_tx
            .send(
                DispatcherMessage::Barrier(
                    Barrier::new_test_barrier(test_epoch(5)).into_dispatcher(),
                )
                .into(),
            )
            .await
            .unwrap();
        barrier_tx
            .send(Barrier::new_test_barrier(test_epoch(1)))
            .unwrap();

        let mut executor = SnapshotBackfillExecutor::new(
            source_table,
            progress_state_table,
            Some(make_upstream_input(
                barrier_manager,
                actor_ctx.clone(),
                upstream_rx,
            )),
            None,
            vec![0],
            vec![0],
            actor_ctx,
            progress,
            1024,
            RateLimit::Disabled,
            barrier_rx,
            Arc::new(StreamingMetrics::unused()),
            Some(test_epoch(3)),
        )
        .expect("snapshot backfill executor should be created")
        .boxed()
        .execute();

        assert_eq!(
            expect_barrier_with_timeout(&mut executor, "initial injected barrier")
                .await
                .epoch,
            Barrier::new_test_barrier(test_epoch(1)).epoch
        );
        expect_pending_with_timeout(&mut executor, "snapshot finish barrier 2").await;
        barrier_tx
            .send(Barrier::new_test_barrier(test_epoch(2)))
            .unwrap();
        assert_eq!(
            expect_barrier_with_timeout(&mut executor, "snapshot progress barrier 2")
                .await
                .epoch,
            Barrier::new_test_barrier(test_epoch(2)).epoch
        );

        barrier_tx
            .send(Barrier::new_test_barrier(test_epoch(3)))
            .unwrap();
        assert_eq!(
            expect_barrier_with_timeout(&mut executor, "snapshot progress barrier 3")
                .await
                .epoch,
            Barrier::new_test_barrier(test_epoch(3)).epoch
        );

        barrier_tx
            .send(Barrier::new_test_barrier(test_epoch(4)))
            .unwrap();
        assert_eq!(
            expect_barrier_with_timeout(&mut executor, "snapshot completion barrier 4")
                .await
                .epoch,
            Barrier::new_test_barrier(test_epoch(4)).epoch
        );

        barrier_tx
            .send(Barrier::new_test_barrier(test_epoch(5)))
            .unwrap();
        assert_eq!(
            expect_chunk_with_timeout(&mut executor, "log-store replay chunk").await,
            StreamChunk::from_pretty(
                " I
                + 4"
            )
        );
        assert_eq!(
            expect_barrier_with_timeout(&mut executor, "log-store completion barrier")
                .await
                .epoch,
            Barrier::new_test_barrier(test_epoch(5)).epoch
        );

        upstream_tx
            .send(DispatcherMessage::Chunk(StreamChunk::from_pretty(" I\n + 5")).into())
            .await
            .unwrap();
        let stop_barrier = Barrier::new_test_barrier(test_epoch(6)).with_stop();
        upstream_tx
            .send(DispatcherMessage::Barrier(stop_barrier.clone().into_dispatcher()).into())
            .await
            .unwrap();
        barrier_tx.send(stop_barrier.clone()).unwrap();

        assert_eq!(
            expect_chunk_with_timeout(&mut executor, "live upstream chunk after handoff").await,
            StreamChunk::from_pretty(" I\n + 5")
        );
        assert_eq!(
            expect_barrier_with_timeout(&mut executor, "final stop barrier")
                .await
                .epoch,
            stop_barrier.epoch
        );
    }
}
