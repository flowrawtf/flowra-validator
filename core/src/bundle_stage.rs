//! The `bundle_stage` processes bundles, which are list of transactions to be executed
//! sequentially and atomically.

use {
    crate::{
        bam_dependencies::BamConnectionState,
        banking_stage::{
            committer::{CommitTransactionDetails, Committer},
            consume_worker::ConsumeWorkerMetrics,
            consumer::{Consumer, ProcessTransactionBatchOutput},
            decision_maker::{BufferedPacketsDecision, DecisionMaker},
            scheduler_messages::MaxAge,
            transaction_scheduler::receive_and_buffer::PacketHandlingError,
        },
        bundle_stage::{
            bundle_account_locker::BundleAccountLocker,
            bundle_consumer::process_and_record_bundle,
            bundle_storage::{
                BundleOrdering, BundleStorage, BundleStorageEntry, BundleStorageError, PruneStats,
            },
        },
        packet_bundle::VerifiedPacketBundle,
        proxy::block_engine_stage::BlockBuilderFeeInfo,
        tip_manager::{CrankStep, TipManager, TipManagers},
    },
    agave_votor::slot_clock::SharedAlpenglowSlotClock,
    ahash::HashSet,
    arc_swap::ArcSwap,
    crossbeam_channel::{Receiver, RecvTimeoutError},
    smallvec::SmallVec,
    solana_gossip::cluster_info::ClusterInfo,
    solana_keypair::Keypair,
    solana_measure::measure_us,
    solana_poh::{poh_recorder::PohRecorder, transaction_recorder::TransactionRecorder},
    solana_pubkey::Pubkey,
    solana_runtime::{
        bank::{Bank, BankId},
        bank_forks::{BankForks, BankPair, SharableBanks},
        prioritization_fee_cache::PrioritizationFeeCache,
        transaction_execution::TransactionStatusSender,
        vote_sender_types::ReplayVoteSender,
    },
    solana_runtime_transaction::transaction_with_meta::TransactionWithMeta,
    solana_signature::{SIGNATURE_BYTES, Signature},
    solana_transaction::TransactionError,
    std::{
        collections::VecDeque,
        num::{NonZeroUsize, Saturating},
        sync::{
            Arc, RwLock,
            atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering},
        },
        thread::{self, Builder, JoinHandle},
        time::{Duration, Instant},
    },
};

pub mod bundle_account_locker;
mod bundle_consumer;
mod bundle_storage;
/// Upstream's lock-retry budget, sized for 400ms slots. Kept as the ceiling so a long test
/// slot never waits longer than Jito ever did.
const MAX_BUNDLE_RETRY_DURATION: Duration = Duration::from_millis(40);
/// A bundle (or crank step) that cannot take its account locks retries for this fraction of
/// the slot before it is given back to the buffer: 25ms at 400ms, 12.5ms at 200ms.
///
/// The bundle account locker already keeps BankingStage from taking new locks on the
/// bundle's accounts, so what the retry waits out is a batch that was already executing:
/// a few hundred microseconds, not tens of milliseconds. Waiting 40ms of a 200ms slot on one
/// bundle starves the rest of the window, and every bundle behind it in the window is
/// pre-locked the whole time, which keeps BankingStage off those accounts too.
const BUNDLE_RETRY_SLOT_DIVISOR: u128 = 16;

/// The lock-retry budget for one bundle on `bank`.
fn bundle_retry_duration(bank: &Bank) -> Duration {
    let budget = Duration::from_nanos(
        u64::try_from(bank.ns_per_slot / BUNDLE_RETRY_SLOT_DIVISOR).unwrap_or(u64::MAX),
    );
    budget.min(MAX_BUNDLE_RETRY_DURATION)
}
/// How long the loop waits for a bundle while the next leader window is far away.
const SLOT_BOUNDARY_CHECK_PERIOD: Duration = Duration::from_millis(10);
/// Poll while holding bundles for an imminent window, and while leader with nothing buffered.
///
/// Upstream waited not at all while bundles were buffered, whatever the leader state: with the
/// window still ahead that is a thread spinning at 100% of a core for the whole pre-leader
/// hold (20 slots, 4s at 200ms), re-reading a decision that cannot change for milliseconds.
/// Leader with nothing buffered, it waited the full 10ms above before it noticed a new bank,
/// 5% of a 200ms slot in which tips paid in our own block still went to the previous
/// leader's receiver and any bundle that arrived waited on the crank.
const LEADER_POLL_PERIOD: Duration = Duration::from_micros(500);
/// Poll while bundles are being held for a window more than a couple of slots away.
const HOLD_POLL_PERIOD: Duration = Duration::from_millis(1);

// Stats emitted periodically
#[derive(Default)]
pub struct BundleStageLoopMetrics {
    last_report: Option<Instant>,

    // total received
    num_bundles_received: Saturating<u64>,
    num_packets_received: Saturating<u64>,

    // newly buffered
    newly_buffered_bundles_count: Saturating<u64>,

    // currently buffered
    current_buffered_bundles_count: Saturating<u64>,
    current_buffered_packets_count: Saturating<u64>,

    // buffered due to cost model
    cost_model_buffered_bundles_count: Saturating<u64>,

    // number of bundles dropped during insertion
    num_bundles_dropped: Saturating<u64>,

    // buffered bundles dropped by a clear: a Forward decision or BAM taking over
    num_bundles_cleared: Saturating<u64>,

    // timings
    receive_and_buffer_bundles_elapsed_us: Saturating<u64>,
    process_buffered_bundles_elapsed_us: Saturating<u64>,

    num_bundles_dropped_empty_batch: Saturating<u64>,
    num_bundles_dropped_container_full: Saturating<u64>,
    num_bundles_dropped_packet_marked_discard: Saturating<u64>,
    num_bundles_dropped_packet_filter_error: Saturating<u64>,
    num_bundles_dropped_bundle_too_large: Saturating<u64>,
    num_bundles_dropped_duplicate_transaction: Saturating<u64>,

    tip_programs_error: Saturating<u64>,
    bundle_lock_errors: Saturating<u64>,
    bundles_processed: Saturating<u64>,
    bundles_failed: Saturating<u64>,
    bundles_retried: Saturating<u64>,

    // Where buffered bundles actually go. Every exit from the buffer used to be counted
    // *except* the two that fire in practice: the `Forward` branch clears the whole buffer,
    // and a failed execution destroys or retries the bundle. With 13 bundles received, 0
    // processed and every drop counter reading 0, the buffer still drained — the evidence
    // for why simply did not exist. These close that hole.
    decision_consume: Saturating<u64>,
    decision_forward: Saturating<u64>,
    decision_hold: Saturating<u64>,
    num_bundles_cleared_on_forward: Saturating<u64>,
    num_bundles_error_retryable: Saturating<u64>,
    num_bundles_error_non_retryable: Saturating<u64>,

    // Bundles dropped at leader-slot entry by `BundleStorage::prune_stale`, before any lock or
    // load was spent on them.
    num_bundles_pruned_stale_blockhash: Saturating<u64>,
    num_bundles_pruned_already_processed: Saturating<u64>,
    // Time the prune takes. It runs on this thread at the start of every leader bank, so
    // every microsecond here is a microsecond before the slot's first bundle executes.
    prune_us: Saturating<u64>,
    prune_max_us: u64,

    // `num_bundles_dropped_packet_filter_error` split by which check failed. A searcher whose
    // bundles all die at the filter is indistinguishable from any other drop without this.
    num_bundles_dropped_pf_sanitization: Saturating<u64>,
    num_bundles_dropped_pf_lock_validation: Saturating<u64>,
    num_bundles_dropped_pf_compute_budget: Saturating<u64>,
    num_bundles_dropped_pf_alt_resolution: Saturating<u64>,
    num_bundles_dropped_pf_filter_key: Saturating<u64>,

    // Which cost-model limit a bundle tripped. The bundle QoS path returns empty
    // `TransactionErrorMetrics` on rejection, so these never reach the worker error metrics;
    // this is the only place the limit is named.
    num_bundles_cost_model_block_limit: Saturating<u64>,
    num_bundles_cost_model_account_limit: Saturating<u64>,
    num_bundles_cost_model_data_limit: Saturating<u64>,
    num_bundles_cost_model_other: Saturating<u64>,
}

impl BundleStageLoopMetrics {
    pub fn increment_bundles_pruned(&mut self, stats: PruneStats, elapsed_us: u64) {
        self.num_bundles_pruned_stale_blockhash += stats.stale_blockhash;
        self.num_bundles_pruned_already_processed += stats.already_processed;
        self.prune_us += elapsed_us;
        self.prune_max_us = self.prune_max_us.max(elapsed_us);
    }

    /// Name the limit when the cost model refused a bundle. `process_and_record_bundle` marks the
    /// offending transaction `NotCommitted(<limit error>)` and the rest `CommitCancelled`.
    pub fn record_cost_model_reject(&mut self, output: &ProcessTransactionBatchOutput) {
        if output.cost_model_throttled_transactions_count == 0 {
            return;
        }
        let reason = output
            .execute_and_commit_transactions_output
            .commit_transactions_result
            .as_ref()
            .ok()
            .and_then(|results| {
                results.iter().find_map(|r| match r {
                    CommitTransactionDetails::NotCommitted(TransactionError::CommitCancelled) => {
                        None
                    }
                    CommitTransactionDetails::NotCommitted(err) => Some(err),
                    _ => None,
                })
            });
        match reason {
            Some(TransactionError::WouldExceedMaxBlockCostLimit) => {
                self.num_bundles_cost_model_block_limit += 1
            }
            Some(TransactionError::WouldExceedMaxAccountCostLimit) => {
                self.num_bundles_cost_model_account_limit += 1
            }
            Some(TransactionError::WouldExceedAccountDataBlockLimit) => {
                self.num_bundles_cost_model_data_limit += 1
            }
            _ => self.num_bundles_cost_model_other += 1,
        }
    }

    pub fn increment_bundle_dropped_error(&mut self, error: BundleStorageError) {
        self.num_bundles_dropped += 1;
        match error {
            BundleStorageError::EmptyBatch => {
                self.num_bundles_dropped_empty_batch += 1;
            }
            BundleStorageError::ContainerFull => {
                self.num_bundles_dropped_container_full += 1;
            }
            BundleStorageError::PacketMarkedDiscard(_) => {
                self.num_bundles_dropped_packet_marked_discard += 1;
            }
            BundleStorageError::PacketFilterError((err, _)) => {
                self.num_bundles_dropped_packet_filter_error += 1;
                match err {
                    PacketHandlingError::Sanitization => {
                        self.num_bundles_dropped_pf_sanitization += 1
                    }
                    PacketHandlingError::LockValidation => {
                        self.num_bundles_dropped_pf_lock_validation += 1
                    }
                    PacketHandlingError::ComputeBudget => {
                        self.num_bundles_dropped_pf_compute_budget += 1
                    }
                    PacketHandlingError::ALTResolution => {
                        self.num_bundles_dropped_pf_alt_resolution += 1
                    }
                    PacketHandlingError::FilterKey => self.num_bundles_dropped_pf_filter_key += 1,
                }
            }
            BundleStorageError::BundleTooLarge => {
                self.num_bundles_dropped_bundle_too_large += 1;
            }
            BundleStorageError::DuplicateTransaction => {
                self.num_bundles_dropped_duplicate_transaction += 1;
            }
        }
    }

    fn maybe_report(&mut self, report_interval_ms: u64) {
        let interval_passed = self.last_report.is_none_or(|last_report| {
            last_report.elapsed().as_millis() >= report_interval_ms as u128
        });
        if interval_passed && self.has_data() {
            datapoint_info!(
                "bundle_stage-loop_stats",
                ("num_bundles_received", self.num_bundles_received.0, i64),
                ("num_packets_received", self.num_packets_received.0, i64),
                (
                    "newly_buffered_bundles_count",
                    self.newly_buffered_bundles_count.0,
                    i64
                ),
                (
                    "current_buffered_bundles_count",
                    self.current_buffered_bundles_count.0,
                    i64
                ),
                (
                    "current_buffered_packets_count",
                    self.current_buffered_packets_count.0,
                    i64
                ),
                (
                    "cost_model_buffered_bundles_count",
                    self.cost_model_buffered_bundles_count.0,
                    i64
                ),
                ("num_bundles_dropped", self.num_bundles_dropped.0, i64),
                ("num_bundles_cleared", self.num_bundles_cleared.0, i64),
                (
                    "receive_and_buffer_bundles_elapsed_us",
                    self.receive_and_buffer_bundles_elapsed_us.0,
                    i64
                ),
                (
                    "process_buffered_bundles_elapsed_us",
                    self.process_buffered_bundles_elapsed_us.0,
                    i64
                ),
                (
                    "num_bundles_dropped_empty_batch",
                    self.num_bundles_dropped_empty_batch.0,
                    i64
                ),
                (
                    "num_bundles_dropped_container_full",
                    self.num_bundles_dropped_container_full.0,
                    i64
                ),
                (
                    "num_bundles_dropped_packet_marked_discard",
                    self.num_bundles_dropped_packet_marked_discard.0,
                    i64
                ),
                (
                    "num_bundles_dropped_packet_filter_error",
                    self.num_bundles_dropped_packet_filter_error.0,
                    i64
                ),
                (
                    "num_bundles_dropped_bundle_too_large",
                    self.num_bundles_dropped_bundle_too_large.0,
                    i64
                ),
                (
                    "num_bundles_dropped_duplicate_transaction",
                    self.num_bundles_dropped_duplicate_transaction.0,
                    i64
                ),
                ("tip_programs_error", self.tip_programs_error.0, i64),
                ("bundle_lock_errors", self.bundle_lock_errors.0, i64),
                ("bundles_processed", self.bundles_processed.0, i64),
                ("bundles_failed", self.bundles_failed.0, i64),
                ("bundles_retried", self.bundles_retried.0, i64),
                ("decision_consume", self.decision_consume.0, i64),
                ("decision_forward", self.decision_forward.0, i64),
                ("decision_hold", self.decision_hold.0, i64),
                (
                    "num_bundles_cleared_on_forward",
                    self.num_bundles_cleared_on_forward.0,
                    i64
                ),
                (
                    "num_bundles_error_retryable",
                    self.num_bundles_error_retryable.0,
                    i64
                ),
                (
                    "num_bundles_error_non_retryable",
                    self.num_bundles_error_non_retryable.0,
                    i64
                ),
                (
                    "num_bundles_pruned_stale_blockhash",
                    self.num_bundles_pruned_stale_blockhash.0,
                    i64
                ),
                (
                    "num_bundles_pruned_already_processed",
                    self.num_bundles_pruned_already_processed.0,
                    i64
                ),
                ("prune_us", self.prune_us.0 as i64, i64),
                ("prune_max_us", self.prune_max_us as i64, i64),
                (
                    "num_bundles_dropped_pf_sanitization",
                    self.num_bundles_dropped_pf_sanitization.0,
                    i64
                ),
                (
                    "num_bundles_dropped_pf_lock_validation",
                    self.num_bundles_dropped_pf_lock_validation.0,
                    i64
                ),
                (
                    "num_bundles_dropped_pf_compute_budget",
                    self.num_bundles_dropped_pf_compute_budget.0,
                    i64
                ),
                (
                    "num_bundles_dropped_pf_alt_resolution",
                    self.num_bundles_dropped_pf_alt_resolution.0,
                    i64
                ),
                (
                    "num_bundles_dropped_pf_filter_key",
                    self.num_bundles_dropped_pf_filter_key.0,
                    i64
                ),
                (
                    "num_bundles_cost_model_block_limit",
                    self.num_bundles_cost_model_block_limit.0,
                    i64
                ),
                (
                    "num_bundles_cost_model_account_limit",
                    self.num_bundles_cost_model_account_limit.0,
                    i64
                ),
                (
                    "num_bundles_cost_model_data_limit",
                    self.num_bundles_cost_model_data_limit.0,
                    i64
                ),
                (
                    "num_bundles_cost_model_other",
                    self.num_bundles_cost_model_other.0,
                    i64
                ),
            );
        }
        if interval_passed {
            // Also drops the elapsed time of idle loops, which `has_data` ignores.
            *self = Self {
                last_report: Some(Instant::now()),
                ..Self::default()
            };
        }
    }

    pub fn has_data(&self) -> bool {
        self.num_bundles_received.0 > 0
            || self.num_packets_received.0 > 0
            || self.newly_buffered_bundles_count.0 > 0
            || self.current_buffered_bundles_count.0 > 0
            || self.current_buffered_packets_count.0 > 0
            || self.cost_model_buffered_bundles_count.0 > 0
            || self.num_bundles_dropped.0 > 0
            || self.num_bundles_cleared.0 > 0
            || self.num_bundles_dropped_empty_batch.0 > 0
            || self.num_bundles_dropped_container_full.0 > 0
            || self.num_bundles_dropped_packet_marked_discard.0 > 0
            || self.num_bundles_dropped_packet_filter_error.0 > 0
            || self.num_bundles_dropped_bundle_too_large.0 > 0
            || self.num_bundles_dropped_duplicate_transaction.0 > 0
            || self.tip_programs_error.0 > 0
            || self.bundle_lock_errors.0 > 0
            || self.bundles_processed.0 > 0
            || self.bundles_failed.0 > 0
            || self.bundles_retried.0 > 0
            || self.num_bundles_cleared_on_forward.0 > 0
            || self.num_bundles_error_retryable.0 > 0
            || self.num_bundles_error_non_retryable.0 > 0
            || self.num_bundles_pruned_stale_blockhash.0 > 0
            || self.num_bundles_pruned_already_processed.0 > 0
            || self.num_bundles_cost_model_block_limit.0 > 0
            || self.num_bundles_cost_model_account_limit.0 > 0
            || self.num_bundles_cost_model_data_limit.0 > 0
            || self.num_bundles_cost_model_other.0 > 0
    }
}

type BundleExecutionResult<T> = Result<T, BundleExecutionError>;

#[derive(Debug)]
enum BundleExecutionError {
    ErrorRetryable,
    ErrorNonRetryable,
}

/// What the last leader-state decision said, reduced to what the receive loop needs to pick
/// its poll interval.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LeaderPhase {
    /// A leader bank is live (or a slot of ours is, and its bank is about to be).
    Leader,
    /// Bundles are held for a window a couple of slots away.
    Hold,
    /// Bundles are held for a window further away than that.
    ForwardAndHold,
    /// No window in sight; the buffer is cleared.
    Forward,
}

impl LeaderPhase {
    /// How long the loop may wait for a bundle before it looks at the leader state again.
    fn recv_timeout(self, bundles_buffered: bool) -> Duration {
        match self {
            Self::Leader if bundles_buffered => Duration::ZERO,
            Self::Leader | Self::Hold => LEADER_POLL_PERIOD,
            Self::ForwardAndHold => HOLD_POLL_PERIOD,
            Self::Forward => SLOT_BOUNDARY_CHECK_PERIOD,
        }
    }
}

pub struct BundleStage {
    bundle_thread: JoinHandle<()>,
}

/// What one round of tip-program maintenance means for the bundles waiting on a bank.
#[derive(Debug, Default, PartialEq, Eq)]
struct TipCrankOutcome {
    failures: usize,
    /// The primary (our own) program failed in a way that can succeed on a later poll.
    primary_retryable: bool,
    /// The primary program's receiver chain is broken on this bank for good: a blocking step
    /// (initialize, the TDA, the receiver) failed with an error a retry cannot clear, so the
    /// tip receiver may still name the previous leader.
    primary_stale: bool,
}

impl TipCrankOutcome {
    /// Record a step that failed for good. `blocking` is whether later steps of the same
    /// program read what this one was supposed to write.
    fn record_failure(&mut self, primary: bool, blocking: bool, error: &BundleExecutionError) {
        self.failures += 1;
        if !primary {
            return;
        }
        match error {
            BundleExecutionError::ErrorRetryable => self.primary_retryable = true,
            BundleExecutionError::ErrorNonRetryable if blocking => self.primary_stale = true,
            BundleExecutionError::ErrorNonRetryable => {}
        }
    }

    /// Hold bundles while our own program's crank can still succeed in this slot.
    fn hold_bundles(&self) -> bool {
        self.primary_retryable
    }

    /// Skip bundles on this bank: our own program's receiver chain failed for good, so they
    /// would run against a stale tip receiver and the next crank would sweep their tips to it.
    fn skip_bundles(&self) -> bool {
        self.primary_stale
    }
}

impl BundleStage {
    #[allow(clippy::new_ret_no_self)]
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        cluster_info: &Arc<ClusterInfo>,
        bank_forks: Arc<RwLock<BankForks>>,
        poh_recorder: &Arc<RwLock<PohRecorder>>,
        alpenglow_slot_clock: SharedAlpenglowSlotClock,
        transaction_recorder: TransactionRecorder,
        bundle_receiver: Receiver<VerifiedPacketBundle>,
        transaction_status_sender: Option<TransactionStatusSender>,
        replay_vote_sender: ReplayVoteSender,
        log_messages_bytes_limit: Option<usize>,
        exit: Arc<AtomicBool>,
        tip_managers: TipManagers,
        bundle_account_locker: BundleAccountLocker,
        block_builder_fee_info: &Arc<ArcSwap<BlockBuilderFeeInfo>>,
        bam_enabled: Arc<AtomicU8>,
        prioritization_fee_cache: Option<Arc<PrioritizationFeeCache>>,
        blacklisted_accounts: HashSet<Pubkey>,
    ) -> Self {
        let committer = Committer::new(
            transaction_status_sender,
            replay_vote_sender,
            prioritization_fee_cache,
        );
        let decision_maker = DecisionMaker::new(
            poh_recorder.read().unwrap().shared_leader_state(),
            bank_forks.read().unwrap().migration_status(),
            alpenglow_slot_clock,
        );

        let consumer = Consumer::new(committer, transaction_recorder, log_messages_bytes_limit);

        let block_builder_fee_info = block_builder_fee_info.clone();
        let cluster_info = cluster_info.clone();
        let sharable_banks = bank_forks.read().unwrap().sharable_banks();
        let bundle_thread = Builder::new()
            .name("solBundleStgTx".to_string())
            .spawn(move || {
                Self::process_loop(
                    sharable_banks,
                    bundle_receiver,
                    decision_maker,
                    consumer,
                    exit,
                    blacklisted_accounts,
                    bundle_account_locker,
                    tip_managers,
                    block_builder_fee_info,
                    bam_enabled,
                    cluster_info,
                );
            })
            .unwrap();

        Self { bundle_thread }
    }

    pub fn join(self) -> thread::Result<()> {
        self.bundle_thread.join()
    }

    #[allow(clippy::too_many_arguments)]
    fn process_loop(
        sharable_banks: SharableBanks,
        mut bundle_receiver: Receiver<VerifiedPacketBundle>,
        mut decision_maker: DecisionMaker,
        consumer: Consumer,
        exit: Arc<AtomicBool>,
        blacklisted_accounts: HashSet<Pubkey>,
        bundle_account_locker: BundleAccountLocker,
        tip_managers: TipManagers,
        block_builder_fee_info: Arc<ArcSwap<BlockBuilderFeeInfo>>,
        bam_enabled: Arc<AtomicU8>,
        cluster_info: Arc<ClusterInfo>,
    ) {
        let ordering = BundleOrdering::from_env();
        info!("bundle stage ordering: {ordering:?}");
        let mut bundle_storage =
            BundleStorage::with_ordering(2_000, ordering, tip_managers.get_tip_accounts().clone());

        let mut bundle_stage_metrics = BundleStageLoopMetrics {
            last_report: Some(Instant::now()),
            ..BundleStageLoopMetrics::default()
        };
        let consume_worker_metrics = ConsumeWorkerMetrics::new();

        let mut last_tip_update = None;
        let mut tip_upkeep_failed_bank_id = None;
        let mut phase = LeaderPhase::Forward;
        while !exit.load(Ordering::Relaxed) {
            let block_engine_processing = Self::block_engine_processing_enabled(
                &bam_enabled,
                &mut bundle_storage,
                &mut bundle_stage_metrics,
            );

            // The receive below waits no longer than the phase's poll period, so the
            // leader state is read once per wake: a new bank is cranked within that
            // period, buffered bundles run as soon as it exists.
            if block_engine_processing {
                let (new_phase, process_buffered_packets_time_us) =
                    measure_us!(Self::process_buffered_bundles(
                        &mut decision_maker,
                        &consumer,
                        &mut bundle_storage,
                        &bundle_account_locker,
                        &mut bundle_stage_metrics,
                        &mut last_tip_update,
                        &mut tip_upkeep_failed_bank_id,
                        &block_builder_fee_info,
                        &tip_managers,
                        &cluster_info,
                        &consume_worker_metrics
                    ));
                bundle_stage_metrics.process_buffered_bundles_elapsed_us +=
                    process_buffered_packets_time_us;
                phase = new_phase;
            }

            let start = Instant::now();
            let recv_timeout = phase.recv_timeout(bundle_storage.unprocessed_bundles_len() > 0);
            if let Err(RecvTimeoutError::Disconnected) = Self::receive_and_buffer_bundles(
                &sharable_banks,
                &mut bundle_receiver,
                &mut bundle_storage,
                &blacklisted_accounts,
                &mut bundle_stage_metrics,
                recv_timeout,
            ) {
                break;
            }
            if !block_engine_processing {
                bundle_stage_metrics.num_bundles_cleared += bundle_storage.clear() as u64;
            }
            let elapsed = start.elapsed();

            bundle_stage_metrics.receive_and_buffer_bundles_elapsed_us +=
                elapsed.as_micros() as u64;

            bundle_stage_metrics.current_buffered_bundles_count =
                Saturating(bundle_storage.unprocessed_bundles_len() as u64);
            bundle_stage_metrics.current_buffered_packets_count =
                Saturating(bundle_storage.num_packets_buffered() as u64);
            bundle_stage_metrics.cost_model_buffered_bundles_count =
                Saturating(bundle_storage.cost_model_buffered_bundles_len() as u64);

            bundle_stage_metrics.maybe_report(20);
            // Also reports a window's tail and tip upkeep that no bundle followed.
            consume_worker_metrics.maybe_report_and_reset("bundle_stage");
        }
    }

    fn block_engine_processing_enabled(
        bam_enabled: &AtomicU8,
        bundle_storage: &mut BundleStorage,
        bundle_stage_metrics: &mut BundleStageLoopMetrics,
    ) -> bool {
        if bam_enabled.load(Ordering::Acquire) <= BamConnectionState::Connecting as u8 {
            return true;
        }
        bundle_stage_metrics.num_bundles_cleared += bundle_storage.clear() as u64;
        let _ = bam_enabled.compare_exchange(
            BamConnectionState::DrainingBlockEngine as u8,
            BamConnectionState::BlockEngineDrained as u8,
            Ordering::Release,
            Ordering::Relaxed,
        );
        false
    }

    fn receive_and_buffer_bundles(
        sharable_banks: &SharableBanks,
        bundle_receiver: &mut Receiver<VerifiedPacketBundle>,
        bundle_storage: &mut BundleStorage,
        blacklisted_accounts: &HashSet<Pubkey>,
        bundle_stage_metrics: &mut BundleStageLoopMetrics,
        recv_timeout: Duration,
    ) -> Result<(), RecvTimeoutError> {
        let bundle = bundle_receiver.recv_timeout(recv_timeout)?;
        let BankPair {
            root_bank,
            working_bank,
        } = sharable_banks.load();
        for bundle in std::iter::once(bundle).chain(bundle_receiver.try_iter()) {
            let num_packets = bundle.batch().len();

            bundle_stage_metrics.num_bundles_received += 1;
            bundle_stage_metrics.num_packets_received += num_packets as u64;

            // The bundle is consumed by the insert, so read the leading signature now; it is
            // only needed to name a dropped bundle in the debug log.
            let first_signature = log::log_enabled!(log::Level::Debug)
                .then(|| Self::first_signature(&bundle))
                .flatten();

            match bundle_storage.insert_bundle(
                bundle,
                &root_bank,
                &working_bank,
                blacklisted_accounts,
            ) {
                Ok(_) => {
                    bundle_stage_metrics.newly_buffered_bundles_count += 1;
                }
                Err(e) => {
                    if let BundleStorageError::PacketFilterError((err, idx)) = &e {
                        debug!(
                            "bundle dropped by packet filter: {err:?} at packet {idx}, first \
                             signature {first_signature:?}"
                        );
                    }
                    bundle_stage_metrics.increment_bundle_dropped_error(e);
                }
            }
        }

        Ok(())
    }

    /// The first signature of the bundle's first packet, read straight off the wire bytes
    /// (1-byte signature count, then the signatures). `None` if the packet is too short.
    fn first_signature(bundle: &VerifiedPacketBundle) -> Option<Signature> {
        let packet = bundle.batch().iter().next()?;
        let bytes = packet.data(1..1 + SIGNATURE_BYTES)?;
        Signature::try_from(bytes).ok()
    }

    #[allow(clippy::too_many_arguments)]
    fn process_buffered_bundles(
        decision_maker: &mut DecisionMaker,
        consumer: &Consumer,
        bundle_storage: &mut BundleStorage,
        bundle_account_locker: &BundleAccountLocker,
        bundle_stage_metrics: &mut BundleStageLoopMetrics,
        last_tip_update: &mut Option<(BankId, bool)>,
        tip_upkeep_failed_bank_id: &mut Option<BankId>,
        block_builder_fee_info: &Arc<ArcSwap<BlockBuilderFeeInfo>>,
        tip_managers: &TipManagers,
        cluster_info: &Arc<ClusterInfo>,
        consume_worker_metrics: &ConsumeWorkerMetrics,
    ) -> LeaderPhase {
        match decision_maker.make_atomic_consume_or_forward_decision() {
            // BufferedPacketsDecision::Consume means this leader is scheduled to be running at the moment.
            // Execute, record, and commit as many bundles possible given time, compute, and other constraints.
            BufferedPacketsDecision::Consume(bank) => {
                bundle_stage_metrics.decision_consume += 1;
                Self::consume_bundles(
                    &bank,
                    bundle_storage,
                    bundle_account_locker,
                    consumer,
                    bundle_stage_metrics,
                    last_tip_update,
                    tip_upkeep_failed_bank_id,
                    block_builder_fee_info,
                    tip_managers,
                    cluster_info,
                    consume_worker_metrics,
                );
                LeaderPhase::Leader
            }
            // BufferedPacketsDecision::Forward means the leader is slot is far away.
            // Bundles aren't forwarded because it breaks atomicity guarantees, so just drop them.
            BufferedPacketsDecision::Forward => {
                // Silently discarding a buffered bundle here is by design (forwarding one
                // would break atomicity), but it is indistinguishable from "we executed it"
                // unless it is counted — this branch is the buffer's busiest exit.
                bundle_stage_metrics.decision_forward += 1;
                let cleared = bundle_storage.clear() as u64;
                bundle_stage_metrics.num_bundles_cleared += cleared;
                bundle_stage_metrics.num_bundles_cleared_on_forward += cleared;
                LeaderPhase::Forward
            }
            // BufferedPacketsDecision::ForwardAndHold | BufferedPacketsDecision::Hold means the validator
            // is approaching the leader slot, hold bundles. Also, bundles aren't forwarded because it breaks
            // atomicity guarantees
            BufferedPacketsDecision::ForwardAndHold => {
                bundle_stage_metrics.decision_hold += 1;
                LeaderPhase::ForwardAndHold
            }
            BufferedPacketsDecision::Hold => {
                bundle_stage_metrics.decision_hold += 1;
                LeaderPhase::Hold
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn consume_bundles(
        bank: &Arc<Bank>,
        bundle_storage: &mut BundleStorage,
        bundle_account_locker: &BundleAccountLocker,
        consumer: &Consumer,
        bundle_stage_metrics: &mut BundleStageLoopMetrics,
        last_tip_update: &mut Option<(BankId, bool)>,
        tip_upkeep_failed_bank_id: &mut Option<BankId>,
        block_builder_fee_info: &Arc<ArcSwap<BlockBuilderFeeInfo>>,
        tip_managers: &TipManagers,
        cluster_info: &Arc<ClusterInfo>,
        consume_worker_metrics: &ConsumeWorkerMetrics,
    ) {
        if *tip_upkeep_failed_bank_id == Some(bank.bank_id()) {
            return;
        }

        // Keyed by bank, not slot: an Alpenglow sad handover replaces the leader bank for the
        // same slot with one built on a different parent, and the crank committed to the
        // cleared bank is gone with it. Tip state lives in the bank, so the replacement needs
        // its own upkeep. `last_tip_update` is `(bank id, done)`; `false` marks a counted
        // retryable failure.
        if *last_tip_update != Some((bank.bank_id(), true)) {
            let outcome = Self::handle_tip_programs(
                bank,
                bundle_account_locker,
                consumer,
                tip_managers,
                cluster_info,
                block_builder_fee_info,
                consume_worker_metrics,
            );
            if outcome.hold_bundles() {
                // Our own program's crank can still succeed on this bank. Bundles run now would
                // tip PDAs whose receiver still names the previous leader, and the next
                // successful crank would pay those tips out to it. Retry on the next poll,
                // counting and logging the failure once per bank.
                if last_tip_update.replace((bank.bank_id(), false)) != Some((bank.bank_id(), false))
                {
                    bundle_stage_metrics.tip_programs_error += outcome.failures as u64;
                    error!("tip programs error, not processing bundles");
                }
                return;
            }
            bundle_stage_metrics.tip_programs_error += outcome.failures as u64;
            if outcome.skip_bundles() {
                // Our own program's receiver chain is broken on this bank and a retry cannot
                // mend it, so the tip receiver may still name the previous leader. Bundles must
                // not run against it; the next bank gets its own crank.
                error!("tip programs error, not processing bundles on this bank");
                *tip_upkeep_failed_bank_id = Some(bank.bank_id());
                return;
            }
            // Anything else (an upstream program we do not control, a block builder the
            // program rejects) must not stop us building the block.
            *last_tip_update = Some((bank.bank_id(), true));
        }

        // Clear out what this bank would reject anyway, so the window opens on live bundles.
        let (prune_stats, prune_us) = measure_us!(bundle_storage.prune_stale(bank));
        bundle_stage_metrics.increment_bundles_pruned(prune_stats, prune_us);

        const BUNDLE_WINDOW_SIZE: NonZeroUsize = NonZeroUsize::new(10).unwrap();
        let mut bundles = VecDeque::with_capacity(BUNDLE_WINDOW_SIZE.get());

        // This loop shall:
        // - Pop a bundle from the bundle storage
        // - Try to pre-lock the bundle with the bundle account locker, destorying the bundle if it fails
        // - Add the bundle to the back of the bundles deque
        // - If the bundles deque is full, process the bundle at the front of the deque.
        // - After processing it, check to see if it's a retryable error.
        // - If it's a retryable error, add the bundle back to the back of the bundles deque
        // - If it's not a retryable error, destroy the bundle
        //
        // The BUNDLE_WINDOW_SIZE should be chosen such that it's not holding too many bundles pre-locks at once
        // to prevent BankingStage from being starved of transactions to process.
        //
        // Requirements:
        // - Any bundle that gets popped must be destoryed
        // - Any bundle that gets locked with the bundle account locker shall be destroyed
        loop {
            // Always ensure the window is filled with bundles, breaking out when the bundle deque is full or no more bundles are available to pop
            while bundles.len() < BUNDLE_WINDOW_SIZE.get() {
                let Some(bundle) = bundle_storage.pop_bundle(bank.slot()) else {
                    break;
                };

                if bundle_account_locker
                    .lock_bundle(&bundle.transactions, bank)
                    .is_err()
                {
                    bundle_stage_metrics.bundle_lock_errors += 1;
                    bundle_storage.destroy_bundle(bundle);
                    continue;
                }

                bundles.push_back(bundle);
            }

            let Some(bundle) = bundles.pop_front() else {
                break;
            };
            // `process_bundle` defers without executing once the bank completes; not a retry.
            let deferred = bank.is_complete();
            let result = Self::process_bundle(
                bank,
                &bundle,
                consumer,
                consume_worker_metrics,
                bundle_stage_metrics,
            );
            let _ = bundle_account_locker.unlock_bundle(&bundle.transactions, bank);
            match result {
                Ok(()) => {
                    bundle_stage_metrics.bundles_processed += 1;
                    bundle_storage.destroy_bundle(bundle);
                }
                Err(BundleExecutionError::ErrorRetryable) => {
                    if !deferred {
                        bundle_stage_metrics.bundles_retried += 1;
                    }
                    bundle_stage_metrics.num_bundles_error_retryable += 1;
                    bundle_storage.retry_bundle(bundle);
                }
                Err(BundleExecutionError::ErrorNonRetryable) => {
                    bundle_stage_metrics.bundles_failed += 1;
                    bundle_stage_metrics.num_bundles_error_non_retryable += 1;
                    bundle_storage.destroy_bundle(bundle);
                }
            }
            consume_worker_metrics.maybe_report_and_reset("bundle_stage");
        }

        debug_assert!(
            bundle_account_locker
                .account_locks()
                .read_locks()
                .is_empty(),
            "bundle account read locks should be empty"
        );
        debug_assert!(
            bundle_account_locker
                .account_locks()
                .write_locks()
                .is_empty(),
            "bundle account write locks should be empty"
        );
    }

    /// Initialize and crank every managed tip program on `bank`. Programs are cranked
    /// independently: a program we cannot crank (wrong config, an upstream program we do not
    /// fully control) must not stop us cranking the others. The outcome says how many steps
    /// failed and whether our own program's failure can still succeed on a later poll, which
    /// is the only failure that holds bundles.
    fn handle_tip_programs(
        bank: &Arc<Bank>,
        bundle_account_locker: &BundleAccountLocker,
        consumer: &Consumer,
        tip_managers: &TipManagers,
        cluster_info: &Arc<ClusterInfo>,
        block_builder_fee_info: &Arc<ArcSwap<BlockBuilderFeeInfo>>,
        consume_worker_metrics: &ConsumeWorkerMetrics,
    ) -> TipCrankOutcome {
        // Tip programs fund PDAs with Rent::get().minimum_balance(). When rent is
        // free (local-cluster), that is 0 lamports and accounts-db drops the
        // accounts, so init/crank can never succeed. Skip instead of retrying
        // doomed work every poll.
        if bank.rent_collector().rent.minimum_balance(0) == 0 {
            debug!("skipping tip program init/crank because rent is free");
            return TipCrankOutcome::default();
        }
        let keypair = cluster_info.keypair();
        let bb_info = block_builder_fee_info.load();
        let mut outcome = TipCrankOutcome::default();
        let block_builder_known = Self::block_builder_known(&bb_info);
        if !block_builder_known {
            // Polled until the crank succeeds; say it once per slot.
            static LAST_WARNED_SLOT: AtomicU64 = AtomicU64::new(u64::MAX);
            if LAST_WARNED_SLOT.swap(bank.slot(), Ordering::Relaxed) != bank.slot() {
                warn!(
                    "block builder fee info not received yet; tip crank waits for the block engine"
                );
            }
        }

        // Programs are cranked independently: a program we cannot crank (wrong config, an
        // upstream program we do not fully control) must not stop us cranking the others.
        for (index, tip_manager) in tip_managers.iter().enumerate() {
            let program = tip_manager.tip_payment_program_id();
            let primary = index == 0;

            if let Err(e) = Self::handle_initialize_tip_programs(
                bank,
                bundle_account_locker,
                consumer,
                tip_manager,
                consume_worker_metrics,
                &keypair,
            ) {
                warn!("tip program {program} initialize failed: {e:?}");
                outcome.record_failure(primary, true, &e);
                continue;
            }

            // Until the block engine publishes its builder, the fee info holds the default
            // pubkey: the system program, which the crank must pass writable and the runtime
            // demotes to read-only (ConstraintMut). Wait for it, as upstream does.
            if !block_builder_known {
                outcome.record_failure(primary, true, &BundleExecutionError::ErrorRetryable);
                continue;
            }

            let steps = match tip_manager.get_crank_steps(bank, &keypair, &bb_info) {
                Ok(steps) => steps,
                Err(e) => {
                    // The config the crank reads is missing or unreadable; the chain cannot run.
                    warn!("tip program {program} crank could not be built: {e:?}");
                    outcome.record_failure(primary, true, &BundleExecutionError::ErrorNonRetryable);
                    continue;
                }
            };

            // A failing step with a fallback is retried as its split steps; a failing
            // blocking step without one ends this program's chain, since later steps read
            // what it was supposed to write. `execute_tip_bundle` names the step and its
            // commit results when it fails.
            CrankStep::run_chain(
                steps,
                &mut |step| {
                    Self::execute_tip_bundle(
                        step.label,
                        bank,
                        &step.txs,
                        bundle_account_locker,
                        consumer,
                        consume_worker_metrics,
                    )
                },
                &mut |step, error| outcome.record_failure(primary, step.blocking, error),
            );
        }

        outcome
    }

    /// Whether the block engine has sent a block builder yet. Before that the fee info is
    /// `Default`, whose pubkey is the system program.
    fn block_builder_known(info: &BlockBuilderFeeInfo) -> bool {
        info.block_builder != Pubkey::default()
    }

    fn handle_initialize_tip_programs(
        bank: &Arc<Bank>,
        bundle_account_locker: &BundleAccountLocker,
        consumer: &Consumer,
        tip_manager: &TipManager,
        consume_worker_metrics: &ConsumeWorkerMetrics,
        keypair: &Keypair,
    ) -> BundleExecutionResult<()> {
        Self::execute_tip_bundle(
            "initialize",
            bank,
            &tip_manager.get_initialize_tip_programs_bundle(bank, keypair),
            bundle_account_locker,
            consumer,
            consume_worker_metrics,
        )
    }

    fn execute_tip_bundle(
        label: &str,
        bank: &Arc<Bank>,
        transactions: &[impl TransactionWithMeta],
        bundle_account_locker: &BundleAccountLocker,
        consumer: &Consumer,
        consume_worker_metrics: &ConsumeWorkerMetrics,
    ) -> BundleExecutionResult<()> {
        if transactions.is_empty() {
            return Ok(());
        }
        let max_age = MaxAge {
            sanitized_epoch: bank.epoch(),
            alt_invalidation_slot: bank.slot(),
        };
        // SmallVec 2: tip-manager init and crank bundles each have at most two transactions.
        let max_ages: SmallVec<[MaxAge; 2]> = SmallVec::from_elem(max_age, transactions.len());
        let _ = bundle_account_locker.lock_bundle(transactions, bank);
        let output = process_and_record_bundle(
            consumer,
            bank,
            transactions,
            &max_ages,
            bundle_retry_duration(bank),
        );
        let _ = bundle_account_locker.unlock_bundle(transactions, bank);

        consume_worker_metrics.update_for_consume(&output);
        consume_worker_metrics.set_has_data(true);
        let bundle_result = Self::to_bundle_result(&output);
        let commit_results = &output
            .execute_and_commit_transactions_output
            .commit_transactions_result;
        match &bundle_result {
            Ok(()) => debug!("{label} tip program output: {commit_results:?}"),
            // The enum alone hides which transaction error actually fired, so surface the
            // commit results too — this is the only place they exist.
            Err(e) => warn!("{label} tip program failed: {e:?} results={commit_results:?}"),
        }
        info!("{label} tip program output: {bundle_result:?}");
        bundle_result
    }

    fn to_bundle_result(output: &ProcessTransactionBatchOutput) -> BundleExecutionResult<()> {
        // A PoH record error is retryable.
        let Ok(results) = &output
            .execute_and_commit_transactions_output
            .commit_transactions_result
        else {
            return Err(BundleExecutionError::ErrorRetryable);
        };
        // If all the commit transactions results are committed without an error, return ok.
        if results
            .iter()
            .all(|r| matches!(r, CommitTransactionDetails::Committed { result: Ok(_), .. }))
        {
            Ok(())
        }
        // If there were any cost model throttled transactions or account in use, it's retryable
        else if output.cost_model_throttled_transactions_count > 0
            || results.iter().any(|r| {
                matches!(
                    r,
                    CommitTransactionDetails::NotCommitted(TransactionError::AccountInUse)
                )
            })
        {
            Err(BundleExecutionError::ErrorRetryable)
        }
        // If there were any other errors, it's non-retryable
        else {
            Err(BundleExecutionError::ErrorNonRetryable)
        }
    }

    fn process_bundle(
        bank: &Arc<Bank>,
        bundle: &BundleStorageEntry,
        consumer: &Consumer,
        consume_worker_metrics: &ConsumeWorkerMetrics,
        bundle_stage_metrics: &mut BundleStageLoopMetrics,
    ) -> BundleExecutionResult<()> {
        if bank.is_complete() {
            return Err(BundleExecutionError::ErrorRetryable);
        }

        let output = process_and_record_bundle(
            consumer,
            bank,
            &bundle.transactions,
            &bundle.max_ages,
            bundle_retry_duration(bank),
        );

        consume_worker_metrics.update_for_consume(&output);
        consume_worker_metrics.set_has_data(true);
        bundle_stage_metrics.record_cost_model_reject(&output);

        let result = Self::to_bundle_result(&output);

        if log::log_enabled!(log::Level::Debug) {
            let signatures: Vec<_> = bundle
                .transactions
                .iter()
                .map(|tx| tx.signatures())
                .collect();
            debug!(
                "execution results: bundle signatures: {:?}, result: {:?} \
                 cost_model_throttled_transactions_count: {:?} output: {:?}",
                signatures,
                result,
                output.cost_model_throttled_transactions_count,
                output
                    .execute_and_commit_transactions_output
                    .commit_transactions_result
            );
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::{
            banking_stage::{
                consumer::{ExecuteAndCommitTransactionsOutput, LeaderProcessedTransactionCounts},
                leader_slot_timing_metrics::LeaderExecuteAndCommitTimings,
            },
            bundle_stage::bundle_storage::tests::insert_tx,
            tip_manager::{
                CrankStep, TipDistributionAccountConfig, TipManagerConfig,
                tip_payment::JitoTipPaymentConfig,
            },
        },
        agave_feature_set::FeatureSet,
        borsh::BorshDeserialize,
        crossbeam_channel::{Sender, bounded, unbounded},
        solana_account::{AccountSharedData, ReadableAccount},
        solana_cluster_type::ClusterType,
        solana_fee_calculator::{DEFAULT_TARGET_LAMPORTS_PER_SIGNATURE, FeeRateGovernor},
        solana_genesis_config::GenesisConfig,
        solana_gossip::contact_info::ContactInfo,
        solana_keypair::Keypair,
        solana_leader_schedule::SlotLeader,
        solana_ledger::{
            blockstore::Blockstore, genesis_utils::GenesisConfigInfo,
            get_tmp_ledger_path_auto_delete, leader_schedule_cache::LeaderScheduleCache,
        },
        solana_native_token::LAMPORTS_PER_SOL,
        solana_net_utils::SocketAddrSpace,
        solana_perf::{
            packet::{BytesPacket, PacketBatch},
            test_tx::test_tx,
        },
        solana_poh::record_channels::{RecordReceiver, record_channels},
        solana_poh_config::PohConfig,
        solana_program_binaries::{jito_tip_distribution, jito_tip_payment, spl_programs},
        solana_rent::Rent,
        solana_runtime::genesis_utils::create_genesis_config_with_leader_ex,
        solana_signer::Signer,
        solana_svm::{
            transaction_commit_result::TransactionCommitResultExtensions,
            transaction_error_metrics::TransactionErrorMetrics,
            transaction_processor::ExecutionRecordingConfig,
        },
        solana_svm_timings::ExecuteTimings,
        solana_system_transaction::transfer,
        solana_time_utils::timestamp,
        solana_vote_program::vote_state::VoteStateV4,
        tempfile::TempDir,
    };

    fn cluster_info_for(keypair: Arc<Keypair>) -> Arc<ClusterInfo> {
        Arc::new(ClusterInfo::new(
            ContactInfo::new_localhost(&keypair.pubkey(), timestamp()),
            keypair,
            SocketAddrSpace::Unspecified,
        ))
    }

    /// Recorded batches stay in the returned receiver; `BlockCreationLoop` drains it in production.
    fn new_consumer() -> (Consumer, RecordReceiver) {
        let (record_sender, record_receiver) = record_channels(false);
        let (replay_vote_sender, _replay_vote_receiver) = unbounded();
        let consumer = Consumer::new(
            Committer::new(None, replay_vote_sender, None),
            TransactionRecorder::new(record_sender),
            None,
        );
        (consumer, record_receiver)
    }

    /// The config of the real tip programs that the test genesis deploys.
    fn jito_tip_manager_config(
        merkle_root_upload_authority: Pubkey,
        vote_account: Pubkey,
    ) -> TipManagerConfig {
        TipManagerConfig {
            tip_payment_program_id: Pubkey::from(jito_tip_payment::id().to_bytes()),
            tip_distribution_program_id: Pubkey::from(jito_tip_distribution::id().to_bytes()),
            tip_distribution_account_config: TipDistributionAccountConfig {
                merkle_root_upload_authority,
                vote_account,
                commission_bps: 10,
            },
        }
    }

    /// A `TipManager` for the real tip programs that the test genesis deploys.
    fn jito_tip_manager(merkle_root_upload_authority: Pubkey, vote_account: Pubkey) -> TipManager {
        TipManager::new(jito_tip_manager_config(
            merkle_root_upload_authority,
            vote_account,
        ))
    }

    /// Waits briefly for the next recorded batch and returns its transaction count.
    fn recv_recorded_transaction_count(record_receiver: &RecordReceiver) -> Option<usize> {
        let record = record_receiver
            .inner()
            .recv_timeout(Duration::from_millis(1))
            .ok()?;
        record_receiver.on_received_record();
        Some(record.transactions.len())
    }

    /// Returns how many transactions are recorded within two seconds.
    fn recorded_tx_count_for_2s(record_receiver: &RecordReceiver) -> usize {
        let start = Instant::now();
        let mut tx_count = 0;
        while start.elapsed() < Duration::from_secs(2) {
            tx_count += recv_recorded_transaction_count(record_receiver).unwrap_or(0);
        }
        tx_count
    }

    struct TestFixture {
        genesis_config_info: GenesisConfigInfo,
        leader_keypair: Keypair,
    }

    fn create_genesis_config(mint_sol: u64) -> TestFixture {
        create_genesis_config_with_rent(
            mint_sol,
            Rent::default(),
            FeeRateGovernor {
                // Initialize with a non-zero fee
                lamports_per_signature: DEFAULT_TARGET_LAMPORTS_PER_SIGNATURE / 2,
                ..FeeRateGovernor::default()
            },
        )
    }

    fn create_genesis_config_with_rent(
        mint_sol: u64,
        rent: Rent,
        fee_rate_governor: FeeRateGovernor,
    ) -> TestFixture {
        let mint_keypair = Keypair::new();
        let leader_keypair = Keypair::new();
        let voting_keypair = Keypair::new();

        let mut genesis_config = create_genesis_config_with_leader_ex(
            mint_sol * LAMPORTS_PER_SOL,
            &mint_keypair.pubkey(),
            &leader_keypair.pubkey(),
            &voting_keypair.pubkey(),
            &Pubkey::new_unique(),
            None,
            rent.minimum_balance(VoteStateV4::size_of()) + (LAMPORTS_PER_SOL * 1_000_000),
            LAMPORTS_PER_SOL * 1_000_000,
            fee_rate_governor,
            rent.clone(),
            ClusterType::Development,
            &FeatureSet::all_enabled(),
            spl_programs(&rent),
        );
        genesis_config.ticks_per_slot *= 8;

        TestFixture {
            genesis_config_info: GenesisConfigInfo {
                genesis_config,
                mint_keypair,
                voting_keypair,
                validator_pubkey: leader_keypair.pubkey(),
            },
            leader_keypair,
        }
    }

    fn cost_model_output(
        results: Vec<CommitTransactionDetails>,
        throttled: u64,
    ) -> ProcessTransactionBatchOutput {
        ProcessTransactionBatchOutput {
            cost_model_throttled_transactions_count: throttled,
            cost_model_us: 0,
            execute_and_commit_transactions_output: ExecuteAndCommitTransactionsOutput {
                transaction_counts: LeaderProcessedTransactionCounts::default(),
                retryable_transaction_indexes: vec![],
                commit_transactions_result: Ok(results),
                execute_and_commit_timings: LeaderExecuteAndCommitTimings::default(),
                error_counters: TransactionErrorMetrics::default(),
            },
        }
    }

    /// The labels of a crank's steps, for assertion messages.
    fn step_labels(crank: &crate::tip_manager::Result<Vec<CrankStep>>) -> Vec<&'static str> {
        crank
            .as_ref()
            .map(|steps| steps.iter().map(|step| step.label).collect())
            .unwrap_or_default()
    }

    fn execute_tip_program_maintenance(
        bank: &Bank,
        leader_keypair: &Keypair,
        vote_account: Pubkey,
        block_builder_fee_info: &BlockBuilderFeeInfo,
    ) -> (bool, bool, crate::tip_manager::Result<Vec<CrankStep>>) {
        let tip_manager = jito_tip_manager(leader_keypair.pubkey(), vote_account);

        let init_txs = tip_manager.get_initialize_tip_programs_bundle(bank, leader_keypair);
        let batch = bank.prepare_sanitized_batch(&init_txs);
        let (results, _) = bank.load_execute_and_commit_transactions(
            &batch,
            ExecutionRecordingConfig::new_single_setting(true),
            &mut ExecuteTimings::default(),
            None,
        );
        drop(batch);

        let init_executed_ok = results.iter().all(|r| r.was_executed_successfully());
        assert!(init_executed_ok, "tip program init failed: {results:?}");
        let config_account_exists = bank
            .get_account(&tip_manager.tip_payment_config_pubkey())
            .is_some();
        let crank = tip_manager.get_crank_steps(bank, leader_keypair, block_builder_fee_info);

        (init_executed_ok, config_account_exists, crank)
    }

    #[test]
    fn test_alpenglow_buffering_with_stopped_ticks() {
        use {solana_clock::DEFAULT_TICKS_PER_SLOT, solana_poh::poh_recorder::SharedLeaderState};

        let (bank, bank_forks) = Bank::new_with_bank_forks_for_tests(&GenesisConfig::default());
        let migration_status = bank_forks.read().unwrap().migration_status();
        let shared_leader_state =
            SharedLeaderState::new(0, Some(24 * DEFAULT_TICKS_PER_SLOT), Some((24, 27)));
        let clock = SharedAlpenglowSlotClock::default();
        let mut decision_maker =
            DecisionMaker::new(shared_leader_state, migration_status.clone(), clock.clone());
        // Migration and clock observations arrive after the decision maker is created.
        migration_status.enable_alpenglow_for_tests();

        let mut storage = BundleStorage::with_capacity(1);
        insert_tx(&mut storage, &bank, &bank, &test_tx());
        let (consumer, _record_receiver) = new_consumer();
        let mut metrics = BundleStageLoopMetrics::default();
        let mut last_tip_update = None;
        let cluster_info = cluster_info_for(Arc::new(Keypair::new()));

        // Hold before and during our leader window, then drop after it ends.
        // PoH stays at tick zero throughout, far outside the PoH buffering window.
        for (slot, expected_bundles) in [(20, 1), (24, 1), (28, 0)] {
            clock.update(slot, Instant::now(), Duration::from_millis(200));
            BundleStage::process_buffered_bundles(
                &mut decision_maker,
                &consumer,
                &mut storage,
                &BundleAccountLocker::default(),
                &mut metrics,
                &mut last_tip_update,
                &mut None,
                &Arc::new(ArcSwap::from_pointee(BlockBuilderFeeInfo::default())),
                &TipManagers::new(vec![TipManagerConfig::default()]),
                &cluster_info,
                &ConsumeWorkerMetrics::new(),
            );
            assert_eq!(
                storage.unprocessed_bundles_len(),
                expected_bundles,
                "slot {slot}"
            );
        }
        assert_eq!(metrics.num_bundles_cleared.0, 1);
    }

    /// Until the block engine publishes its builder the fee info is `Default`; the crank waits
    /// for it and bundles are held, as upstream's `ErrorRetryable` did.
    #[test]
    fn test_missing_block_builder_fee_info_holds_bundles() {
        let bank = Arc::new(Bank::new_for_tests(&GenesisConfig::default()));
        let config = TipManagerConfig::default();
        let tip_manager = TipManager::new(config.clone());
        // Both tip programs are initialized, so only the crank needs block-builder info.
        for (config_pubkey, program_id) in [
            (
                tip_manager.tip_payment_config_pubkey(),
                config.tip_payment_program_id,
            ),
            (
                tip_manager.tip_distribution_config_pubkey(),
                config.tip_distribution_program_id,
            ),
        ] {
            bank.store_account(
                &config_pubkey,
                &AccountSharedData::new_with_data(1, vec![0; 8], &program_id),
            );
        }
        let (consumer, _record_receiver) = new_consumer();

        let outcome = BundleStage::handle_tip_programs(
            &bank,
            &BundleAccountLocker::default(),
            &consumer,
            &TipManagers::new(vec![config]),
            &cluster_info_for(Arc::new(Keypair::new())),
            &Arc::new(ArcSwap::from_pointee(BlockBuilderFeeInfo::default())),
            &ConsumeWorkerMetrics::new(),
        );

        assert_eq!(outcome.failures, 1);
        assert!(outcome.hold_bundles());
        assert!(!outcome.skip_bundles());
    }

    #[test]
    fn test_packet_filter_drops_are_counted_by_variant() {
        let mut metrics = BundleStageLoopMetrics::default();
        for (err, idx) in [
            (PacketHandlingError::Sanitization, 0),
            (PacketHandlingError::FilterKey, 1),
            (PacketHandlingError::FilterKey, 2),
        ] {
            metrics
                .increment_bundle_dropped_error(BundleStorageError::PacketFilterError((err, idx)));
        }
        assert_eq!(metrics.num_bundles_dropped.0, 3);
        assert_eq!(metrics.num_bundles_dropped_packet_filter_error.0, 3);
        assert_eq!(metrics.num_bundles_dropped_pf_sanitization.0, 1);
        assert_eq!(metrics.num_bundles_dropped_pf_filter_key.0, 2);
        assert_eq!(metrics.num_bundles_dropped_pf_lock_validation.0, 0);
        assert_eq!(metrics.num_bundles_dropped_pf_compute_budget.0, 0);
        assert_eq!(metrics.num_bundles_dropped_pf_alt_resolution.0, 0);
    }

    #[test]
    fn test_cost_model_reject_names_the_limit() {
        let mut metrics = BundleStageLoopMetrics::default();

        // Not throttled: nothing is recorded, whatever the commit results say.
        metrics.record_cost_model_reject(&cost_model_output(
            vec![CommitTransactionDetails::NotCommitted(
                TransactionError::WouldExceedMaxBlockCostLimit,
            )],
            0,
        ));
        assert_eq!(metrics.num_bundles_cost_model_block_limit.0, 0);

        // The offending transaction is named; the rest of the bundle is CommitCancelled.
        metrics.record_cost_model_reject(&cost_model_output(
            vec![
                CommitTransactionDetails::NotCommitted(TransactionError::CommitCancelled),
                CommitTransactionDetails::NotCommitted(
                    TransactionError::WouldExceedMaxAccountCostLimit,
                ),
                CommitTransactionDetails::NotCommitted(TransactionError::CommitCancelled),
            ],
            3,
        ));
        assert_eq!(metrics.num_bundles_cost_model_account_limit.0, 1);

        metrics.record_cost_model_reject(&cost_model_output(
            vec![CommitTransactionDetails::NotCommitted(
                TransactionError::WouldExceedMaxBlockCostLimit,
            )],
            1,
        ));
        assert_eq!(metrics.num_bundles_cost_model_block_limit.0, 1);

        metrics.record_cost_model_reject(&cost_model_output(
            vec![CommitTransactionDetails::NotCommitted(
                TransactionError::WouldExceedAccountDataBlockLimit,
            )],
            1,
        ));
        assert_eq!(metrics.num_bundles_cost_model_data_limit.0, 1);

        // Throttled with no named limit in the results: counted, not lost.
        metrics.record_cost_model_reject(&cost_model_output(
            vec![CommitTransactionDetails::NotCommitted(
                TransactionError::CommitCancelled,
            )],
            1,
        ));
        assert_eq!(metrics.num_bundles_cost_model_other.0, 1);
        assert_eq!(metrics.num_bundles_cost_model_block_limit.0, 1);
        assert_eq!(metrics.num_bundles_cost_model_account_limit.0, 1);
    }

    #[test]
    fn test_first_signature_reads_the_wire_bytes() {
        let tx = test_tx();
        let packet = BytesPacket::from_data(tx.clone()).unwrap();
        let bundle = VerifiedPacketBundle::new(PacketBatch::from(vec![packet]));
        assert_eq!(
            BundleStage::first_signature(&bundle),
            Some(tx.signatures[0])
        );

        let empty = VerifiedPacketBundle::new(PacketBatch::from(vec![]));
        assert_eq!(BundleStage::first_signature(&empty), None);
    }

    #[test]
    fn test_bam_handoff_clears_block_engine_bundles_before_connected() {
        let bank = Bank::new_for_tests(&GenesisConfig::default());
        let mut bundle_storage = BundleStorage::with_capacity(2);
        let bam_enabled = AtomicU8::new(BamConnectionState::Disconnected as u8);
        for _ in 0..2 {
            insert_tx(&mut bundle_storage, &bank, &bank, &test_tx());
        }
        let retryable_bundle = bundle_storage.pop_bundle(bank.slot()).unwrap();
        bundle_storage.retry_bundle(retryable_bundle);

        std::thread::scope(|scope| {
            let manager = scope.spawn(|| {
                bam_enabled.store(
                    BamConnectionState::DrainingBlockEngine as u8,
                    Ordering::Release,
                );
                let start = Instant::now();
                while bam_enabled.load(Ordering::Acquire)
                    != BamConnectionState::BlockEngineDrained as u8
                {
                    assert!(start.elapsed() < Duration::from_secs(1));
                    std::thread::yield_now();
                }
                bam_enabled.store(BamConnectionState::Connected as u8, Ordering::Release);
            });

            while bam_enabled.load(Ordering::Acquire)
                != BamConnectionState::DrainingBlockEngine as u8
            {
                std::thread::yield_now();
            }
            assert_eq!(bundle_storage.unprocessed_bundles_len(), 1);
            assert_eq!(bundle_storage.cost_model_buffered_bundles_len(), 1);
            let block_engine_processing = BundleStage::block_engine_processing_enabled(
                &bam_enabled,
                &mut bundle_storage,
                &mut BundleStageLoopMetrics::default(),
            );
            assert!(!block_engine_processing);

            // A stream response received during this iteration must also be discarded.
            insert_tx(&mut bundle_storage, &bank, &bank, &test_tx());
            bundle_storage.clear();
            manager.join().unwrap();
        });

        assert_eq!(bundle_storage.unprocessed_bundles_len(), 0);
        assert_eq!(bundle_storage.cost_model_buffered_bundles_len(), 0);
        assert_eq!(bundle_storage.num_packets_buffered(), 0);
        assert_eq!(
            bam_enabled.load(Ordering::Acquire),
            BamConnectionState::Connected as u8
        );
    }

    #[test]
    fn test_bundle_survives_same_slot_bank_replacement() {
        use solana_poh::poh_recorder::{LeaderState, SharedLeaderState};

        let TestFixture {
            genesis_config_info,
            ..
        } = create_genesis_config_with_rent(2, Rent::free(), FeeRateGovernor::new(0, 0));
        let mint = &genesis_config_info.mint_keypair;
        let (root, _bank_forks) =
            Bank::new_with_bank_forks_for_tests(&genesis_config_info.genesis_config);
        // Sad handover: the provisional bank builds on fork p1, its same-slot replacement on root.
        let new_bank = |parent: &Arc<Bank>, slot| {
            Arc::new(Bank::new_from_parent(
                parent.clone(),
                SlotLeader::new_unique(),
                slot,
            ))
        };
        let p1 = new_bank(&root, 1);
        p1.fill_bank_with_ticks_for_tests();
        let (b1, b2) = (new_bank(&p1, 2), new_bank(&root, 2));

        // A bundle valid only on p1's fork queues ahead of one valid on both.
        let (forked, recipient) = (Pubkey::new_unique(), Pubkey::new_unique());
        let mut storage = BundleStorage::with_capacity(2);
        for tx in [
            transfer(mint, &forked, 1, p1.last_blockhash()),
            transfer(mint, &recipient, 1, root.last_blockhash()),
        ] {
            insert_tx(&mut storage, &root, &b1, &tx);
        }

        let mut leader_state = SharedLeaderState::new(0, None, None);
        leader_state.store(Arc::new(LeaderState::new_with_atomic_batches_enabled(
            Some(b1),
            0,
            None,
            None,
            false,
        )));
        let mut decision_maker = DecisionMaker::new(
            leader_state.clone(),
            Arc::default(),
            SharedAlpenglowSlotClock::default(),
        );
        let (consumer, mut record_receiver) = new_consumer();
        record_receiver.restart(b2.bank_id());
        let cluster_info = cluster_info_for(Arc::new(Keypair::new()));
        // Free rent skips tip upkeep, so any starting marker works.
        let mut last_tip_update = <_ as Default>::default();
        let mut process = |storage: &mut BundleStorage| {
            BundleStage::process_buffered_bundles(
                &mut decision_maker,
                &consumer,
                storage,
                &BundleAccountLocker::default(),
                &mut BundleStageLoopMetrics::default(),
                &mut last_tip_update,
                &mut None,
                &Arc::new(ArcSwap::from_pointee(BlockBuilderFeeInfo::default())),
                &TipManagers::new(vec![TipManagerConfig::default()]),
                &cluster_info,
                &ConsumeWorkerMetrics::new(),
            )
        };

        // Provisional bank, then the replacement gap: hold without executing.
        process(&mut storage);
        leader_state.set_bank_replacement();
        process(&mut storage);
        assert_eq!(storage.unprocessed_bundles_len(), 2);

        // The replacement bank runs what queued during the provisional bank, except the bundle
        // valid only on the abandoned fork: it fails and is dropped, not retried.
        leader_state.store(Arc::new(LeaderState::new(Some(b2.clone()), 0, None, None)));
        process(&mut storage);
        assert_eq!(b2.get_balance(&forked), 0);
        assert_eq!(b2.get_balance(&recipient), 1);
        assert_eq!(storage.num_packets_buffered(), 0);
    }

    #[test]
    fn test_retryable_primary_crank_failure_holds_bundles() {
        let mut outcome = TipCrankOutcome::default();
        outcome.record_failure(true, true, &BundleExecutionError::ErrorRetryable);
        assert_eq!(outcome.failures, 1);
        assert!(outcome.hold_bundles());
        assert!(!outcome.skip_bundles());
    }

    #[test]
    fn test_primary_receiver_chain_broken_for_good_skips_bundles() {
        let mut outcome = TipCrankOutcome::default();
        // Our own program's receiver step failing for good (e.g. not deployed on this cluster).
        outcome.record_failure(true, true, &BundleExecutionError::ErrorNonRetryable);
        assert_eq!(outcome.failures, 1);
        assert!(!outcome.hold_bundles());
        assert!(outcome.skip_bundles());
    }

    #[test]
    fn test_default_block_builder_is_not_cranked() {
        assert!(!BundleStage::block_builder_known(
            &BlockBuilderFeeInfo::default()
        ));
        assert!(BundleStage::block_builder_known(&BlockBuilderFeeInfo {
            block_builder: Pubkey::new_unique(),
            block_builder_commission: 0,
        }));
    }

    #[test]
    fn test_crank_failures_that_cannot_succeed_this_slot_do_not_hold_bundles() {
        let mut outcome = TipCrankOutcome::default();
        // An upstream program we cannot crank, even transiently.
        outcome.record_failure(false, true, &BundleExecutionError::ErrorRetryable);
        // An upstream program whose receiver chain is broken for good.
        outcome.record_failure(false, true, &BundleExecutionError::ErrorNonRetryable);
        // Our own block builder rejected by the program: a fee-routing preference, nothing
        // downstream reads it, so the receiver set just before it is still ours.
        outcome.record_failure(true, false, &BundleExecutionError::ErrorNonRetryable);
        assert_eq!(outcome.failures, 3);
        assert!(!outcome.hold_bundles());
        assert!(!outcome.skip_bundles());
    }

    #[test_case::test_case(Rent::free(), false; "free_rent_drops_accounts")]
    #[test_case::test_case(Rent::default(), true; "default_rent_persists_accounts")]
    fn test_tip_program_accounts_with_zero_fees(rent: Rent, persists: bool) {
        // Local-cluster genesis uses Rent::free() + zero fees. Tip program init
        // then creates 0-lamport PDAs, which accounts-db drops, so crank fails
        // with AccountMissing. BundleStage skips init/crank in that environment.
        let TestFixture {
            genesis_config_info,
            leader_keypair,
        } = create_genesis_config_with_rent(2, rent, FeeRateGovernor::new(0, 0));
        let (bank, bank_forks) =
            Bank::new_with_bank_forks_for_tests(&genesis_config_info.genesis_config);
        let bank = Bank::new_from_parent(bank, SlotLeader::new_unique(), 1);
        bank_forks.write().unwrap().insert(bank);
        let bank = bank_forks.read().unwrap().working_bank();

        let (init_committed_ok, config_account_exists, crank) = execute_tip_program_maintenance(
            &bank,
            &leader_keypair,
            genesis_config_info.voting_keypair.pubkey(),
            &BlockBuilderFeeInfo {
                block_builder: leader_keypair.pubkey(),
                block_builder_commission: 0,
            },
        );

        assert!(init_committed_ok, "init transactions should commit");
        assert_eq!(
            config_account_exists, persists,
            "tip-payment config must persist only when genesis rent is non-zero"
        );
        if persists {
            assert!(
                crank.is_ok(),
                "crank should build after a persisted init: {:?}",
                step_labels(&crank)
            );
        } else {
            assert!(
                matches!(
                    crank,
                    Err(crate::tip_manager::TipManagerError::AccountMissing)
                ),
                "crank must fail after the config PDA is dropped: {:?}",
                step_labels(&crank)
            );
        }
    }

    #[test]
    fn test_opening_crank_is_one_transaction_with_split_fallback() {
        let TestFixture {
            genesis_config_info,
            leader_keypair,
        } = create_genesis_config_with_rent(2, Rent::default(), FeeRateGovernor::new(0, 0));
        let (bank, bank_forks) =
            Bank::new_with_bank_forks_for_tests(&genesis_config_info.genesis_config);
        let bank = Bank::new_from_parent(bank, SlotLeader::new_unique(), 1);
        bank_forks.write().unwrap().insert(bank);
        let bank = bank_forks.read().unwrap().working_bank();

        // Freshly initialised, with a block builder other than the initialiser: the
        // receiver and the block builder both need setting.
        let (_, _, crank) = execute_tip_program_maintenance(
            &bank,
            &leader_keypair,
            genesis_config_info.voting_keypair.pubkey(),
            &BlockBuilderFeeInfo {
                block_builder: Pubkey::new_unique(),
                block_builder_commission: 10,
            },
        );
        let steps = crank.unwrap();
        let labels: Vec<_> = steps.iter().map(|step| step.label).collect();
        assert_eq!(
            labels,
            [
                "init_tip_distribution_account",
                "change_tip_receiver_and_block_builder"
            ]
        );
        let merged = &steps[1];
        assert!(merged.blocking);
        assert_eq!(merged.txs.len(), 1);
        // Two instructions in one transaction: one execution, one PoH record.
        assert_eq!(merged.txs[0].message().instructions().len(), 2);
        let fallback: Vec<_> = merged
            .fallback
            .iter()
            .map(|step| (step.label, step.blocking, step.txs.len()))
            .collect();
        assert_eq!(
            fallback,
            [
                ("change_tip_receiver", true, 1),
                ("change_block_builder", false, 1)
            ]
        );
    }

    /// A running `BundleStage` at slot 1. Don't destructure it with `..`: the guards must stay alive.
    struct BundleStageFixture {
        genesis_config_info: GenesisConfigInfo,
        rent_exempt_minimum: u64,
        bank: Arc<Bank>,
        exit: Arc<AtomicBool>,
        record_receiver: RecordReceiver,
        bundle_sender: Sender<VerifiedPacketBundle>,
        bundle_stage: BundleStage,
        _poh_recorder: Arc<RwLock<PohRecorder>>,
        _ledger_path: TempDir,
    }

    fn start_bundle_stage() -> BundleStageFixture {
        agave_logger::setup();
        let TestFixture {
            genesis_config_info,
            leader_keypair,
        } = create_genesis_config(2);
        let (bank, bank_forks) =
            Bank::new_with_bank_forks_for_tests(&genesis_config_info.genesis_config);

        let bank = Bank::new_from_parent(bank, SlotLeader::new_unique(), 1);
        bank_forks.write().unwrap().insert(bank);

        let bank = bank_forks.read().unwrap().working_bank();
        assert_eq!(bank.slot(), 1);

        let ledger_path = get_tmp_ledger_path_auto_delete!();
        let blockstore = Arc::new(
            Blockstore::open(ledger_path.path())
                .expect("Expected to be able to open database ledger"),
        );

        // A recorder with `bank` installed as the working bank. Recorded batches stay in
        // `record_receiver`; `BlockCreationLoop` drains it in production.
        let leader_schedule_cache = Arc::new(LeaderScheduleCache::new_from_bank(&bank));
        let exit = Arc::new(AtomicBool::new(false));
        let (mut poh_recorder, _entry_receiver) = PohRecorder::new(
            bank.tick_height(),
            bank.last_blockhash(),
            bank.clone(),
            Some((4, 4)),
            bank.ticks_per_slot(),
            blockstore,
            &leader_schedule_cache,
            &PohConfig::default(),
            exit.clone(),
        );
        poh_recorder.set_bank_for_test(bank.clone());
        let poh_recorder = Arc::new(RwLock::new(poh_recorder));
        let (record_sender, mut record_receiver) = record_channels(false);
        record_receiver.restart(bank.bank_id());

        let (verified_bundle_sender, verified_bundle_receiver) = bounded(1024);
        let (replay_vote_sender, _replay_vote_receiver) = unbounded();
        let bundle_stage = BundleStage::new(
            &cluster_info_for(Arc::new(leader_keypair)),
            bank_forks,
            &poh_recorder,
            SharedAlpenglowSlotClock::default(),
            TransactionRecorder::new(record_sender),
            verified_bundle_receiver,
            None,
            replay_vote_sender,
            None,
            exit.clone(),
            TipManagers::new(vec![jito_tip_manager_config(
                Pubkey::new_unique(),
                genesis_config_info.voting_keypair.pubkey(),
            )]),
            BundleAccountLocker::default(),
            &Arc::new(ArcSwap::from_pointee(BlockBuilderFeeInfo {
                block_builder: genesis_config_info.validator_pubkey,
                block_builder_commission: 10,
            })),
            Arc::new(AtomicU8::new(BamConnectionState::Disconnected as u8)),
            Some(Arc::new(PrioritizationFeeCache::new(0u64))),
            HashSet::default(),
        );

        BundleStageFixture {
            rent_exempt_minimum: genesis_config_info.genesis_config.rent.minimum_balance(0),
            genesis_config_info,
            bank,
            exit,
            record_receiver,
            bundle_sender: verified_bundle_sender,
            bundle_stage,
            _poh_recorder: poh_recorder,
            _ledger_path: ledger_path,
        }
    }

    #[test]
    fn test_tip_upkeep_runs_on_same_slot_replacement_bank() {
        let TestFixture {
            genesis_config_info,
            leader_keypair,
        } = create_genesis_config(2);
        let (root, bank_forks) =
            Bank::new_with_bank_forks_for_tests(&genesis_config_info.genesis_config);
        let tip_manager = jito_tip_manager(
            Pubkey::new_unique(),
            genesis_config_info.voting_keypair.pubkey(),
        );
        let tip_managers = TipManagers::new(vec![jito_tip_manager_config(
            Pubkey::new_unique(),
            genesis_config_info.voting_keypair.pubkey(),
        )]);
        let block_builder_fee_info = Arc::new(ArcSwap::from_pointee(BlockBuilderFeeInfo {
            block_builder: leader_keypair.pubkey(),
            block_builder_commission: 10,
        }));
        let cluster_info = cluster_info_for(Arc::new(leader_keypair));
        let (consumer, mut record_receiver) = new_consumer();

        // A bank, then its same-slot replacement: each needs its own tip upkeep.
        let mut last_tip_update = None;
        for which in ["first", "replacement"] {
            let bank = Bank::new_from_parent(root.clone(), SlotLeader::new_unique(), 1);
            bank_forks.write().unwrap().insert(bank);
            let bank = bank_forks.read().unwrap().working_bank();
            record_receiver.restart(bank.bank_id());
            BundleStage::consume_bundles(
                &bank,
                &mut BundleStorage::with_capacity(1),
                &BundleAccountLocker::default(),
                &consumer,
                &mut BundleStageLoopMetrics::default(),
                &mut last_tip_update,
                &mut None,
                &block_builder_fee_info,
                &tip_managers,
                &cluster_info,
                &ConsumeWorkerMetrics::new(),
            );
            assert!(
                bank.get_account(&tip_manager.tip_payment_config_pubkey())
                    .is_some(),
                "no tip upkeep on the {which} bank"
            );
            record_receiver.shutdown();
            for _ in record_receiver.drain_after_shutdown() {}
            // Abandon the bank as the block creation loop does, which also clears its signatures.
            bank_forks.write().unwrap().clear_bank(1, false);
        }
    }

    /// A non-retryable failure of our own receiver chain must not let bundles run against the
    /// stale tip config. The chain breaks at the tip distribution account: the configured vote
    /// account is not one, so the program rejects the initialize and the receiver never moves.
    /// (A rejected block builder alone does not qualify: the receiver step before it lands and
    /// the receiver is ours.)
    #[test]
    fn test_bundles_skipped_while_tip_crank_fails() {
        let TestFixture {
            genesis_config_info,
            leader_keypair,
        } = create_genesis_config(2);
        let (root, bank_forks) =
            Bank::new_with_bank_forks_for_tests(&genesis_config_info.genesis_config);
        let not_a_vote_account = Pubkey::new_unique();
        let tip_manager = jito_tip_manager(Pubkey::new_unique(), not_a_vote_account);
        let tip_managers = TipManagers::new(vec![jito_tip_manager_config(
            Pubkey::new_unique(),
            not_a_vote_account,
        )]);
        let block_builder_fee_info = Arc::new(ArcSwap::from_pointee(BlockBuilderFeeInfo {
            block_builder: leader_keypair.pubkey(),
            block_builder_commission: 10,
        }));
        let leader_pubkey = leader_keypair.pubkey();
        let cluster_info = Arc::new(ClusterInfo::new(
            ContactInfo::new_localhost(&leader_pubkey, timestamp()),
            Arc::new(leader_keypair.insecure_clone()),
            SocketAddrSpace::Unspecified,
        ));
        let (record_sender, mut record_receiver) = record_channels(false);
        let (replay_vote_sender, _replay_vote_receiver) = unbounded();
        let consumer = Consumer::new(
            Committer::new(None, replay_vote_sender, None),
            TransactionRecorder::new(record_sender),
            None,
        );

        let bank = Bank::new_from_parent(root.clone(), SlotLeader::new_unique(), 1);
        bank_forks.write().unwrap().insert(bank);
        let bank = bank_forks.read().unwrap().working_bank();
        record_receiver.restart(bank.bank_id());

        // Rent must be non-zero, otherwise `handle_tip_programs` takes the free-rent early return
        // and never attempts a crank, which would make this test pass for the wrong reason.
        assert_ne!(bank.rent_collector().rent.minimum_balance(0), 0);

        // The identity stays funded: init must land so there is a config to go stale.
        assert_ne!(bank.get_balance(&leader_pubkey), 0);

        let mut bundle_storage = BundleStorage::with_capacity(16);
        let recipient = Pubkey::new_unique();
        let rent_exempt_minimum = bank.rent_collector().rent.minimum_balance(0);
        bundle_storage
            .insert_bundle(
                VerifiedPacketBundle::new(PacketBatch::from(vec![
                    BytesPacket::from_data(transfer(
                        &genesis_config_info.mint_keypair,
                        &recipient,
                        rent_exempt_minimum,
                        bank.last_blockhash(),
                    ))
                    .unwrap(),
                ])),
                &root,
                &bank,
                &HashSet::default(),
            )
            .unwrap();

        // Two polls against the same bank. The second is the one that matters: the first call
        // records the failure, and the bug lets the second one through.
        let mut last_tip_update = None;
        let mut tip_upkeep_failed_bank_id = None;
        for _poll in 0..2 {
            BundleStage::consume_bundles(
                &bank,
                &mut bundle_storage,
                &BundleAccountLocker::default(),
                &consumer,
                &mut BundleStageLoopMetrics::default(),
                &mut last_tip_update,
                &mut tip_upkeep_failed_bank_id,
                &block_builder_fee_info,
                &tip_managers,
                &cluster_info,
                &ConsumeWorkerMetrics::new(),
            );
            assert_eq!(bank.get_balance(&recipient), 0);
        }
        // The retryable arm also holds bundles: check that the non-retryable arm ran.
        assert_eq!(tip_upkeep_failed_bank_id, Some(bank.bank_id()));
        assert_eq!(bundle_storage.unprocessed_bundles_len(), 1);

        // Init landed, so the config exists. Its receiver is stale: the TDA it would point at
        // was never created, so the receiver step behind it never ran.
        let config_account = bank
            .get_account(&tip_manager.tip_payment_config_pubkey())
            .expect("init should have written the tip payment config");
        let tip_payment_config = JitoTipPaymentConfig::from_account_shared_data(
            &config_account,
            &tip_manager.tip_payment_program_id(),
        )
        .unwrap();

        assert_eq!(tip_payment_config.tip_receiver(), leader_pubkey);
        assert_eq!(tip_payment_config.block_builder(), leader_pubkey);
        assert_eq!(tip_payment_config.block_builder_commission_pct(), 0);

        record_receiver.shutdown();
        for _ in record_receiver.drain_after_shutdown() {}
        bank_forks.write().unwrap().clear_bank(1, false);
    }

    #[test]
    fn test_tip_programs_initialized_with_no_bundles() {
        let fixture = start_bundle_stage();

        // initialize tip distribution config
        // initialize tip payment config
        // initialize tip distribution account
        // change tip receiver + change block builder, in one transaction
        const NUM_TXS_EXPECTED: usize = 4;
        let tx_count = recorded_tx_count_for_2s(&fixture.record_receiver);
        assert_eq!(tx_count, NUM_TXS_EXPECTED);

        let tip_payment_config_account = fixture
            .bank
            .get_account(&JitoTipPaymentConfig::find_program_address(&jito_tip_payment::id()).0)
            .unwrap();
        let tip_distribution_config_account = fixture
            .bank
            .get_account(
                &JitoTipPaymentConfig::find_program_address(&jito_tip_distribution::id()).0,
            )
            .unwrap();

        let tip_payment_config = JitoTipPaymentConfig::from_account_shared_data(
            &tip_payment_config_account,
            &jito_tip_payment::id(),
        )
        .unwrap();
        assert_eq!(
            tip_distribution_config_account.owner(),
            &jito_tip_distribution::id()
        );
        let (discriminator, tip_distribution_config) =
            tip_distribution_config_account.data().split_at(8);
        // Both programs' `Config` accounts use Anchor's `Config` discriminator.
        assert_eq!(discriminator, JitoTipPaymentConfig::DISCRIMINATOR);
        let (authority, expired_funds_account, num_epochs_valid, max_validator_commission_bps, _) =
            <(Pubkey, Pubkey, u64, u16, u8)>::try_from_slice(&tip_distribution_config[..75])
                .unwrap();

        assert_eq!(
            tip_payment_config.tip_receiver(),
            Pubkey::find_program_address(
                &[
                    b"TIP_DISTRIBUTION_ACCOUNT",
                    fixture.genesis_config_info.voting_keypair.pubkey().as_ref(),
                    &fixture.bank.epoch().to_le_bytes(),
                ],
                &jito_tip_distribution::id(),
            )
            .0
        );
        assert_eq!(
            tip_payment_config.block_builder(),
            fixture.genesis_config_info.validator_pubkey
        );
        assert_eq!(tip_payment_config.block_builder_commission_pct(), 10);

        assert_eq!(authority, fixture.genesis_config_info.validator_pubkey);
        assert_eq!(
            expired_funds_account,
            fixture.genesis_config_info.validator_pubkey
        );
        assert_eq!(num_epochs_valid, 10);
        assert_eq!(max_validator_commission_bps, 10000);

        drop(fixture.bundle_sender);
        fixture.exit.store(true, Ordering::Relaxed);
        fixture.bundle_stage.join().unwrap();
    }

    #[test]
    fn test_process_bad_bundle() {
        let fixture = start_bundle_stage();

        // An unfunded payer on an unknown blockhash: the bundle must be dropped, not recorded.
        let verified_bundle = VerifiedPacketBundle::new(PacketBatch::from(vec![
            BytesPacket::from_data(test_tx()).unwrap(),
        ]));
        fixture.bundle_sender.send(verified_bundle).unwrap();

        let start = Instant::now();
        const MAX_EXPECTED_TXS: usize = 4; // 4 initial for tips
        let mut tx_count = 0;
        while start.elapsed() < Duration::from_secs(2) {
            if let Some(num_transactions) =
                recv_recorded_transaction_count(&fixture.record_receiver)
            {
                tx_count += num_transactions;
                assert!(tx_count <= MAX_EXPECTED_TXS, "tx_count: {tx_count}");
            }
        }

        fixture.exit.store(true, Ordering::Relaxed);
        fixture.bundle_stage.join().unwrap();
        drop(fixture.bundle_sender);
    }

    #[test]
    fn test_process_sequential_bundles() {
        let fixture = start_bundle_stage();

        let kp1 = Keypair::new();
        let kp2 = Keypair::new();

        // mint seeds kp1 which transfers to kp2
        let verified_bundle = VerifiedPacketBundle::new(PacketBatch::from(vec![
            BytesPacket::from_data(transfer(
                &fixture.genesis_config_info.mint_keypair,
                &kp1.pubkey(),
                (fixture.rent_exempt_minimum * 2) + 5_000,
                fixture.bank.last_blockhash(),
            ))
            .unwrap(),
            BytesPacket::from_data(transfer(
                &kp1,
                &kp2.pubkey(),
                fixture.rent_exempt_minimum,
                fixture.bank.last_blockhash(),
            ))
            .unwrap(),
        ]));
        fixture.bundle_sender.send(verified_bundle).unwrap();

        let start = Instant::now();
        const PROCESSING_TIMEOUT: Duration = Duration::from_secs(10);
        const MAX_EXPECTED_TXS: usize = 6; // 4 initial for tips + 2 transfers
        let expected_balance = fixture.rent_exempt_minimum;
        let mut tx_count = 0;
        while (tx_count < MAX_EXPECTED_TXS
            || fixture.bank.get_balance(&kp2.pubkey()) != expected_balance)
            && start.elapsed() < PROCESSING_TIMEOUT
        {
            if let Some(num_transactions) =
                recv_recorded_transaction_count(&fixture.record_receiver)
            {
                tx_count += num_transactions;
                assert!(tx_count <= MAX_EXPECTED_TXS, "tx_count: {tx_count}");
            }
        }

        let balance = fixture.bank.get_balance(&kp1.pubkey());
        assert_eq!(balance, expected_balance);
        let balance = fixture.bank.get_balance(&kp2.pubkey());
        assert_eq!(balance, expected_balance);

        fixture.exit.store(true, Ordering::Relaxed);
        fixture.bundle_stage.join().unwrap();
        drop(fixture.bundle_sender);
    }

    #[test]
    fn test_partial_revert_bundle() {
        let fixture = start_bundle_stage();

        let kp1 = Keypair::new();
        let kp2 = Keypair::new();

        // mint seeds kp1 which transfers to kp2
        let verified_bundle = VerifiedPacketBundle::new(PacketBatch::from(vec![
            BytesPacket::from_data(transfer(
                &fixture.genesis_config_info.mint_keypair,
                &kp1.pubkey(),
                (fixture.rent_exempt_minimum * 2) + 5_000,
                fixture.bank.last_blockhash(),
            ))
            .unwrap(),
            BytesPacket::from_data(transfer(
                &kp1,
                &kp2.pubkey(),
                fixture.rent_exempt_minimum,
                fixture.bank.last_blockhash(),
            ))
            .unwrap(),
            BytesPacket::from_data(transfer(
                &Keypair::new(), // no funds
                &kp1.pubkey(),
                fixture.rent_exempt_minimum,
                fixture.bank.last_blockhash(),
            ))
            .unwrap(),
        ]));

        fixture.bundle_sender.send(verified_bundle).unwrap();

        const MAX_EXPECTED_TXS: usize = 4; // 4 initial for tips
        let tx_count = recorded_tx_count_for_2s(&fixture.record_receiver);
        assert!(tx_count <= MAX_EXPECTED_TXS, "tx_count: {tx_count}");

        fixture.exit.store(true, Ordering::Relaxed);
        fixture.bundle_stage.join().unwrap();
        drop(fixture.bundle_sender);
    }

    #[test]
    fn test_already_processed_tx_drops_bundle() {
        let fixture = start_bundle_stage();

        let kp = Keypair::new();
        let tx = transfer(
            &fixture.genesis_config_info.mint_keypair,
            &kp.pubkey(),
            fixture.rent_exempt_minimum * 10,
            fixture.bank.last_blockhash(),
        );

        let verified_bundle = VerifiedPacketBundle::new(PacketBatch::from(vec![
            BytesPacket::from_data(tx.clone()).unwrap(),
        ]));

        fixture.bundle_sender.send(verified_bundle).unwrap();

        const MAX_EXPECTED_TXS: usize = 5; // 4 initial for tips
        let tx_count = recorded_tx_count_for_2s(&fixture.record_receiver);
        assert!(tx_count <= MAX_EXPECTED_TXS, "tx_count: {tx_count}");

        assert_eq!(
            fixture.bank.get_balance(&kp.pubkey()),
            (fixture.rent_exempt_minimum * 10)
        );

        // stick it second in a valid bundle
        let verified_bundle = VerifiedPacketBundle::new(PacketBatch::from(vec![
            BytesPacket::from_data(transfer(
                &fixture.genesis_config_info.mint_keypair,
                &kp.pubkey(),
                fixture.rent_exempt_minimum,
                fixture.bank.last_blockhash(),
            ))
            .unwrap(),
            BytesPacket::from_data(tx).unwrap(),
        ]));
        fixture.bundle_sender.send(verified_bundle).unwrap();

        let tx_count = recorded_tx_count_for_2s(&fixture.record_receiver);
        assert_eq!(tx_count, 0, "tx_count: {tx_count}");

        assert_eq!(
            fixture.bank.get_balance(&kp.pubkey()),
            fixture.rent_exempt_minimum * 10
        );

        fixture.exit.store(true, Ordering::Relaxed);
        fixture.bundle_stage.join().unwrap();
        drop(fixture.bundle_sender);
    }
    #[test]
    fn test_bundle_retry_duration_scales_with_the_slot() {
        let bank_with_slot = |slot: Duration| {
            let mut genesis_config = GenesisConfig::default();
            genesis_config.ticks_per_slot = 64;
            genesis_config.poh_config.target_tick_duration = slot / 64;
            Bank::new_for_tests(&genesis_config)
        };
        assert_eq!(
            bundle_retry_duration(&bank_with_slot(Duration::from_millis(200))),
            Duration::from_micros(12_500)
        );
        assert_eq!(
            bundle_retry_duration(&bank_with_slot(Duration::from_millis(400))),
            Duration::from_millis(25)
        );
        // Never longer than upstream's fixed budget, however long the slot.
        assert_eq!(
            bundle_retry_duration(&bank_with_slot(Duration::from_millis(3_200))),
            MAX_BUNDLE_RETRY_DURATION
        );
    }
    #[test]
    fn test_recv_timeout_follows_the_leader_phase() {
        // Leader with work: no waiting at all.
        assert_eq!(LeaderPhase::Leader.recv_timeout(true), Duration::ZERO);
        // Leader with nothing buffered, or holding for an imminent window: a short poll, so
        // a new bank is cranked and buffered bundles run within it.
        assert_eq!(LeaderPhase::Leader.recv_timeout(false), LEADER_POLL_PERIOD);
        assert_eq!(LeaderPhase::Hold.recv_timeout(true), LEADER_POLL_PERIOD);
        assert_eq!(LeaderPhase::Hold.recv_timeout(false), LEADER_POLL_PERIOD);
        // Holding for a window further away never spins, whatever is buffered.
        assert_eq!(
            LeaderPhase::ForwardAndHold.recv_timeout(true),
            HOLD_POLL_PERIOD
        );
        assert!(LeaderPhase::ForwardAndHold.recv_timeout(true) > Duration::ZERO);
        // Nothing in sight: the slow poll.
        assert_eq!(
            LeaderPhase::Forward.recv_timeout(false),
            SLOT_BOUNDARY_CHECK_PERIOD
        );
    }

    /// CPU time (user+system) of the thread named `name` in this process, from procfs.
    #[cfg(target_os = "linux")]
    fn thread_cpu_time(name: &str) -> Option<Duration> {
        for task in std::fs::read_dir("/proc/self/task").ok()? {
            let task = task.ok()?.path();
            if std::fs::read_to_string(task.join("comm")).ok()?.trim() != name {
                continue;
            }
            let stat = std::fs::read_to_string(task.join("stat")).ok()?;
            // Fields after the parenthesised comm: state is field 3, utime 14, stime 15.
            let rest = &stat[stat.rfind(')')? + 2..];
            let fields: Vec<&str> = rest.split_whitespace().collect();
            let ticks: u64 = fields[11].parse::<u64>().ok()? + fields[12].parse::<u64>().ok()?;
            return Some(Duration::from_millis(ticks * 10));
        }
        None
    }

    /// Holding bundles for an imminent window must not spin: with the upstream zero
    /// timeout the thread used 1.97s of CPU per 2s of wall time here; with the 500us poll
    /// it uses 60ms.
    #[test]
    #[cfg(target_os = "linux")]
    fn test_holding_bundles_does_not_spin() {
        let (bank, bank_forks) = Bank::new_with_bank_forks_for_tests(&GenesisConfig::default());
        let migration_status = bank_forks.read().unwrap().migration_status();
        let shared_leader_state = solana_poh::poh_recorder::SharedLeaderState::new(
            0,
            Some(24 * solana_clock::DEFAULT_TICKS_PER_SLOT),
            Some((24, 27)),
        );
        let clock = SharedAlpenglowSlotClock::default();
        let decision_maker =
            DecisionMaker::new(shared_leader_state, migration_status.clone(), clock.clone());
        migration_status.enable_alpenglow_for_tests();
        clock.update(23, Instant::now(), Duration::from_secs(3600));
        let (consumer, _record_receiver) = new_consumer();
        let cluster_info = cluster_info_for(Arc::new(Keypair::new()));
        let (sender, receiver) = bounded(16);
        sender
            .send(VerifiedPacketBundle::new(PacketBatch::from(vec![
                BytesPacket::from_data(test_tx()).unwrap(),
            ])))
            .unwrap();
        let exit = Arc::new(AtomicBool::new(false));
        let sharable_banks = bank_forks.read().unwrap().sharable_banks();
        let thread = {
            let exit = exit.clone();
            Builder::new()
                .name("adhocHold".to_string())
                .spawn(move || {
                    BundleStage::process_loop(
                        sharable_banks,
                        receiver,
                        decision_maker,
                        consumer,
                        exit,
                        HashSet::default(),
                        BundleAccountLocker::default(),
                        TipManagers::new(vec![TipManagerConfig::default()]),
                        Arc::new(ArcSwap::from_pointee(BlockBuilderFeeInfo::default())),
                        Arc::new(AtomicU8::new(BamConnectionState::Disconnected as u8)),
                        cluster_info,
                    )
                })
                .unwrap()
        };
        std::thread::sleep(Duration::from_secs(2));
        let cpu = thread_cpu_time("adhocHold").unwrap();
        exit.store(true, Ordering::Relaxed);
        thread.join().unwrap();
        drop(bank);
        eprintln!("hold cpu over 2s wall: {cpu:?}");
        assert!(cpu < Duration::from_millis(500), "cpu {cpu:?}");
    }
}
