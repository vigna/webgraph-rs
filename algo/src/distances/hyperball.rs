/*
 * SPDX-FileCopyrightText: 2024 Matteo Dell'Acqua
 * SPDX-FileCopyrightText: 2025 Sebastiano Vigna
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

//! Computes an approximation of the neighborhood function, of the size of the
//! reachable sets, and of (discounted) positive geometric centralities of a
//! graph using HyperBall.
//!
//! HyperBall is an algorithm computing by dynamic programming an approximation
//! of the sizes of the balls of growing radius around the nodes of a graph.
//! Starting from these data, it can approximate the _neighborhood function_ of
//! a graph (i.e., the function returning for each _t_ the number of pairs of
//! nodes at distance at most _t_), the number of nodes reachable from each
//! node, Bavelas's closeness centrality, Lin's index, and _harmonic centrality_
//! (studied by Paolo Boldi and Sebastiano Vigna in "[Axioms for
//! Centrality]", _Internet Math._, 10(3-4):222–262, 2014). HyperBall can also
//! compute _discounted centralities_, in which the _discount_ assigned to a
//! node is some specified function of its distance. All centralities are
//! computed in their _positive_ version (i.e., using distance _from_ the
//! source: see below how to compute the more usual, and useful, _negative_
//! version).
//!
//! HyperBall has been described by Paolo Boldi and Sebastiano Vigna in
//! "[In-Core Computation of Geometric Centralities with HyperBall: A Hundred
//! Billion Nodes and Beyond][HyperBall paper]", _Proc. of 2013 IEEE 13th
//! International Conference on Data Mining Workshops (ICDMW 2013)_, IEEE, 2013,
//! and it is a generalization of the method described in "[HyperANF:
//! Approximating the Neighborhood Function of Very Large Graphs on a
//! Budget][HyperANF paper]", by Paolo Boldi, Marco Rosa, and Sebastiano Vigna,
//! _Proceedings of the 20th international conference on World Wide Web_, pages
//! 625–634, ACM, 2011.
//!
//! Incidentally, HyperBall (actually, HyperANF) has been used to show that
//! Facebook has just [four degrees of separation].
//!
//! # Algorithm
//!
//! At step _t_, for each node we (approximately) keep track (using
//! [HyperLogLog counters]) of the set of nodes at distance at most _t_. At
//! each iteration, the sets associated with the successors of each node are
//! merged, thus obtaining the new sets. A crucial component in making this
//! process efficient and scalable is the usage of broadword programming to
//! implement the merge phase, which requires maximizing in parallel the list of
//! registers associated with each successor.
//!
//! Using the approximate sets, for each _t_ we estimate the number of pairs of
//! nodes (_x_, _y_) such that the distance from _x_ to _y_ is at most _t_.
//! Since during the computation we are also in possession of the number of
//! nodes at distance _t_ − 1, we can also perform computations using the
//! number of nodes at distance _exactly_ _t_ (e.g., centralities).
//!
//! # Systolic Computation
//!
//! If you additionally pass the _transpose_ of your graph, when three quarters
//! of the nodes stop changing their value HyperBall will switch to a _systolic_
//! computation: using the transpose, when a node changes it will signal back to
//! its predecessors that at the next iteration they could change. At the next
//! scan, only the successors of signalled nodes will be scanned: a chunk of
//! consecutive nodes is still decoded sequentially if at least a quarter of
//! its nodes have been signalled, and otherwise the signalled nodes are
//! accessed randomly. In particular,
//! when a very small number of nodes is modified by an iteration, HyperBall
//! will switch to a systolic _local_ mode, in which all information about
//! modified nodes is kept in (traditional) dictionaries, rather than being
//! represented as arrays of booleans. This strategy makes the last phases of
//! the computation orders of magnitude faster, and makes in practice the
//! running time of HyperBall proportional to the theoretical bound
//! _O_(_m_ log _n_), where _n_ is the number of nodes and _m_ is the number of
//! arcs of the graph. Note that graphs with a large diameter require a
//! correspondingly large number of iterations, and these iterations will have
//! to pass over all nodes if you do not provide the transpose.
//!
//! # Stopping Criterion
//!
//! Deciding when to stop iterating is a rather delicate issue. The only safe
//! way is to iterate until no counter is modified, and systolic (local)
//! computation makes this goal easily attainable. However, in some cases one
//! can assume that the graph is not pathological, and stop when the relative
//! increment of the number of pairs goes below some threshold.
//!
//! # Computing Centralities
//!
//! Note that usually one is interested in the _negative_ version of a
//! centrality measure, that is, the version that depends on the _incoming_
//! arcs. HyperBall can compute only _positive_ centralities: if you are
//! interested (as it usually happens) in the negative version, you must pass to
//! HyperBall the _transpose_ of the graph (and if you want to run in systolic
//! mode, the original graph, which is the transpose of the transpose). Note
//! that the neighborhood function of the transpose is identical to the
//! neighborhood function of the original graph, so the exchange does not alter
//! its computation.
//!
//! # Node Weights
//!
//! HyperBall can manage to a certain extent a notion of _node weight_ in its
//! computation of centralities. Weights must be nonnegative integers, and the
//! initialization phase requires adding an element to a counter for each unit of
//! overall weight, as weights are simulated by loading the counter of a node
//! with multiple elements. Combining this feature with discounts, one can
//! compute _discounted-gain centralities_ as defined in the [HyperBall paper].
//!
//! # Performance
//!
//! Most of the memory goes into storing HyperLogLog registers. By tuning the
//! number of registers per counter, you can modify the memory allocated for
//! them. Note that you can only choose a number of registers per counter that
//! is a power of two, so your latitude in adjusting the memory used for
//! registers is somewhat limited.
//!
//! By default, two full arrays of counters are kept in RAM (the "ping-pong"
//! pattern). If memory is tight, you can use the _external_ mode (see
//! [`HyperBallBuilder::with_hyper_log_log_external`] and
//! [`HyperBallBuilder::with_hyper_log_log8_external`]), which keeps only one
//! array in RAM and writes modified counters to a memory-mapped temporary
//! file during each iteration. After the iteration, the modified counters are
//! scattered back into the in-memory array. This halves the counter memory
//! at the cost of additional I/O after each iteration. In practice, after the
//! first few iterations only a small fraction of counters change, so the
//! overhead is modest.
//!
//! If there are several available cores, the iterations will be _decomposed_
//! into relatively small tasks (small blocks of nodes) and each task will be
//! assigned to the first available core. Since all tasks are completely
//! independent, this behavior ensures a very high degree of parallelism. Be
//! careful, however, because this feature requires a graph with a reasonably
//! fast random access (e.g., in the case of short reference chains in a
//! [`BvGraph`] and a good choice of the granularity.
//!
//! [`BvGraph`]: webgraph::prelude::BvGraph
//!
//! [Axioms for Centrality]: <http://vigna.di.unimi.it/papers.php#BoVAC>
//! [HyperBall paper]: <http://vigna.di.unimi.it/papers.php#BoVHB>
//! [HyperANF paper]: <http://vigna.di.unimi.it/papers.php#BoRoVHANF>
//! [four degrees of separation]: <http://vigna.di.unimi.it/papers.php#BBRFDS>
//! [HyperLogLog counters]: <https://docs.rs/card-est-array/latest/card_est_array/impls/struct.HyperLogLog.html>

use anyhow::{Context, Result, bail, ensure};
use card_est_array::impls::{
    HyperLogLog, HyperLogLog8, HyperLogLog8Builder, HyperLogLogBuilder, SliceEstimatorArray,
    SyncSliceEstimatorArray,
};
use card_est_array::traits::{
    AsSyncArray, EstimationLogic, EstimatorArray, EstimatorArrayMut, EstimatorMut,
    MergeEstimationLogic, SliceEstimationLogic, SyncEstimatorArray, Word,
};
use crossbeam_utils::CachePadded;
use dsi_progress_logger::{ConcurrentProgressLog, ProgressLog};
use kahan::KahanSum;
use lender::prelude::*;
use rayon::prelude::*;
use std::cell::UnsafeCell;
use std::hash::{BuildHasher, Hasher};
use std::sync::{Mutex, atomic::*};
use sux::traits::AtomicBitVecOps;
use sux::{
    bits::{AtomicBitVec, BitVec},
    traits::Succ,
};
use sync_cell_slice::{SyncCell, SyncSlice};
use webgraph::traits::{RandomAccessGraph, SequentialLabeling};
use webgraph::utils::Granularity;
use xxhash_rust::xxh3::xxh3_64_with_seed;

use crate::utils::{assert_transpose, check_transpose};

/// Default node granularity for HyperBall parallel tasks.
pub const DEFAULT_GRANULARITY: usize = 16 * 1024;

/// Batch size, in checklist entries, that each thread claims from the
/// local-mode cursor on every [`fetch_add`]. Scales with the number of threads
/// to amortize atomic contention, with a floor so single-threaded or low-thread
/// configurations still get a useful batch.
///
/// [`fetch_add`]: std::sync::atomic::AtomicUsize::fetch_add
const LOCAL_BATCH_PER_THREAD: usize = 64;
const LOCAL_BATCH_MIN: usize = 256;

/// In systolic, non-local iterations a chunk of nodes is scanned sequentially
/// if at least one node out of this number must be checked; otherwise, the
/// nodes to check are accessed randomly.
///
/// Sequential decoding is much faster than random access, but it decodes
/// every node of the chunk.
const SEQ_SCAN_INV_FRAC: usize = 4;

/// Returns the number of ones in a range of positions of an atomic bit
/// vector, reading the backing words with a relaxed atomic load.
fn count_ones_in(bits: &AtomicBitVec, range: std::ops::Range<usize>) -> usize {
    const BITS: usize = usize::BITS as usize;
    if range.is_empty() {
        return 0;
    }
    let words: &[AtomicUsize] = bits.as_ref();
    let (first, last) = (range.start / BITS, (range.end - 1) / BITS);
    let first_mask = usize::MAX << (range.start % BITS);
    let last_mask = usize::MAX >> (BITS - 1 - (range.end - 1) % BITS);
    let ones = |word: usize, mask: usize| {
        (words[word].load(Ordering::Relaxed) & mask).count_ones() as usize
    };
    if first == last {
        ones(first, first_mask & last_mask)
    } else {
        ones(first, first_mask)
            + (first + 1..last)
                .map(|word| ones(word, usize::MAX))
                .sum::<usize>()
            + ones(last, last_mask)
    }
}

/// Merges sorted, deduplicated slices into `dst`, deduplicating on the fly.
fn kmerge_dedup(buffers: &[&[usize]], dst: &mut Vec<usize>) {
    let mut heap = dary_heap::QuaternaryHeap::with_capacity(buffers.len());
    for (i, buf) in buffers.iter().enumerate() {
        if let Some(&first) = buf.first() {
            heap.push(std::cmp::Reverse((first, i, 0usize)));
        }
    }
    while let Some(mut top) = heap.peek_mut() {
        let (val, i, pos) = top.0;
        if dst.last() != Some(&val) {
            dst.push(val);
        }
        let next = pos + 1;
        if next < buffers[i].len() {
            *top = std::cmp::Reverse((buffers[i][next], i, next));
        } else {
            dary_heap::PeekMut::pop(top);
        }
    }
}

/// Write-only view of an [`OutputStore`], used during parallel iterations.
///
/// # Safety
///
/// Implementations must ensure that concurrent calls to [`set`] with distinct
/// indices do not cause data races.
///
/// [`set`]: Self::set
pub unsafe trait SyncOutputStore<L: EstimationLogic + ?Sized>: Sync {
    /// When `true`, only modified nodes need to be written (the store
    /// starts clean each iteration). When `false`, nodes modified in the
    /// previous iteration must also be propagated (ping-pong stores).
    const EXTERNAL: bool;

    /// Stores `content` as the backend of node `index`.
    ///
    /// # Safety
    ///
    /// The caller must guarantee that no two threads call `set` with the
    /// same `index` concurrently.
    unsafe fn set(&self, index: usize, content: &L::Backend);
}

unsafe impl<L: SliceEstimationLogic<W> + Sync, W: Word, S: AsRef<[SyncCell<W>]> + Sync>
    SyncOutputStore<L> for SyncSliceEstimatorArray<L, W, S>
{
    const EXTERNAL: bool = false;

    #[inline(always)]
    unsafe fn set(&self, index: usize, content: &L::Backend) {
        // SAFETY: forwarded from caller's safety guarantee (no concurrent
        // access to the same index).
        unsafe { SyncEstimatorArray::set(self, index, content) };
    }
}

/// Stores iteration results and commutes them back into the current state.
///
/// Two implementations are provided:
///
/// - An in-memory implementation on [`SliceEstimatorArray`] that uses
///   the existing ping-pong pattern (O(1) swap).
/// - A spill-to-disk implementation ([`SpillStore`]) that writes `(node,
///   backend)` records to an mmap'd log and scatters them back in [`commute`].
///
/// [`commute`]: Self::commute
pub trait OutputStore<L: EstimationLogic + ?Sized, A> {
    /// The thread-safe view used during parallel iterations.
    type OutputStore<'a>: SyncOutputStore<L>
    where
        Self: 'a;

    /// Returns a thread-safe view for use inside `rayon::broadcast`.
    fn as_sync(&mut self) -> Self::OutputStore<'_>;

    /// Moves the results of the last iteration into `curr`.
    fn commute(&mut self, curr: &mut A);

    /// Resets this store to a clean state.
    fn clear(&mut self);

    /// Returns the number of bytes of RAM used by this store.
    fn mem_usage(&self) -> usize;
}

impl<L: SliceEstimationLogic<W> + Clone + Sync, W: Word, S: AsRef<[W]> + AsMut<[W]>>
    OutputStore<L, Self> for SliceEstimatorArray<L, W, S>
{
    type OutputStore<'a>
        = SyncSliceEstimatorArray<L, W, &'a [SyncCell<W>]>
    where
        Self: 'a;

    #[inline(always)]
    fn as_sync(&mut self) -> Self::OutputStore<'_> {
        AsSyncArray::as_sync_array(self)
    }

    #[inline(always)]
    fn commute(&mut self, curr: &mut Self) {
        std::mem::swap(self, curr);
    }

    #[inline(always)]
    fn clear(&mut self) {
        EstimatorArrayMut::clear(self);
    }

    fn mem_usage(&self) -> usize {
        std::mem::size_of_val(self.as_ref())
    }
}

/// An [`OutputStore`] that spills `(node, backend)` records to a
/// memory-mapped temporary file instead of keeping a second full estimator
/// array in RAM.
///
/// During the parallel phase, each call to [`SyncOutputStore::set`] atomically
/// reserves space in the mmap and writes the node index followed by the
/// backend words. During [`commute`], the log is scattered back into the
/// current estimator array in parallel, and the write cursor is reset.
///
/// [`commute`]: OutputStore::commute
pub struct SpillStore<W: Word> {
    _file: std::fs::File,
    mmap: mmap_rs::MmapMut,
    offset: CachePadded<AtomicUsize>,
    backend_len: usize,
    record_size: usize,
    _marker: std::marker::PhantomData<W>,
}

// SAFETY: concurrent access is coordinated through the atomic `offset`
// field; each record is written to a disjoint region of the mmap.
unsafe impl<W: Word> Sync for SpillStore<W> {}

impl<W: Word> SpillStore<W> {
    /// Creates a new spill store sized for `num_nodes` estimators, each
    /// with a backend of `backend_len` words of type `W`.
    ///
    /// # Errors
    ///
    /// Returns an error if the temporary file cannot be created, resized, or
    /// memory-mapped.
    pub fn new(num_nodes: usize, backend_len: usize) -> Result<Self> {
        let record_size = std::mem::size_of::<usize>() + backend_len * std::mem::size_of::<W>();
        let total = num_nodes * record_size;
        let page = mmap_rs::MmapOptions::page_size();
        let total = total.next_multiple_of(page);

        let file =
            tempfile::tempfile().context("Could not create temporary file for spill store")?;
        file.set_len(total as u64)
            .context("Could not resize temporary file for spill store")?;
        let mmap = unsafe {
            mmap_rs::MmapOptions::new(total)
                .context("Invalid size of temporary file for spill store")?
                .with_file(&file, 0)
                .map_mut()
                .context("Could not memory-map temporary file for spill store")?
        };
        Ok(Self {
            _file: file,
            mmap,
            offset: CachePadded::new(AtomicUsize::new(0)),
            backend_len,
            record_size,
            _marker: std::marker::PhantomData,
        })
    }
}

/// Thread-safe view into a [`SpillStore`], returned by
/// [`OutputStore::as_sync`].
pub struct SyncSpillView<'a, W: Word> {
    store: &'a SpillStore<W>,
}

unsafe impl<W: Word> Sync for SyncSpillView<'_, W> {}

unsafe impl<L: SliceEstimationLogic<W> + Sync, W: Word> SyncOutputStore<L>
    for SyncSpillView<'_, W>
{
    const EXTERNAL: bool = true;

    unsafe fn set(&self, index: usize, content: &L::Backend) {
        debug_assert_eq!(content.len(), self.store.backend_len);
        let pos = self
            .store
            .offset
            .fetch_add(self.store.record_size, Ordering::Relaxed);
        // SAFETY: the caller guarantees no two threads write the same
        // index, and each fetch_add reserves a disjoint region.
        unsafe {
            let dst = self.store.mmap.as_ptr().add(pos) as *mut u8;
            std::ptr::copy_nonoverlapping(
                std::ptr::from_ref(&index) as *const u8,
                dst,
                std::mem::size_of::<usize>(),
            );
            std::ptr::copy_nonoverlapping(
                content.as_ptr() as *const u8,
                dst.add(std::mem::size_of::<usize>()),
                self.store.backend_len * std::mem::size_of::<W>(),
            );
        }
    }
}

impl<L: SliceEstimationLogic<W> + Clone + Sync, W: Word, S: AsRef<[W]> + AsMut<[W]>>
    OutputStore<L, SliceEstimatorArray<L, W, S>> for SpillStore<W>
{
    type OutputStore<'a>
        = SyncSpillView<'a, W>
    where
        Self: 'a;

    fn as_sync(&mut self) -> SyncSpillView<'_, W> {
        SyncSpillView { store: self }
    }

    fn commute(&mut self, curr: &mut SliceEstimatorArray<L, W, S>) {
        let num_records = self.offset.load(Ordering::Relaxed) / self.record_size;
        if num_records == 0 {
            return;
        }
        let record_size = self.record_size;
        let backend_len = self.backend_len;
        let log = &self.mmap[..num_records * record_size];
        let curr_sync = curr.as_sync_array();
        let chunk_size = 1024 * record_size;
        log.par_chunks(chunk_size).for_each(|chunk| {
            for record in chunk.chunks_exact(record_size) {
                let node = usize::from_ne_bytes(
                    record[..std::mem::size_of::<usize>()].try_into().unwrap(),
                );
                let backend_bytes = &record[std::mem::size_of::<usize>()..];
                // SAFETY: each node appears at most once in the log, so
                // there are no data races across parallel chunks.
                unsafe {
                    let backend =
                        std::slice::from_raw_parts(backend_bytes.as_ptr() as *const W, backend_len);
                    SyncEstimatorArray::set(&curr_sync, node, backend);
                }
            }
        });
        self.offset.store(0, Ordering::Relaxed);
    }

    fn clear(&mut self) {
        self.offset.store(0, Ordering::Relaxed);
    }

    fn mem_usage(&self) -> usize {
        0
    }
}

/// A [`BuildHasher`] returning hashers computing XXH3 with a given seed.
///
/// Different seeds provide different estimates in different runs of
/// [`HyperBall`]. The high-level constructors of [`HyperBallBuilder`] accept a
/// seed; if you use the low-level constructors, you can pass an instance of this
/// structure to the method [`HyperLogLogBuilder::build_hasher`] or
/// [`HyperLogLog8Builder::build_hasher`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Xxh3BuildHasher(u64);

impl Xxh3BuildHasher {
    /// Creates a new instance with the given seed.
    pub const fn new(seed: u64) -> Self {
        Self(seed)
    }
}

impl BuildHasher for Xxh3BuildHasher {
    type Hasher = Xxh3Hasher;

    #[inline(always)]
    fn build_hasher(&self) -> Xxh3Hasher {
        Xxh3Hasher(self.0)
    }
}

/// The [`Hasher`] returned by [`Xxh3BuildHasher`].
///
/// Each call to [`write`] uses as seed the result of the previous one. For short
/// keys, this approach is much faster than the streaming version of XXH3, which
/// has a large state.
///
/// [`write`]: Hasher::write
#[derive(Debug, Clone)]
pub struct Xxh3Hasher(u64);

impl Hasher for Xxh3Hasher {
    #[inline(always)]
    fn write(&mut self, bytes: &[u8]) {
        self.0 = xxh3_64_with_seed(bytes, self.0);
    }

    #[inline(always)]
    fn finish(&self) -> u64 {
        self.0
    }
}

/// A builder for [`HyperBall`].
///
/// # Creating a Builder
///
/// The most common entry points create the estimator arrays internally,
/// requiring only `log2m` (the base-2 logarithm of the number of registers
/// per counter). Higher values of `log2m` give more precise estimates at the
/// cost of more memory.
///
/// **In-memory** (two arrays in RAM, O(1) swap per iteration):
///
/// - [`with_hyper_log_log`]: [`HyperLogLog`] counters;
/// - [`with_hyper_log_log8`]: [`HyperLogLog8`] counters (byte registers,
///   SIMD-accelerated merges, ≈33% more space).
///
/// **External** (one array in RAM, spill to a temporary file):
///
/// - [`with_hyper_log_log_external`]: [`HyperLogLog`] counters;
/// - [`with_hyper_log_log8_external`]: [`HyperLogLog8`] counters.
///
/// **Low-level** (caller provides pre-built arrays):
///
/// - [`new`]: graph only (no transpose, no systolic iterations);
/// - [`with_transpose`]: graph + transpose, enabling [systolic
///   computation](super::hyperball#systolic-computation).
///
/// # Configuration
///
/// After creation, the builder can be configured using the following
/// methods:
///
/// - [`sum_of_distances`] — enables the computation of the sum of distances
///   from each node (needed for closeness, Lin, and Nieminen centrality);
/// - [`sum_of_inverse_distances`] — enables the computation of harmonic
///   centrality;
/// - [`discount_function`] — adds a custom discount function;
/// - [`granularity`] — sets the granularity for the parallel iterations;
/// - [`weights`] — sets optional nonnegative integer node weights.
///
/// Finally, call [`build`] to obtain a [`HyperBall`] instance, and then
/// [`run`] or [`run_until_done`] to perform the actual computation.
///
/// # Examples
///
/// ```
/// # use webgraph::graphs::vec_graph::VecGraph;
/// # use webgraph::traits::SequentialLabeling;
/// # use webgraph_algo::distances::hyperball::*;
/// # use dsi_progress_logger::no_logs;
/// # if cfg!(miri) { return Ok(()); }
/// let graph = VecGraph::from_arcs([(0, 1), (1, 2), (2, 0), (1, 3)]);
/// let deg_cumul_func = graph.build_dcf();
///
/// // Build and run HyperBall (neighborhood function only)
/// let mut hyperball = HyperBallBuilder::with_hyper_log_log(
///     &graph, None::<&VecGraph>, &deg_cumul_func, 6, None, 0,
/// )?.build(no_logs![]);
/// hyperball.run_until_done(no_logs![])?;
///
/// let nf = hyperball.neighborhood_function()?;
/// assert!(nf.len() >= 4);
/// # Ok::<(), anyhow::Error>(())
/// ```
///
/// To compute harmonic centrality, enable it on the builder:
///
/// ```
/// # use webgraph::graphs::vec_graph::VecGraph;
/// # use webgraph::traits::SequentialLabeling;
/// # use webgraph_algo::distances::hyperball::*;
/// # use dsi_progress_logger::no_logs;
/// # if cfg!(miri) { return Ok(()); }
/// # let graph = VecGraph::from_arcs([(0, 1), (1, 2), (2, 0), (1, 3)]);
/// # let deg_cumul_func = graph.build_dcf();
/// let mut hyperball = HyperBallBuilder::with_hyper_log_log(
///     &graph, None::<&VecGraph>, &deg_cumul_func, 6, None, 0,
/// )?
/// .sum_of_inverse_distances(true)
/// .build(no_logs![]);
/// hyperball.run_until_done(no_logs![])?;
///
/// let centralities = hyperball.harmonic_centralities()?;
/// assert_eq!(centralities.len(), graph.num_nodes());
/// # Ok::<(), anyhow::Error>(())
/// ```
///
/// [`with_hyper_log_log`]: Self::with_hyper_log_log
/// [`with_hyper_log_log8`]: Self::with_hyper_log_log8
/// [`with_hyper_log_log_external`]: Self::with_hyper_log_log_external
/// [`with_hyper_log_log8_external`]: Self::with_hyper_log_log8_external
/// [`new`]: Self::new
/// [`with_transpose`]: Self::with_transpose
/// [`sum_of_distances`]: Self::sum_of_distances
/// [`sum_of_inverse_distances`]: Self::sum_of_inverse_distances
/// [`discount_function`]: Self::discount_function
/// [`granularity`]: Self::granularity
/// [`weights`]: Self::weights
/// [`build`]: Self::build
/// [`run`]: HyperBall::run
/// [`run_until_done`]: HyperBall::run_until_done
pub struct HyperBallBuilder<
    'a,
    G1: RandomAccessGraph + Sync,
    G2: RandomAccessGraph + Sync,
    D: for<'b> Succ<Input = u64, Output<'b> = u64>,
    L: MergeEstimationLogic<Item = G1::Label>,
    A: EstimatorArrayMut<L>,
    N: OutputStore<L, A> = A,
> {
    /// A graph.
    graph: &'a G1,
    /// The transpose of `graph`, if any.
    transpose: Option<&'a G2>,
    /// The degree cumulative function of the graph.
    deg_cumul_func: &'a D,
    /// Whether to compute the sum of distances (e.g., for closeness centrality).
    do_sum_of_dists: bool,
    /// Whether to compute the sum of inverse distances (e.g., for harmonic centrality).
    do_sum_of_inv_dists: bool,
    /// Custom discount functions whose sum should be computed.
    discount_functions: Vec<Box<dyn Fn(usize) -> f64 + Send + Sync + 'a>>,
    /// The granularity of parallel tasks.
    granularity: Granularity,
    /// Integer weights for the nodes, if any.
    weights: Option<&'a [usize]>,
    /// The estimator array (read side).
    array_0: A,
    /// The output store (write side).
    array_1: N,
    _marker: std::marker::PhantomData<L>,
}

impl<
    'a,
    G1: RandomAccessGraph + Sync,
    G2: RandomAccessGraph + Sync,
    D: for<'b> Succ<Input = u64, Output<'b> = u64>,
>
    HyperBallBuilder<
        'a,
        G1,
        G2,
        D,
        HyperLogLog<usize, Xxh3BuildHasher>,
        SliceEstimatorArray<HyperLogLog<usize, Xxh3BuildHasher>>,
    >
{
    /// A builder for [`HyperBall`] using a specified [`EstimationLogic`].
    ///
    /// # Arguments
    /// * `graph` - the graph to analyze.
    /// * `transpose` - optionally, the transpose of `graph`. If [`None`], no
    ///   systolic iterations will be performed by the resulting [`HyperBall`].
    /// * `deg_cumul_func` - the degree cumulative function of the graph.
    /// * `log2m` - the base-2 logarithm of the number *m* of register per
    ///   HyperLogLog cardinality estimator.
    /// * `weights` - the weights to use. If [`None`] every node is assumed to be
    ///   of weight equal to 1.
    /// * `seed` - the seed of the hash function of the counters.
    pub fn with_hyper_log_log(
        graph: &'a G1,
        transpose: Option<&'a G2>,
        deg_cumul_func: &'a D,
        log2m: u32,
        weights: Option<&'a [usize]>,
        seed: u64,
    ) -> Result<Self> {
        let logic = hll_logic(graph.num_nodes(), weights, log2m, seed)?;
        let array_0 = SliceEstimatorArray::new(logic.clone(), graph.num_nodes());
        let array_1 = SliceEstimatorArray::new(logic, graph.num_nodes());
        Self::from_parts(graph, transpose, deg_cumul_func, weights, array_0, array_1)
    }
}

impl<
    'a,
    G1: RandomAccessGraph + Sync,
    G2: RandomAccessGraph + Sync,
    D: for<'b> Succ<Input = u64, Output<'b> = u64>,
>
    HyperBallBuilder<
        'a,
        G1,
        G2,
        D,
        HyperLogLog8<usize, Xxh3BuildHasher>,
        SliceEstimatorArray<HyperLogLog8<usize, Xxh3BuildHasher>, u8>,
    >
{
    /// Creates a builder for [`HyperBall`] using [`HyperLogLog8`] counters
    /// (byte-sized registers with SIMD-accelerated merges).
    ///
    /// This is an alternative to [`with_hyper_log_log`] that trades ~33%
    /// extra space for significantly faster merge operations.
    ///
    /// # Arguments
    /// * `graph` - the graph to analyze.
    /// * `transpose` - optionally, the transpose of `graph`. If [`None`], no
    ///   systolic iterations will be performed by the resulting [`HyperBall`].
    /// * `deg_cumul_func` - the degree cumulative function of the graph.
    /// * `log2m` - the base-2 logarithm of the number *m* of registers per
    ///   HyperLogLog counter.
    /// * `weights` - the weights to use. If [`None`] every node is assumed to be
    ///   of weight equal to 1.
    /// * `seed` - the seed of the hash function of the counters.
    ///
    /// [`with_hyper_log_log`]: HyperBallBuilder::with_hyper_log_log
    pub fn with_hyper_log_log8(
        graph: &'a G1,
        transpose: Option<&'a G2>,
        deg_cumul_func: &'a D,
        log2m: u32,
        weights: Option<&'a [usize]>,
        seed: u64,
    ) -> Result<Self> {
        let logic = HyperLogLog8Builder::new()
            .log2_num_regs(log2m)
            .build_hasher(Xxh3BuildHasher::new(seed))
            .build::<usize>();
        let array_0 = SliceEstimatorArray::new(logic.clone(), graph.num_nodes());
        let array_1 = SliceEstimatorArray::new(logic, graph.num_nodes());
        Self::from_parts(graph, transpose, deg_cumul_func, weights, array_0, array_1)
    }
}

impl<
    'a,
    G1: RandomAccessGraph + Sync,
    G2: RandomAccessGraph + Sync,
    D: for<'b> Succ<Input = u64, Output<'b> = u64>,
>
    HyperBallBuilder<
        'a,
        G1,
        G2,
        D,
        HyperLogLog<usize, Xxh3BuildHasher>,
        SliceEstimatorArray<HyperLogLog<usize, Xxh3BuildHasher>>,
        SpillStore<usize>,
    >
{
    /// Creates a builder for [`HyperBall`] using [`HyperLogLog`] counters
    /// with an external (spill-to-disk) output store.
    ///
    /// Only one estimator array is kept in RAM; iteration results are
    /// written to a memory-mapped temporary file and scattered back
    /// after each iteration.
    ///
    /// # Arguments
    /// * `graph` - the graph to analyze.
    /// * `transpose` - optionally, the transpose of `graph`.
    /// * `deg_cumul_func` - the degree cumulative function of the graph.
    /// * `log2m` - the base-2 logarithm of the number of registers per
    ///   HyperLogLog counter.
    /// * `weights` - optional nonnegative integer node weights.
    /// * `seed` - the seed of the hash function of the counters.
    pub fn with_hyper_log_log_external(
        graph: &'a G1,
        transpose: Option<&'a G2>,
        deg_cumul_func: &'a D,
        log2m: u32,
        weights: Option<&'a [usize]>,
        seed: u64,
    ) -> Result<Self> {
        let logic = hll_logic(graph.num_nodes(), weights, log2m, seed)?;
        let backend_len = logic.backend_len();
        let array_0 = SliceEstimatorArray::new(logic, graph.num_nodes());
        let array_1 = SpillStore::new(graph.num_nodes(), backend_len)?;
        Self::from_parts(graph, transpose, deg_cumul_func, weights, array_0, array_1)
    }
}

impl<
    'a,
    G1: RandomAccessGraph + Sync,
    G2: RandomAccessGraph + Sync,
    D: for<'b> Succ<Input = u64, Output<'b> = u64>,
>
    HyperBallBuilder<
        'a,
        G1,
        G2,
        D,
        HyperLogLog8<usize, Xxh3BuildHasher>,
        SliceEstimatorArray<HyperLogLog8<usize, Xxh3BuildHasher>, u8>,
        SpillStore<u8>,
    >
{
    /// Creates a builder for [`HyperBall`] using [`HyperLogLog8`] counters
    /// with an external (spill-to-disk) output store.
    ///
    /// # Arguments
    /// * `graph` - the graph to analyze.
    /// * `transpose` - optionally, the transpose of `graph`.
    /// * `deg_cumul_func` - the degree cumulative function of the graph.
    /// * `log2m` - the base-2 logarithm of the number of registers per
    ///   HyperLogLog counter.
    /// * `weights` - optional nonnegative integer node weights.
    /// * `seed` - the seed of the hash function of the counters.
    pub fn with_hyper_log_log8_external(
        graph: &'a G1,
        transpose: Option<&'a G2>,
        deg_cumul_func: &'a D,
        log2m: u32,
        weights: Option<&'a [usize]>,
        seed: u64,
    ) -> Result<Self> {
        let logic = HyperLogLog8Builder::new()
            .log2_num_regs(log2m)
            .build_hasher(Xxh3BuildHasher::new(seed))
            .build::<usize>();
        let backend_len = logic.backend_len();
        let array_0 = SliceEstimatorArray::new(logic, graph.num_nodes());
        let array_1 = SpillStore::new(graph.num_nodes(), backend_len)?;
        Self::from_parts(graph, transpose, deg_cumul_func, weights, array_0, array_1)
    }
}

impl<
    'a,
    D: for<'b> Succ<Input = u64, Output<'b> = u64>,
    G: RandomAccessGraph + Sync,
    L: MergeEstimationLogic<Item = G::Label> + PartialEq,
    A: EstimatorArrayMut<L> + OutputStore<L, A>,
> HyperBallBuilder<'a, G, G, D, L, A>
{
    /// Creates a new builder with default parameters.
    ///
    /// # Arguments
    /// * `graph` - the graph to analyze.
    /// * `deg_cumul_func` - the degree cumulative function of the graph.
    /// * `array_0` - a first array of estimators.
    /// * `array_1` - a second array of estimators of the same length and with the same logic of
    ///   `array_0`.
    pub fn new(graph: &'a G, deg_cumul_func: &'a D, array_0: A, array_1: A) -> Self {
        assert!(array_0.logic() == array_1.logic(), "Incompatible logic");
        assert_array_lens(graph.num_nodes(), array_0.len(), array_1.len());
        Self::from_parts_unchecked(graph, None, deg_cumul_func, None, array_0, array_1)
    }
}

impl<
    'a,
    G1: RandomAccessGraph + Sync,
    G2: RandomAccessGraph + Sync,
    D: for<'b> Succ<Input = u64, Output<'b> = u64>,
    L: MergeEstimationLogic<Item = G1::Label>,
    A: EstimatorArrayMut<L> + OutputStore<L, A>,
> HyperBallBuilder<'a, G1, G2, D, L, A>
{
    /// Creates a new builder with default parameters using also the transpose.
    ///
    /// # Arguments
    /// * `graph` - the graph to analyze.
    /// * `transpose` - the transpose of `graph`.
    /// * `deg_cumul_func` - the degree cumulative function of the graph.
    /// * `array_0` - a first array of estimators.
    /// * `array_1` - a second array of estimators of the same length and with
    ///   the same logic of `array_0`.
    pub fn with_transpose(
        graph: &'a G1,
        transpose: &'a G2,
        deg_cumul_func: &'a D,
        array_0: A,
        array_1: A,
    ) -> Self {
        assert_array_lens(graph.num_nodes(), array_0.len(), array_1.len());
        assert_transpose(graph, transpose);
        Self::from_parts_unchecked(
            graph,
            Some(transpose),
            deg_cumul_func,
            None,
            array_0,
            array_1,
        )
    }
}

impl<
    'a,
    G1: RandomAccessGraph + Sync,
    G2: RandomAccessGraph + Sync,
    D: for<'b> Succ<Input = u64, Output<'b> = u64>,
    L: MergeEstimationLogic<Item = G1::Label>,
    A: EstimatorArrayMut<L>,
    N: OutputStore<L, A>,
> HyperBallBuilder<'a, G1, G2, D, L, A, N>
{
    const DEFAULT_GRANULARITY: Granularity = Granularity::Nodes(DEFAULT_GRANULARITY);

    fn from_parts(
        graph: &'a G1,
        transpose: Option<&'a G2>,
        deg_cumul_func: &'a D,
        weights: Option<&'a [usize]>,
        array_0: A,
        array_1: N,
    ) -> Result<Self> {
        if let Some(w) = weights {
            ensure!(
                w.len() == graph.num_nodes(),
                "weights should have length equal to the graph's number of nodes"
            );
        }
        if let Some(t) = transpose {
            check_transpose(graph, t)?;
        }
        Ok(Self::from_parts_unchecked(
            graph,
            transpose,
            deg_cumul_func,
            weights,
            array_0,
            array_1,
        ))
    }

    /// Creates a builder with default parameters, without checking the
    /// arguments.
    fn from_parts_unchecked(
        graph: &'a G1,
        transpose: Option<&'a G2>,
        deg_cumul_func: &'a D,
        weights: Option<&'a [usize]>,
        array_0: A,
        array_1: N,
    ) -> Self {
        Self {
            graph,
            transpose,
            deg_cumul_func,
            do_sum_of_dists: false,
            do_sum_of_inv_dists: false,
            discount_functions: Vec::new(),
            granularity: Self::DEFAULT_GRANULARITY,
            weights,
            array_0,
            array_1,
            _marker: std::marker::PhantomData,
        }
    }

    /// Sets whether to compute the sum of distances.
    pub fn sum_of_distances(mut self, do_sum_of_distances: bool) -> Self {
        self.do_sum_of_dists = do_sum_of_distances;
        self
    }

    /// Sets whether to compute the sum of inverse distances.
    pub fn sum_of_inverse_distances(mut self, do_sum_of_inverse_distances: bool) -> Self {
        self.do_sum_of_inv_dists = do_sum_of_inverse_distances;
        self
    }

    /// Sets the base granularity used in the parallel phases of the iterations.
    pub fn granularity(mut self, granularity: Granularity) -> Self {
        self.granularity = granularity;
        self
    }

    /// Sets optional weights for the nodes of the graph.
    ///
    /// # Arguments
    /// * `weights` - weights to use for the nodes. If [`None`], every node is
    ///   assumed to be of weight equal to 1.
    pub fn weights(mut self, weights: Option<&'a [usize]>) -> Self {
        if let Some(w) = weights {
            assert_eq!(w.len(), self.graph.num_nodes());
        }
        self.weights = weights;
        self
    }

    /// Adds a new discount function whose sum over all spheres should be
    /// computed.
    pub fn discount_function(
        mut self,
        discount_function: impl Fn(usize) -> f64 + Send + Sync + 'a,
    ) -> Self {
        self.discount_functions.push(Box::new(discount_function));
        self
    }

    /// Removes all custom discount functions.
    pub fn no_discount_function(mut self) -> Self {
        self.discount_functions.clear();
        self
    }
}

impl<
    'a,
    G1: RandomAccessGraph + Sync,
    G2: RandomAccessGraph + Sync,
    D: for<'b> Succ<Input = u64, Output<'b> = u64>,
    L: MergeEstimationLogic<Item = G1::Label> + Sync + std::fmt::Display,
    A: EstimatorArrayMut<L>,
    N: OutputStore<L, A>,
> HyperBallBuilder<'a, G1, G2, D, L, A, N>
{
    /// Builds a [`HyperBall`] instance.
    ///
    /// # Arguments
    ///
    /// * `pl` - A progress logger.
    pub fn build(self, pl: &mut impl ProgressLog) -> HyperBall<'a, G1, G2, D, L, A, N> {
        let num_nodes = self.graph.num_nodes();

        let sum_of_distances = if self.do_sum_of_dists {
            pl.debug(format_args!("Initializing sum of distances"));
            Some(vec![0.0; num_nodes])
        } else {
            pl.debug(format_args!("Skipping sum of distances"));
            None
        };
        let sum_of_inverse_distances = if self.do_sum_of_inv_dists {
            pl.debug(format_args!("Initializing sum of inverse distances"));
            Some(vec![0.0; num_nodes])
        } else {
            pl.debug(format_args!("Skipping sum of inverse distances"));
            None
        };

        let mut discounted_centralities = Vec::new();
        pl.debug(format_args!(
            "Initializing {} discount functions",
            self.discount_functions.len()
        ));
        for _ in self.discount_functions.iter() {
            discounted_centralities.push(vec![0.0; num_nodes]);
        }

        pl.info(format_args!("Allocating bit vectors..."));
        let curr_modified = AtomicBitVec::new(num_nodes);
        let next_modified = AtomicBitVec::new(num_nodes);
        let must_be_checked = AtomicBitVec::new(num_nodes);
        let next_must_be_checked = AtomicBitVec::new(num_nodes);

        pl.info(format_args!(
            "Using estimation logic {}",
            self.array_0.logic()
        ));

        pl.info(format_args!(
            "Running {} thread(s)",
            rayon::current_num_threads()
        ));

        // Compute memory usage (not counting the graph itself); backend 0
        // exists only if the graph has nodes.
        let per_node_bytes = if num_nodes > 0 {
            std::mem::size_of_val(self.array_0.get_backend(0))
        } else {
            0
        };
        let estimator_bytes = per_node_bytes * num_nodes + self.array_1.mem_usage();
        let mut total_bytes = estimator_bytes;
        if sum_of_distances.is_some() {
            total_bytes += num_nodes * std::mem::size_of::<f32>();
        }
        if sum_of_inverse_distances.is_some() {
            total_bytes += num_nodes * std::mem::size_of::<f32>();
        }
        total_bytes += discounted_centralities.len() * num_nodes * std::mem::size_of::<f32>();
        // 4 AtomicBitVecs of num_nodes bits
        total_bytes += 4 * num_nodes.div_ceil(usize::BITS as usize) * usize::BITS as usize / 8;

        pl.info(format_args!(
            "HyperBall memory usage: {}B [not counting graph(s)]",
            webgraph::utils::humanize(total_bytes as f64)
        ));

        HyperBall {
            graph: self.graph,
            transpose: self.transpose,
            weight: self.weights,
            granularity: self.granularity,
            curr_state: self.array_0,
            next_state: self.array_1,
            neighborhood_function: Vec::new(),
            last: 0.0,
            relative_increment: 0.0,
            sum_of_dists: sum_of_distances,
            sum_of_inv_dists: sum_of_inverse_distances,
            discounted_centralities,
            iteration_context: IterationContext {
                deg_cumul_func: self.deg_cumul_func,
                iteration: 0,
                current_nf: Mutex::new(0.0),
                node_granularity: 0,
                node_cursor: AtomicUsize::new(0).into(),
                arc_cursor: Mutex::new((0, 0)),
                visited_arcs: AtomicU64::new(0).into(),
                last_visited_arcs: usize::try_from(self.graph.num_arcs()).unwrap_or(usize::MAX),
                scanned_arcs: AtomicU64::new(0).into(),
                max_node_arcs: AtomicU64::new(0).into(),
                modified_estimators: AtomicU64::new(0).into(),
                systolic: false,
                local: false,
                pre_local: false,
                local_checklist: Vec::new(),
                local_next_must_be_checked: Vec::new(),
                must_be_checked,
                next_must_be_checked,
                next_modified,
                discount_functions: self.discount_functions,
            },
            curr_modified,
            _marker: std::marker::PhantomData,
        }
    }
}

/// Builds the [`HyperLogLog`] logic for a graph with the given number of
/// nodes and, optionally, weights, using the given seed for the hash function.
///
/// The number of elements of the counters is the number of nodes, or the sum
/// of the weights, if any.
fn hll_logic(
    num_nodes: usize,
    weights: Option<&[usize]>,
    log2m: u32,
    seed: u64,
) -> Result<HyperLogLog<usize, Xxh3BuildHasher>> {
    let num_elements = match weights {
        Some(w) => w
            .iter()
            .try_fold(0usize, |a, &x| a.checked_add(x))
            .context("The sum of the HyperBall weights overflows usize")?,
        None => num_nodes,
    };
    // HyperLogLogBuilder panics on a zero upper bound; fail cleanly.
    ensure!(
        num_elements > 0,
        "HyperLogLog counters require a positive number of elements \
         (the graph is empty or all weights are zero)"
    );
    Ok(HyperLogLogBuilder::new(num_elements)
        .log2_num_regs(log2m)
        .build_hasher(Xxh3BuildHasher::new(seed))
        .build()?)
}

/// Panics if the two estimator arrays do not contain one estimator per node.
fn assert_array_lens(num_nodes: usize, len_0: usize, len_1: usize) {
    assert_eq!(
        num_nodes, len_0,
        "array_0 should have length {num_nodes}. Got {len_0}"
    );
    assert_eq!(
        num_nodes, len_1,
        "array_1 should have length {num_nodes}. Got {len_1}"
    );
}

/// Adds a value to the content of a cell, rounding the result to an `f32`.
///
/// # Safety
///
/// No other thread may access the cell concurrently.
#[inline(always)]
unsafe fn add_f32(cell: &SyncCell<f32>, value: f64) {
    unsafe { cell.set((cell.get() as f64 + value) as f32) }
}

/// Data shared by the threads running [`parallel_task`].
///
/// These variables must be isolated in a struct because [`iterate`]
/// borrows [`HyperBall::next_state`] exclusively (to create a sync view)
/// and [`HyperBall::curr_modified`] exclusively (to create a non-atomic
/// view), while sharing references to the data contained here and to
/// [`HyperBall::curr_state`].
///
/// [`parallel_task`]: HyperBall::parallel_task
/// [`iterate`]: HyperBall::iterate
struct IterationContext<'a, G1: SequentialLabeling, D> {
    /// The degree cumulative function of the graph.
    deg_cumul_func: &'a D,
    /// The number of the current iteration.
    iteration: usize,
    /// The value of the neighborhood function computed during the current iteration.
    current_nf: Mutex<f64>,
    /// The node granularity for the current iteration: each task will try to
    /// process at least this number of nodes.
    node_granularity: usize,
    /// A cursor scanning the nodes to process during local computations.
    node_cursor: CachePadded<AtomicUsize>,
    /// A cursor scanning the nodes and arcs to process during non-local
    /// computations.
    arc_cursor: Mutex<(usize, u64)>,
    /// The number of arcs visited during the current iteration. A visited arc
    /// is one whose destination is in [`HyperBall::curr_modified`], i.e., an
    /// arc that actually merges a modified estimator.
    visited_arcs: CachePadded<AtomicU64>,
    /// The number of arcs visited during the previous iteration.
    last_visited_arcs: usize,
    /// The total number of arcs decoded during the current iteration,
    /// regardless of whether their destination was modified. The ratio
    /// `scanned_arcs / visited_arcs` quantifies how much decode work is being
    /// wasted on unmodified successors..
    scanned_arcs: CachePadded<AtomicU64>,
    /// The maximum number of successors decoded in a single [`process_node`]
    /// call during the current iteration. A value comparable to the graph's
    /// largest out-degree indicates a hub is in the checklist.
    ///
    /// [`process_node`]: HyperBall::process_node
    max_node_arcs: CachePadded<AtomicU64>,
    /// The number of estimators modified during the current iteration.
    modified_estimators: CachePadded<AtomicU64>,
    /// `true` if we started a systolic computation.
    systolic: bool,
    /// `true` if we started a local computation.
    local: bool,
    /// `true` if we are preparing a local computation (systolic is `true` and less than 1% nodes were modified).
    pre_local: bool,
    /// If [`local`] is `true`, the sorted list of nodes that
    /// should be scanned.
    ///
    /// [`local`]: Self::local
    local_checklist: Vec<G1::Label>,
    /// Per-thread buffers for nodes that should be scanned on the next
    /// local iteration, indexed by [`rayon::BroadcastContext::index`].
    local_next_must_be_checked: Vec<UnsafeCell<Vec<G1::Label>>>,
    /// Used in systolic iterations to keep track of nodes to check.
    must_be_checked: AtomicBitVec,
    /// Used in systolic iterations to keep track of nodes to check in the next
    /// iteration.
    next_must_be_checked: AtomicBitVec,
    /// Whether each estimator has been modified during the current iteration.
    next_modified: AtomicBitVec,
    /// Custom discount functions whose sum should be computed.
    discount_functions: Vec<Box<dyn Fn(usize) -> f64 + Send + Sync + 'a>>,
}

// SAFETY: each thread accesses only its own `UnsafeCell` slot in
// `local_next_must_be_checked`, indexed by `BroadcastContext::index`.
unsafe impl<G1: SequentialLabeling, D> Sync for IterationContext<'_, G1, D> {}

impl<G1: SequentialLabeling, D> IterationContext<'_, G1, D> {
    /// Resets the iteration context
    fn reset(&mut self, node_granularity: usize) {
        self.node_granularity = node_granularity;
        self.node_cursor.store(0, Ordering::Relaxed);
        *self.arc_cursor.lock().unwrap() = (0, 0);
        self.visited_arcs.store(0, Ordering::Relaxed);
        self.scanned_arcs.store(0, Ordering::Relaxed);
        self.max_node_arcs.store(0, Ordering::Relaxed);
        self.modified_estimators.store(0, Ordering::Relaxed);
    }
}

/// An algorithm that computes an approximation of the neighborhood function,
/// of the size of the reachable sets, and of (discounted) positive geometric
/// centralities of a graph.
pub struct HyperBall<
    'a,
    G1: RandomAccessGraph + Sync,
    G2: RandomAccessGraph + Sync,
    D: for<'b> Succ<Input = u64, Output<'b> = u64>,
    L: MergeEstimationLogic<Item = G1::Label> + Sync,
    A: EstimatorArrayMut<L>,
    N: OutputStore<L, A> = A,
> {
    /// The graph to analyze.
    graph: &'a G1,
    /// The transpose of [`Self::graph`], if any.
    transpose: Option<&'a G2>,
    /// An optional slice of nonnegative node weights.
    weight: Option<&'a [usize]>,
    /// The granularity of parallel tasks.
    granularity: Granularity,
    /// The current state (read side).
    curr_state: A,
    /// The output store (write side).
    next_state: N,
    /// The neighborhood function.
    neighborhood_function: Vec<f64>,
    /// The value computed by the last iteration.
    last: f64,
    /// The relative increment of the neighborhood function for the last
    /// iteration.
    relative_increment: f64,
    /// The sum of the distances from every given node, if requested.
    sum_of_dists: Option<Vec<f32>>,
    /// The sum of inverse distances from each given node, if requested.
    sum_of_inv_dists: Option<Vec<f32>>,
    /// The overall discount centrality for every discount function.
    discounted_centralities: Vec<Vec<f32>>,
    /// Context used in a single iteration.
    iteration_context: IterationContext<'a, G1, D>,
    /// Whether each estimator has been modified during the previous iteration.
    ///
    /// This variable should rightfully live in the iteration context, but we
    /// need to temporarily view it as a standard bit vector (when it is just
    /// read, for efficiency), and the view requires a mutable reference, which
    /// would conflict with the shared references to the iteration context used
    /// by the threads performing the iteration.
    curr_modified: AtomicBitVec,
    _marker: std::marker::PhantomData<L>,
}

impl<
    G1: RandomAccessGraph + Sync,
    G2: RandomAccessGraph + Sync,
    D: for<'b> Succ<Input = u64, Output<'b> = u64> + Sync,
    L: MergeEstimationLogic<Item = usize> + Sync,
    A: EstimatorArrayMut<L> + AsSyncArray<L> + Sync,
    N: OutputStore<L, A>,
> HyperBall<'_, G1, G2, D, L, A, N>
where
    L::Backend: PartialEq,
{
    /// Runs HyperBall.
    ///
    /// # Arguments
    ///
    /// * `upper_bound` - an upper bound to the number of iterations.
    ///
    /// * `threshold` - a value that will be used to stop the computation by
    ///   relative increment if the neighborhood function is being computed. If
    ///   [`None`] the computation will stop when no estimators are modified.
    ///
    /// * `pl` - A progress logger.
    pub fn run(
        &mut self,
        upper_bound: usize,
        threshold: Option<f64>,
        pl: &mut impl ProgressLog,
    ) -> Result<()> {
        let upper_bound = std::cmp::min(upper_bound, self.graph.num_nodes());

        self.init(pl)
            .with_context(|| "Could not initialize estimator")?;

        pl.item_name("iteration");
        pl.expected_updates(None);
        pl.start(format!(
            "Running HyperBall for a maximum of {} iterations and a threshold of {:?}",
            upper_bound, threshold
        ));

        for i in 0..upper_bound {
            self.iterate(pl)
                .with_context(|| format!("Could not perform iteration {}", i + 1))?;

            pl.update_and_display();

            if self
                .iteration_context
                .modified_estimators
                .load(Ordering::Relaxed)
                == 0
            {
                pl.info(format_args!(
                    "Terminating HyperBall after {} iteration(s) by stabilization",
                    i + 1
                ));
                break;
            }

            if let Some(t) = threshold {
                if i > 3 && self.relative_increment < (1.0 + t) {
                    pl.info(format_args!("Terminating HyperBall after {} iteration(s) by relative bound on the neighborhood function", i + 1));
                    break;
                }
            }
        }

        pl.done();

        Ok(())
    }

    /// Runs HyperBall until no estimators are modified.
    ///
    /// # Arguments
    ///
    /// * `upper_bound` - an upper bound to the number of iterations.
    ///
    /// * `pl` - A progress logger.
    #[inline(always)]
    pub fn run_until_stable(
        &mut self,
        upper_bound: usize,
        pl: &mut impl ProgressLog,
    ) -> Result<()> {
        self.run(upper_bound, None, pl)
            .with_context(|| "Could not complete run_until_stable")
    }

    /// Runs HyperBall until no estimators are modified with no upper bound on the
    /// number of iterations.
    ///
    /// # Arguments
    ///
    /// * `pl` - A progress logger.
    #[inline(always)]
    pub fn run_until_done(&mut self, pl: &mut impl ProgressLog) -> Result<()> {
        self.run_until_stable(usize::MAX, pl)
            .with_context(|| "Could not complete run_until_done")
    }

    #[inline(always)]
    fn ensure_iteration(&self) -> Result<()> {
        ensure!(
            self.iteration_context.iteration > 0,
            "HyperBall was not run. Please call HyperBall::run before accessing computed fields."
        );
        Ok(())
    }

    /// Returns the neighborhood function computed by this instance.
    pub fn neighborhood_function(&self) -> Result<&[f64]> {
        self.ensure_iteration()?;
        Ok(&self.neighborhood_function)
    }

    /// Returns the sum of distances, or an error mentioning `what` if they were
    /// not requested.
    fn sum_of_dists_for(&self, what: &str) -> Result<&[f32]> {
        self.ensure_iteration()?;
        self.sum_of_dists.as_deref().with_context(|| {
            format!(
                "Sum of distances were not requested: use builder.sum_of_distances(true) while building HyperBall to compute {what}"
            )
        })
    }

    /// Returns the sum of distances computed by this instance if requested.
    pub fn sum_of_distances(&self) -> Result<&[f32]> {
        self.sum_of_dists_for("them")
    }

    /// Returns the harmonic centralities (sum of inverse distances) computed by this instance if requested.
    pub fn harmonic_centralities(&self) -> Result<&[f32]> {
        self.ensure_iteration()?;
        if let Some(distances) = &self.sum_of_inv_dists {
            Ok(distances)
        } else {
            bail!(
                "Sum of inverse distances were not requested: use builder.sum_of_inverse_distances(true) while building HyperBall to compute them"
            )
        }
    }

    /// Returns the discounted centralities of the specified index computed by this instance.
    ///
    /// # Arguments
    /// * `index` - the index of the requested discounted centrality.
    pub fn discounted_centrality(&self, index: usize) -> Result<&[f32]> {
        self.ensure_iteration()?;
        let d = self.discounted_centralities.get(index);
        if let Some(distances) = d {
            Ok(distances)
        } else {
            bail!("Discount centrality of index {} does not exist", index)
        }
    }

    /// Computes and returns the closeness centralities from the sum of distances computed by this instance.
    pub fn closeness_centrality(&self) -> Result<Box<[f32]>> {
        Ok(self
            .sum_of_dists_for("closeness centrality")?
            .iter()
            .map(|&d| if d == 0.0 { 0.0 } else { d.recip() })
            .collect())
    }

    /// Computes and returns the Lin centralities from the sum of distances computed by this instance.
    ///
    /// Note that Lin's index for isolated nodes is by (our) definition one (it's smaller than any other node).
    pub fn lin_centrality(&self) -> Result<Box<[f32]>> {
        let distances = self.sum_of_dists_for("Lin centrality")?;
        let logic = self.curr_state.logic();
        Ok(distances
            .iter()
            .enumerate()
            .map(|(node, &d)| {
                if d == 0.0 {
                    1.0
                } else {
                    let count = logic.estimate(self.curr_state.get_backend(node));
                    (count * count / d as f64) as f32
                }
            })
            .collect())
    }

    /// Computes and returns the Nieminen centralities from the sum of distances computed by this instance.
    pub fn nieminen_centrality(&self) -> Result<Box<[f32]>> {
        let distances = self.sum_of_dists_for("Nieminen centrality")?;
        let logic = self.curr_state.logic();
        Ok(distances
            .iter()
            .enumerate()
            .map(|(node, &d)| {
                let count = logic.estimate(self.curr_state.get_backend(node));
                ((count * count) - d as f64) as f32
            })
            .collect())
    }

    /// Reads from the internal estimator array and estimates the number of nodes
    /// reachable from the specified node.
    ///
    /// # Arguments
    /// * `node` - the index of the node to compute reachable nodes from.
    pub fn reachable_nodes_from(&self, node: usize) -> Result<f64> {
        self.ensure_iteration()?;
        Ok(self
            .curr_state
            .logic()
            .estimate(self.curr_state.get_backend(node)))
    }

    /// Reads from the internal estimator array and estimates the number of nodes reachable
    /// from every node of the graph.
    ///
    /// `hyperball.reachable_nodes().unwrap()[i]` is equal to `hyperball.reachable_nodes_from(i).unwrap()`.
    pub fn reachable_nodes(&self) -> Result<Box<[f32]>> {
        self.ensure_iteration()?;
        let logic = self.curr_state.logic();
        Ok((0..self.graph.num_nodes())
            .map(|n| logic.estimate(self.curr_state.get_backend(n)) as f32)
            .collect())
    }
}

impl<
    G1: RandomAccessGraph + Sync,
    G2: RandomAccessGraph + Sync,
    D: for<'b> Succ<Input = u64, Output<'b> = u64> + Sync,
    L: EstimationLogic<Item = usize> + MergeEstimationLogic + Sync,
    A: EstimatorArrayMut<L> + AsSyncArray<L> + Sync,
    N: OutputStore<L, A>,
> HyperBall<'_, G1, G2, D, L, A, N>
where
    L::Backend: PartialEq,
{
    /// Performs a new iteration of HyperBall.
    ///
    /// # Arguments
    /// * `pl` - A progress logger.
    fn iterate(&mut self, pl: &mut impl ProgressLog) -> Result<()> {
        let ic = &mut self.iteration_context;

        pl.info(format_args!("Performing iteration {}", ic.iteration + 1));

        // Alias the number of modified estimators, nodes and arcs
        let num_nodes = self.graph.num_nodes() as u64;
        let num_arcs = self.graph.num_arcs();
        let modified_estimators = ic.modified_estimators.load(Ordering::Relaxed);

        // Let us record whether the previous computation was systolic or local
        let prev_was_systolic = ic.systolic;
        let prev_was_local = ic.local;

        // If less than one fourth of the nodes have been modified, and we have
        // the transpose, it is time to pass to a systolic computation
        ic.systolic =
            self.transpose.is_some() && ic.iteration > 0 && modified_estimators < num_nodes / 4;

        // Non-systolic computations add up the values of all estimators.
        //
        // Systolic computations modify the last value by compensating for each
        // modified estimators.
        *ic.current_nf.lock().unwrap() = if ic.systolic { self.last } else { 0.0 };

        // If we completed the last iteration in pre-local mode and we are
        // systolic, we MUST run in local mode, as the nodes to check are only in
        // the check list. The last iteration might however have modified so many
        // estimators that we are not systolic: in that case we must scan all
        // nodes, as we are going to add up the values of all estimators.
        ic.local = ic.systolic && ic.pre_local;

        // We run in pre-local mode if we are systolic and few nodes where
        // modified.
        ic.pre_local = ic.systolic
            && modified_estimators
                < ((num_nodes as u128 * num_nodes as u128) / (num_arcs as u128 * 10)) as u64;

        if ic.systolic {
            pl.info(format_args!(
                "Starting systolic iteration (local: {}, pre-local: {})",
                ic.local, ic.pre_local
            ));
        } else {
            pl.info(format_args!("Starting standard iteration"));
        }

        if prev_was_local {
            for &node in ic.local_checklist.iter() {
                ic.next_modified.set(node, false, Ordering::Relaxed);
            }
        } else {
            ic.next_modified.par_fill(false, Ordering::Relaxed);
        }

        if ic.local {
            // Merge the pre-sorted per-thread buffers into the check list
            ic.local_checklist.clear();
            // SAFETY: we are in the single-threaded phase between
            // broadcast calls.
            let buffers: Vec<&[usize]> = ic
                .local_next_must_be_checked
                .iter()
                .map(|cell| unsafe { (*cell.get()).as_slice() })
                .filter(|b| !b.is_empty())
                .collect();
            kmerge_dedup(&buffers, &mut ic.local_checklist);
        } else if ic.systolic {
            rayon::join(
                || {
                    // Systolic, non-local computations store the could-be-modified set implicitly into Self::next_must_be_checked.
                    ic.next_must_be_checked.par_fill(false, Ordering::Relaxed);
                },
                || {
                    // If the previous computation wasn't systolic, we must assume that all registers could have changed.
                    if !prev_was_systolic {
                        ic.must_be_checked.par_fill(true, Ordering::Relaxed);
                    }
                },
            );
        }

        // The adaptive granularity depends only on the current fraction of
        // modified estimators, and not on that of previous iterations
        let mut node_granularity = self
            .granularity
            .node_granularity(num_nodes as usize, Some(self.graph.num_arcs()));
        let num_threads = rayon::current_num_threads();
        // One list per thread of the pool running this iteration, which is
        // not necessarily the pool that was current when this structure was
        // built; the lists of the previous iteration have already been merged
        ic.local_next_must_be_checked
            .resize_with(num_threads, || UnsafeCell::new(Vec::new()));

        if num_threads > 1 && !ic.local {
            if ic.iteration > 0 {
                node_granularity = f64::min(
                    std::cmp::max(1, num_nodes as usize / num_threads) as _,
                    node_granularity as f64
                        * (num_nodes as f64 / std::cmp::max(1, modified_estimators) as f64),
                ) as usize;
            }
            pl.info(format_args!(
                "Adaptive node granularity for this iteration: {}",
                node_granularity
            ));
        }

        ic.reset(node_granularity);

        // display_memory uses sysinfo, which can deadlock in concurrent contexts
        let mut arc_pl = pl.concurrent();
        arc_pl
            .display_memory(false)
            .local_speed(true)
            .item_name("arc")
            .expected_updates(ic.last_visited_arcs);

        // We're just gonna read this: the exclusive borrow makes it possible
        // to view it as a non-atomic bit vector
        let curr_modified: AtomicBitVec<&mut [AtomicUsize]> = (&mut self.curr_modified).into();
        let curr_modified: BitVec<&mut [usize]> = curr_modified.into();
        let curr_modified: BitVec<&[usize]> = (&curr_modified).into();

        arc_pl.start("Scanning arcs...");
        {
            let next_state_sync = self.next_state.as_sync();
            let sum_of_dists = self.sum_of_dists.as_mut().map(|x| x.as_sync_slice());
            let sum_of_inv_dists = self.sum_of_inv_dists.as_mut().map(|x| x.as_sync_slice());

            let discounted_centralities = &self
                .discounted_centralities
                .iter_mut()
                .map(|s| s.as_sync_slice())
                .collect::<Vec<_>>();
            rayon::broadcast(|c| {
                let mut arc_pl = arc_pl.clone();
                Self::parallel_task(
                    self.graph,
                    self.transpose,
                    &self.curr_state,
                    &next_state_sync,
                    ic,
                    &curr_modified,
                    sum_of_dists,
                    sum_of_inv_dists,
                    discounted_centralities,
                    &mut arc_pl,
                    c,
                )
            });
        }

        ic.last_visited_arcs = ic.visited_arcs.load(Ordering::Relaxed) as usize;
        arc_pl.done_with_count(ic.last_visited_arcs);
        let modified_estimators = ic.modified_estimators.load(Ordering::Relaxed);
        let scanned_arcs = ic.scanned_arcs.load(Ordering::Relaxed);
        let max_node_arcs = ic.max_node_arcs.load(Ordering::Relaxed);

        pl.info(format_args!(
            "Arcs scanned: {} ({:.2}× visited); max single-node out-degree scanned: {}",
            scanned_arcs,
            scanned_arcs as f64 / (ic.last_visited_arcs.max(1)) as f64,
            max_node_arcs,
        ));
        pl.info(format_args!(
            "Modified estimators: {}/{} ({:.3}%)",
            modified_estimators,
            self.graph.num_nodes(),
            (modified_estimators as f64 / self.graph.num_nodes() as f64) * 100.0
        ));

        self.next_state.commute(&mut self.curr_state);
        std::mem::swap(&mut self.curr_modified, &mut ic.next_modified);

        if ic.systolic {
            std::mem::swap(&mut ic.must_be_checked, &mut ic.next_must_be_checked);
        }

        let mut current_nf_mut = ic.current_nf.lock().unwrap();
        self.last = *current_nf_mut;
        // We enforce monotonicity--non-monotonicity can only be caused by
        // approximation errors
        let &last_output = self
            .neighborhood_function
            .as_slice()
            .last()
            .expect("Should always have at least 1 element");
        if *current_nf_mut < last_output {
            *current_nf_mut = last_output;
        }
        self.relative_increment = *current_nf_mut / last_output;

        pl.info(format_args!(
            "Pairs: {} ({}%)",
            current_nf_mut.round() as u128,
            (*current_nf_mut * 100.0) / (num_nodes as f64 * num_nodes as f64)
        ));
        pl.info(format_args!(
            "Absolute increment: {}",
            *current_nf_mut - last_output
        ));
        pl.info(format_args!(
            "Relative increment: {}",
            self.relative_increment
        ));

        self.neighborhood_function.push(*current_nf_mut);

        ic.iteration += 1;

        Ok(())
    }

    /// Processes a single node during an iteration.
    ///
    /// The method is generic over the successor iterator type, making it
    /// possible to use either random-access or sequentially decoded
    /// successors without duplicating the processing logic. The successors
    /// are obtained by calling `successors` only if they must be enumerated,
    /// so with random access nothing is decoded for the other nodes.
    ///
    /// Returns `(visited_arcs, modified_estimators, scanned_arcs)`, where
    /// `scanned_arcs` is the total number of successors decoded (regardless of
    /// whether they triggered a merge).
    #[allow(clippy::too_many_arguments)]
    #[inline(always)]
    fn process_node<I: IntoIterator<Item = usize>, NS: SyncOutputStore<L>>(
        node: usize,
        successors: impl FnOnce() -> I,
        transpose: Option<&(impl RandomAccessGraph + Sync)>,
        curr_state: &impl EstimatorArray<L>,
        next_state: &NS,
        ic: &IterationContext<'_, G1, D>,
        curr_modified: &BitVec<&[usize]>,
        sum_of_dists: Option<&[SyncCell<f32>]>,
        sum_of_inv_dists: Option<&[SyncCell<f32>]>,
        discounted_centralities: &[&[SyncCell<f32>]],
        do_centrality: bool,
        next_estimator: &mut L::Estimator<'_>,
        helper: &mut L::Helper,
        arc_pl: &mut impl ConcurrentProgressLog,
        neighborhood_function_delta: &mut KahanSum<f64>,
        local_next_must_be_checked: &mut Vec<usize>,
    ) -> (u64, u64, u64) {
        let logic = curr_state.logic();
        let prev_estimator = curr_state.get_backend(node);
        let mut visited_arcs = 0u64;
        let mut scanned_arcs = 0u64;
        let mut modified_estimators = 0u64;

        // The three cases in which we enumerate successors:
        // 1) A non-systolic computation (we don't know anything, so we enumerate).
        // 2) A systolic, local computation (the node is by definition to be
        //    checked, as it comes from the local check list).
        // 3) A systolic, non-local computation in which the node should be checked.
        if !ic.systolic || ic.local || ic.must_be_checked[node] {
            next_estimator.set(prev_estimator);
            let mut modified = false;
            for succ in successors() {
                scanned_arcs += 1;
                if succ != node && curr_modified[succ] {
                    visited_arcs += 1;
                    arc_pl.light_update();
                    if !modified {
                        modified = true;
                    }
                    logic.merge_with_helper(
                        next_estimator.as_mut(),
                        curr_state.get_backend(succ),
                        helper,
                    );
                }
            }

            let mut post = f64::NAN;
            let estimator_modified = modified && next_estimator.as_ref() != prev_estimator;

            // We need the estimator value only if the iteration is standard (as we're going to
            // compute the neighborhood function cumulating actual values, and not deltas) or
            // if the estimator was actually modified (as we're going to cumulate the neighborhood
            // function delta, or at least some centrality).
            if !ic.systolic || estimator_modified {
                post = logic.estimate(next_estimator.as_ref())
            }
            if !ic.systolic {
                *neighborhood_function_delta += post;
            }

            if estimator_modified && (ic.systolic || do_centrality) {
                let pre = logic.estimate(prev_estimator);
                if ic.systolic {
                    *neighborhood_function_delta += -pre;
                    *neighborhood_function_delta += post;
                }

                if do_centrality {
                    let delta = post - pre;
                    // Note that this code is executed only for distances > 0
                    if delta > 0.0 {
                        // SAFETY (for all add_f32 calls): each node is
                        // accessed exactly once per iteration.
                        if let Some(distances) = sum_of_dists {
                            unsafe { add_f32(&distances[node], delta * (ic.iteration + 1) as f64) };
                        }
                        if let Some(distances) = sum_of_inv_dists {
                            unsafe { add_f32(&distances[node], delta / (ic.iteration + 1) as f64) };
                        }
                        for (func, distances) in ic
                            .discount_functions
                            .iter()
                            .zip(discounted_centralities.iter())
                        {
                            unsafe { add_f32(&distances[node], delta * func(ic.iteration + 1)) };
                        }
                    }
                }
            }

            if estimator_modified {
                // We keep track of modified estimators in the result. Note that we must
                // add the current node to the must-be-checked set for the next
                // local iteration if it is modified, as it might need a copy to
                // the result array at the next iteration.
                if ic.pre_local {
                    local_next_must_be_checked.push(node);
                }
                ic.next_modified.set(node, true, Ordering::Relaxed);

                if ic.systolic {
                    debug_assert!(transpose.is_some());
                    // In systolic computations we must keep track of
                    // which estimators must be checked on the next
                    // iteration. If we are preparing a local
                    // computation, we do this explicitly, by adding the
                    // predecessors of the current node to a set.
                    // Otherwise, we do this implicitly, by setting the
                    // corresponding entry in an array.

                    // SAFETY: ic.systolic is true, so transpose is Some
                    let transpose = unsafe { transpose.unwrap_unchecked() };
                    if ic.pre_local {
                        for succ in transpose.successors(node) {
                            local_next_must_be_checked.push(succ);
                        }
                    } else {
                        for succ in transpose.successors(node) {
                            ic.next_must_be_checked.set(succ, true, Ordering::Relaxed);
                        }
                    }
                }

                modified_estimators += 1;
            }

            // External stores start clean each iteration, so only modified
            // nodes need a write. In-memory (ping-pong) stores also need a
            // write for nodes modified in the previous iteration, because
            // the "next" array still contains stale data from two rounds ago.
            if estimator_modified || (!NS::EXTERNAL && curr_modified[node]) {
                // SAFETY: each node is accessed exactly once per iteration.
                unsafe {
                    next_state.set(node, next_estimator.as_ref());
                }
            }
        } else if !NS::EXTERNAL && curr_modified[node] {
            // Systolic unchecked: our value cannot have changed, but in
            // ping-pong mode the result array may not reflect our current
            // value if we were modified in the previous iteration.
            // SAFETY: each node is accessed exactly once per iteration.
            unsafe {
                next_state.set(node, prev_estimator);
            }
        }

        (visited_arcs, modified_estimators, scanned_arcs)
    }

    /// The parallel operations to be performed each iteration.
    ///
    /// # Arguments:
    /// * `graph` - the graph to analyze.
    /// * `transpose` - optionally, the transpose of `graph`. If [`None`], no
    ///   systolic iterations will be performed.
    /// * `curr_state` - the current state of the estimators.
    /// * `next_state` - the next state of the estimators (to be computed).
    /// * `ic` - the iteration context.
    /// * `curr_modified` - non-atomic view of the modified-estimator flags
    ///   from the previous iteration (read-only during the parallel phase).
    #[allow(clippy::too_many_arguments)]
    fn parallel_task(
        graph: &(impl RandomAccessGraph + Sync),
        transpose: Option<&(impl RandomAccessGraph + Sync)>,
        curr_state: &impl EstimatorArray<L>,
        next_state: &impl SyncOutputStore<L>,
        ic: &IterationContext<'_, G1, D>,
        curr_modified: &BitVec<&[usize]>,
        sum_of_dists: Option<&[SyncCell<f32>]>,
        sum_of_inv_dists: Option<&[SyncCell<f32>]>,
        discounted_centralities: &[&[SyncCell<f32>]],
        arc_pl: &mut impl ConcurrentProgressLog,
        broadcast_context: rayon::BroadcastContext,
    ) {
        let node_granularity = ic.node_granularity;
        let target_arcs = ((graph.num_arcs() as f64 * node_granularity as f64)
            / graph.num_nodes() as f64)
            .ceil() as u64;
        let do_centrality = sum_of_dists.is_some()
            || sum_of_inv_dists.is_some()
            || !ic.discount_functions.is_empty();
        let node_upper_limit = if ic.local {
            ic.local_checklist.len()
        } else {
            graph.num_nodes()
        };
        let mut visited_arcs = 0;
        let mut scanned_arcs = 0;
        let mut max_node_arcs = 0;
        let mut modified_estimators = 0;
        let arc_upper_limit = graph.num_arcs();

        // During standard iterations, cumulates the neighborhood function for the nodes scanned
        // by this thread. During systolic iterations, cumulates the *increase* of the
        // neighborhood function for the nodes scanned by this thread.
        let mut neighborhood_function_delta = KahanSum::new_with_value(0.0);
        let mut helper = curr_state.logic().new_helper();
        let logic = curr_state.logic();
        let mut next_estimator = logic.new_estimator();

        // SAFETY: each thread accesses only its own slot, indexed by
        // BroadcastContext::index, so no data race is possible.
        let local_next_must_be_checked =
            unsafe { &mut *ic.local_next_must_be_checked[broadcast_context.index()].get() };
        local_next_must_be_checked.clear();

        let local_batch =
            (broadcast_context.num_threads() * LOCAL_BATCH_PER_THREAD).max(LOCAL_BATCH_MIN);

        // Processes a node, accumulating statistics; a macro, rather than a
        // closure, because the type of the successors depends on the access
        // mode.
        macro_rules! process_node {
            ($node:expr, $successors:expr) => {{
                let (va, me, sa) = Self::process_node(
                    $node,
                    $successors,
                    transpose,
                    curr_state,
                    next_state,
                    ic,
                    curr_modified,
                    sum_of_dists,
                    sum_of_inv_dists,
                    discounted_centralities,
                    do_centrality,
                    &mut next_estimator,
                    &mut helper,
                    arc_pl,
                    &mut neighborhood_function_delta,
                    local_next_must_be_checked,
                );
                visited_arcs += va;
                modified_estimators += me;
                scanned_arcs += sa;
                max_node_arcs = max_node_arcs.max(sa);
            }};
        }

        loop {
            // Get work
            let (start, end) = if ic.local {
                // Claim a batch of checklist entries at once to amortize atomic
                // contention. The cursor may advance past `node_upper_limit`
                // when several threads race here; clamping `start` and
                // computing `end` from the clamped value (rather than from the
                // raw fetch return) keeps the processed range valid.
                let start = std::cmp::min(
                    ic.node_cursor.fetch_add(local_batch, Ordering::Relaxed),
                    node_upper_limit,
                );
                let end = std::cmp::min(start + local_batch, node_upper_limit);
                (start, end)
            } else {
                let mut arc_balanced_cursor = ic.arc_cursor.lock().unwrap();
                let (mut next_node, mut next_arc) = *arc_balanced_cursor;
                if next_node >= node_upper_limit {
                    (node_upper_limit, node_upper_limit)
                } else {
                    let start = next_node;
                    let target = next_arc + target_arcs;
                    if target >= arc_upper_limit {
                        next_node = node_upper_limit;
                    } else {
                        (next_node, next_arc) = ic.deg_cumul_func.succ(target).unwrap();
                    }
                    let end = next_node;
                    *arc_balanced_cursor = (next_node, next_arc);
                    (start, end)
                }
            };

            if start == node_upper_limit {
                break;
            }

            // Do work: local iterations use random access; non-local
            // iterations use sequential decoding via iter_from(), which is
            // much faster on compressed graphs, unless the iteration is
            // systolic and just a few nodes of the chunk must be checked.
            if ic.local {
                for &node in &ic.local_checklist[start..end] {
                    process_node!(node, || graph.successors(node));
                }
            } else if !ic.systolic
                || SEQ_SCAN_INV_FRAC * count_ones_in(&ic.must_be_checked, start..end) >= end - start
            {
                for_![(node, successors) in graph.iter_from(start).take(end - start) {
                    process_node!(node, || successors);
                }]
            } else {
                for node in start..end {
                    process_node!(node, || graph.successors(node));
                }
            }
        }

        local_next_must_be_checked.sort_unstable();
        local_next_must_be_checked.dedup();

        *ic.current_nf.lock().unwrap() += neighborhood_function_delta.sum();
        ic.visited_arcs.fetch_add(visited_arcs, Ordering::Relaxed);
        ic.scanned_arcs.fetch_add(scanned_arcs, Ordering::Relaxed);
        ic.max_node_arcs.fetch_max(max_node_arcs, Ordering::Relaxed);
        ic.modified_estimators
            .fetch_add(modified_estimators, Ordering::Relaxed);
    }

    /// Initializes HyperBall.
    fn init(&mut self, pl: &mut impl ProgressLog) -> Result<()> {
        pl.start("Initializing estimators...");

        let num_nodes = self.graph.num_nodes();

        if let Some(w) = &self.weight {
            pl.info(format_args!("Loading weights (sequential)..."));
            // All elements are distinct
            let mut element = 0;
            for (i, &node_weight) in w.iter().enumerate() {
                let mut estimator = self.curr_state.get_estimator_mut(i);
                estimator.clear();
                for _ in 0..node_weight {
                    estimator.add(element);
                    element += 1;
                }
            }
        } else {
            pl.info(format_args!("Initializing registers (parallel)..."));
            let sync_array = self.curr_state.as_sync_array();
            let logic = sync_array.logic();
            rayon::broadcast(|ctx| {
                let mut estimator = logic.new_estimator();
                let num_threads = rayon::current_num_threads();
                let chunk_size = num_nodes.div_ceil(num_threads);
                let start = ctx.index() * chunk_size;
                let end = (start + chunk_size).min(num_nodes);
                for i in start..end {
                    estimator.clear();
                    estimator.add(i);
                    // SAFETY: each thread writes to a disjoint set of nodes.
                    unsafe { sync_array.set(i, estimator.as_ref()) };
                }
            });
        }

        let ic = &mut self.iteration_context;
        ic.iteration = 0;
        ic.systolic = false;
        ic.local = false;
        ic.pre_local = false;
        ic.reset(
            self.granularity
                .node_granularity(self.graph.num_nodes(), Some(self.graph.num_arcs())),
        );

        pl.debug(format_args!("Initializing distances and centralities"));
        for values in self
            .sum_of_dists
            .iter_mut()
            .chain(self.sum_of_inv_dists.iter_mut())
            .chain(self.discounted_centralities.iter_mut())
        {
            values
                .par_iter_mut()
                .with_min_len(sux::RAYON_MIN_LEN)
                .for_each(|d| *d = 0.0);
        }

        // At radius 0 each ball contains exactly its own node--or, with
        // weights, as many elements as the node's weight--so the exact value
        // is used instead of the estimate of the freshly loaded counters.
        // Precision loss in the integer-to-float sums is irrelevant for an
        // estimate baseline.
        self.last = self.weight.map_or(self.graph.num_nodes() as f64, |w| {
            w.iter().map(|&x| x as f64).sum()
        });
        pl.debug(format_args!("Initializing neighborhood function"));
        self.neighborhood_function.clear();
        self.neighborhood_function.push(self.last);

        pl.debug(format_args!("Initializing modified estimators"));
        self.curr_modified.par_fill(true, Ordering::Relaxed);

        pl.done();

        Ok(())
    }
}

#[cfg(test)]
#[cfg(not(miri))]
mod test {
    use super::*;
    use card_est_array::traits::{EstimatorArray, MergeEstimator};
    use dsi_progress_logger::no_logs;
    use epserde::deser::{Deserialize, Flags};
    use webgraph::{
        prelude::{BvGraph, DCF},
        traits::SequentialLabeling,
    };

    /// Generates a parallel-vs-sequential HyperBall comparison test on
    /// cnr-2000.
    ///
    /// `$make` receives the graph, its transpose, its DCF, and its number of
    /// nodes, and returns a [`HyperBall`] and a copy of its estimation logic.
    /// If `next_state` is specified, the next state is compared, too (this is
    /// not possible with external output stores). The macro is needed because
    /// the backend word type (`usize` vs `u8`) differs between `HyperLogLog`
    /// and `HyperLogLog8`, preventing a single generic function.
    macro_rules! cnr_2000_test {
        ($name:ident, $make:expr $(, $next_state:ident)?) => {
            #[cfg_attr(feature = "slow_tests", test)]
            #[cfg_attr(not(feature = "slow_tests"), allow(dead_code))]
            fn $name() -> Result<()> {
                #[cfg(target_pointer_width = "64")]
                let basename = "../data/cnr-2000";
                #[cfg(not(target_pointer_width = "64"))]
                let basename = "../data/cnr-2000_32/cnr-2000";

                #[cfg(target_pointer_width = "64")]
                let basename_t = "../data/cnr-2000-t";
                #[cfg(not(target_pointer_width = "64"))]
                let basename_t = "../data/cnr-2000_32/cnr-2000-t";

                let graph = BvGraph::with_basename(basename).load()?;
                let transpose = BvGraph::with_basename(basename_t).load()?;
                let deg_cumul_func =
                    unsafe { DCF::load_mmap(basename.to_owned() + ".dcf", Flags::empty()) }?;
                let num_nodes = graph.num_nodes();

                let (mut hyperball, logic) =
                    ($make)(&graph, &transpose, deg_cumul_func.uncase(), num_nodes)?;

                // Sequential reference implementation
                let mut seq_curr = SliceEstimatorArray::new(logic.clone(), num_nodes);
                let mut seq_next = SliceEstimatorArray::new(logic, num_nodes);
                for i in 0..num_nodes {
                    seq_curr.get_estimator_mut(i).add(&i);
                }

                let mut modified_estimators = num_nodes as u64;
                hyperball.init(no_logs![])?;

                while modified_estimators != 0 {
                    hyperball.iterate(no_logs![])?;

                    for i in 0..num_nodes {
                        let mut estimator = seq_next.get_estimator_mut(i);
                        estimator.set(seq_curr.get_backend(i));
                        for succ in graph.successors(i) {
                            estimator.merge(seq_curr.get_backend(succ));
                        }
                    }
                    std::mem::swap(&mut seq_curr, &mut seq_next);

                    modified_estimators = hyperball
                        .iteration_context
                        .modified_estimators
                        .load(Ordering::Relaxed);

                    // Compare per-node backends
                    for i in 0..num_nodes {
                        $(
                            assert_eq!(
                                hyperball.$next_state.get_backend(i),
                                seq_next.get_backend(i),
                                "next_state mismatch at node {i}"
                            );
                        )?
                        assert_eq!(
                            hyperball.curr_state.get_backend(i),
                            seq_curr.get_backend(i),
                            "curr_state mismatch at node {i}"
                        );
                    }
                }

                Ok(())
            }
        };
    }

    cnr_2000_test!(
        test_cnr_2000,
        |graph, transpose, dcf, n| {
            let logic = HyperLogLogBuilder::new(n)
                .log2_num_regs(6)
                .build::<usize>()?;
            let hb = HyperBallBuilder::with_transpose(
                graph,
                transpose,
                dcf,
                SliceEstimatorArray::new(logic.clone(), n),
                SliceEstimatorArray::new(logic.clone(), n),
            )
            .build(no_logs![]);
            Ok::<_, anyhow::Error>((hb, logic))
        },
        next_state
    );

    cnr_2000_test!(
        test_cnr_2000_hll8,
        |graph, transpose, dcf, n| {
            let logic = HyperLogLog8Builder::new().log2_num_regs(6).build::<usize>();
            let hb = HyperBallBuilder::with_transpose(
                graph,
                transpose,
                dcf,
                SliceEstimatorArray::new(logic.clone(), n),
                SliceEstimatorArray::new(logic.clone(), n),
            )
            .build(no_logs![]);
            Ok::<_, anyhow::Error>((hb, logic))
        },
        next_state
    );

    cnr_2000_test!(test_cnr_2000_external, |graph, transpose, dcf, n| {
        let logic = HyperLogLogBuilder::new(n)
            .log2_num_regs(6)
            .build_hasher(Xxh3BuildHasher::new(0))
            .build::<usize>()?;
        let hb =
            HyperBallBuilder::with_hyper_log_log_external(graph, Some(transpose), dcf, 6, None, 0)?
                .build(no_logs![]);
        Ok::<_, anyhow::Error>((hb, logic))
    });

    cnr_2000_test!(test_cnr_2000_hll8_external, |graph, transpose, dcf, _n| {
        let logic = HyperLogLog8Builder::new()
            .log2_num_regs(6)
            .build_hasher(Xxh3BuildHasher::new(0))
            .build::<usize>();
        let hb = HyperBallBuilder::with_hyper_log_log8_external(
            graph,
            Some(transpose),
            dcf,
            6,
            None,
            0,
        )?
        .build(no_logs![]);
        Ok::<_, anyhow::Error>((hb, logic))
    });

    /// Checks the count of ones in a range of positions against a bit-by-bit
    /// count, in particular when the range starts or ends at a word boundary.
    #[test]
    fn test_count_ones_in() {
        const LEN: usize = 300;
        let bits = AtomicBitVec::new(LEN);
        for i in (0..LEN).filter(|i| i % 3 == 0 || i % 7 == 0) {
            bits.set(i, true, Ordering::Relaxed);
        }
        let ends = [
            0, 1, 5, 63, 64, 65, 100, 127, 128, 129, 192, 255, 256, 299, 300,
        ];
        for start in ends {
            for end in ends.into_iter().filter(|&end| end >= start) {
                assert_eq!(
                    count_ones_in(&bits, start..end),
                    (start..end).filter(|&i| bits[i]).count(),
                    "start = {start}, end = {end}"
                );
            }
        }
    }

    /// A graph counting the successor lists obtained by random access.
    struct CountingGraph {
        graph: webgraph::graphs::vec_graph::VecGraph,
        random_accesses: AtomicUsize,
    }

    impl SequentialLabeling for CountingGraph {
        type Label = usize;
        type Lender<'node>
            = <webgraph::graphs::vec_graph::VecGraph as SequentialLabeling>::Lender<'node>
        where
            Self: 'node;

        fn num_nodes(&self) -> usize {
            self.graph.num_nodes()
        }

        fn get_num_arcs(&self) -> Option<u64> {
            self.graph.get_num_arcs()
        }

        fn iter_from(&self, from: usize) -> Self::Lender<'_> {
            self.graph.iter_from(from)
        }
    }

    impl webgraph::traits::SequentialGraph for CountingGraph {}

    impl webgraph::traits::RandomAccessLabeling for CountingGraph {
        type Labels<'succ>
            = <webgraph::graphs::vec_graph::VecGraph as webgraph::traits::RandomAccessLabeling>::Labels<'succ>
        where
            Self: 'succ;

        fn num_arcs(&self) -> u64 {
            webgraph::traits::RandomAccessLabeling::num_arcs(&self.graph)
        }

        fn labels(&self, node_id: usize) -> Self::Labels<'_> {
            self.random_accesses.fetch_add(1, Ordering::Relaxed);
            webgraph::traits::RandomAccessLabeling::labels(&self.graph, node_id)
        }

        fn outdegree(&self, node_id: usize) -> usize {
            webgraph::traits::RandomAccessLabeling::outdegree(&self.graph, node_id)
        }
    }

    impl RandomAccessGraph for CountingGraph {}

    /// Checks that in systolic iterations a chunk of nodes is scanned
    /// sequentially when all its nodes must be checked, that otherwise only
    /// the nodes to check are accessed, randomly, when they are few, and that
    /// the result is the same as that of a sequential computation.
    #[test]
    #[cfg(not(miri))]
    fn test_systolic_random_access() -> Result<()> {
        use webgraph::graphs::vec_graph::VecGraph;
        // A clique with a long path leading to it: the estimators of the
        // nodes of the path keep changing for many iterations, and the
        // graph is so dense that no iteration is local
        const CLIQUE: usize = 50;
        const PATH: usize = 40;
        const N: usize = CLIQUE + PATH;
        let arcs: Vec<(usize, usize)> = (0..CLIQUE)
            .flat_map(|x| (0..CLIQUE).filter(move |&y| y != x).map(move |y| (x, y)))
            .chain((CLIQUE..N).map(|x| (x, x - 1)))
            .collect();
        let graph = CountingGraph {
            graph: VecGraph::from_arcs(arcs.iter().copied()),
            random_accesses: AtomicUsize::new(0),
        };
        let transpose = VecGraph::from_arcs(arcs.iter().map(|&(x, y)| (y, x)));
        let deg_cumul_func = graph.graph.build_dcf();

        // With a single thread the granularity is not adapted, so the chunks
        // are the same at every iteration: arc balancing gives two chunks of
        // 17 nodes of the clique, and a chunk with the remaining nodes
        let pool = rayon::ThreadPoolBuilder::new().num_threads(1).build()?;
        pool.install(|| {
            let logic = HyperLogLogBuilder::new(N)
                .log2_num_regs(6)
                .build::<usize>()?;
            let mut hyperball = HyperBallBuilder::with_transpose(
                &graph,
                &transpose,
                &deg_cumul_func,
                SliceEstimatorArray::new(logic.clone(), N),
                SliceEstimatorArray::new(logic.clone(), N),
            )
            .granularity(Granularity::Nodes(30))
            .build(no_logs![]);

            // Sequential reference implementation
            let mut seq_curr = SliceEstimatorArray::new(logic.clone(), N);
            let mut seq_next = SliceEstimatorArray::new(logic, N);
            for i in 0..N {
                seq_curr.get_estimator_mut(i).add(&i);
            }

            hyperball.init(no_logs![])?;

            let mut all_checked = 0;
            let mut few_checked = 0;
            loop {
                let prev_random_accesses = graph.random_accesses.load(Ordering::Relaxed);
                hyperball.iterate(no_logs![])?;
                let random_accesses =
                    graph.random_accesses.load(Ordering::Relaxed) - prev_random_accesses;
                let ic = &hyperball.iteration_context;
                assert!(!ic.local);

                if ic.systolic {
                    // The nodes that had to be checked in this iteration
                    let checked = ic.next_must_be_checked.count_ones();
                    // Nodes that must not be checked are never accessed
                    assert!(random_accesses <= checked);
                    if checked == N {
                        assert_eq!(random_accesses, 0);
                        all_checked += 1;
                    } else if 0 < checked && checked <= 4 {
                        // Less than a fourth of the smallest chunk
                        assert_eq!(random_accesses, checked);
                        few_checked += 1;
                    }
                } else {
                    assert_eq!(random_accesses, 0);
                }

                for i in 0..N {
                    let mut estimator = seq_next.get_estimator_mut(i);
                    estimator.set(seq_curr.get_backend(i));
                    for succ in graph.graph.successors(i) {
                        estimator.merge(seq_curr.get_backend(succ));
                    }
                }
                std::mem::swap(&mut seq_curr, &mut seq_next);

                for i in 0..N {
                    assert_eq!(
                        hyperball.curr_state.get_backend(i),
                        seq_curr.get_backend(i),
                        "curr_state mismatch at node {i}"
                    );
                }
                if ic.modified_estimators.load(Ordering::Relaxed) == 0 {
                    break;
                }
            }

            // Both cases happened
            assert_eq!(all_checked, 1);
            assert!(few_checked >= 4, "few_checked = {few_checked}");
            Ok(())
        })
    }

    #[test]
    #[cfg(not(miri))]
    fn test_rejects_mismatched_transpose() -> Result<()> {
        use webgraph::graphs::vec_graph::VecGraph;
        // Regression: the high-level constructors accepted a transpose with
        // a different number of nodes/arcs, panicking or silently skipping
        // nodes only once systolic iterations started.
        let graph = VecGraph::from_arcs([(0, 1), (1, 2)]);
        let deg_cumul_func = graph.build_dcf();

        let wrong_nodes = VecGraph::empty(1);
        assert!(
            HyperBallBuilder::with_hyper_log_log(
                &graph,
                Some(&wrong_nodes),
                &deg_cumul_func,
                6,
                None,
                0
            )
            .is_err()
        );

        let wrong_arcs = VecGraph::from_arcs([(1, 0), (2, 1), (2, 0)]);
        assert!(
            HyperBallBuilder::with_hyper_log_log(
                &graph,
                Some(&wrong_arcs),
                &deg_cumul_func,
                6,
                None,
                0
            )
            .is_err()
        );
        Ok(())
    }

    /// Checks that the neighborhood function is the same with and without the
    /// transpose when an iteration run in pre-local mode modifies so many
    /// estimators that the next iteration is not systolic.
    #[test]
    #[cfg(not(miri))]
    fn test_standard_iteration_after_pre_local() -> Result<()> {
        use webgraph::graphs::vec_graph::VecGraph;
        // A path, and many nodes pointing at its start: the estimators of the
        // latter change all together, one iteration after that of the start of
        // the path, which does not change at every iteration because estimators
        // are approximate
        const PATH: usize = 60;
        const N: usize = PATH + 2000;
        let arcs: Vec<(usize, usize)> = (1..PATH)
            .map(|x| (x - 1, x))
            .chain((PATH..N).map(|x| (x, 0)))
            .collect();
        let graph = VecGraph::from_arcs(arcs.iter().copied());
        let transpose = VecGraph::from_arcs(arcs.iter().map(|&(x, y)| (y, x)));
        let deg_cumul_func = graph.build_dcf();

        let mut hyperball = HyperBallBuilder::with_hyper_log_log(
            &graph,
            None::<&VecGraph>,
            &deg_cumul_func,
            6,
            None,
            0,
        )?
        .build(no_logs![]);
        hyperball.run_until_done(no_logs![])?;
        let expected = hyperball.neighborhood_function()?;

        macro_rules! check {
            ($make:ident) => {
                let mut hyperball =
                    HyperBallBuilder::$make(&graph, Some(&transpose), &deg_cumul_func, 6, None, 0)?
                        .build(no_logs![]);
                hyperball.init(no_logs![])?;
                let mut transitions = 0;
                loop {
                    let prev_pre_local = hyperball.iteration_context.pre_local;
                    hyperball.iterate(no_logs![])?;
                    let ic = &hyperball.iteration_context;
                    transitions += (prev_pre_local && !ic.systolic) as usize;
                    if ic.modified_estimators.load(Ordering::Relaxed) == 0 {
                        break;
                    }
                }
                assert!(transitions > 0);

                let actual = hyperball.neighborhood_function()?;
                assert_eq!(actual.len(), expected.len());
                for (t, (a, e)) in actual.iter().zip(expected).enumerate() {
                    assert!((a - e).abs() <= 1e-9 * e, "{a} != {e} at distance {t}");
                }
            };
        }

        check!(with_hyper_log_log);
        check!(with_hyper_log_log_external);
        Ok(())
    }

    #[test]
    #[cfg(not(miri))]
    fn test_weighted_nf_baseline() -> Result<()> {
        use webgraph::graphs::vec_graph::VecGraph;
        // Regression: with weights, the radius-0 neighborhood function was
        // seeded with the number of nodes instead of the total weight, which
        // is the exact number of elements loaded into the counters.
        let graph = VecGraph::empty(2);
        let deg_cumul_func = graph.build_dcf();
        let weights = [10usize, 0];
        let mut hb = HyperBallBuilder::with_hyper_log_log(
            &graph,
            None::<&VecGraph>,
            &deg_cumul_func,
            6,
            Some(&weights),
            0,
        )?
        .build(no_logs![]);
        hb.run_until_done(no_logs![])?;
        let nf = hb.neighborhood_function()?;
        assert_eq!(nf[0], 10.0);
        Ok(())
    }

    /// Checks that the registers of the estimators depend on the seed, and are
    /// the same in different runs with the same seed, with and without weights.
    #[test]
    #[cfg(not(miri))]
    fn test_seed() -> Result<()> {
        use webgraph::graphs::vec_graph::VecGraph;
        // A cycle
        const N: usize = 100;
        let graph = VecGraph::from_arcs((0..N).map(|x| (x, (x + 1) % N)));
        let deg_cumul_func = graph.build_dcf();
        let weights = [3; N];

        macro_rules! check {
            ($make:ident) => {
                for weights in [None, Some(weights.as_slice())] {
                    let registers = |seed| {
                        let mut hyperball = HyperBallBuilder::$make(
                            &graph,
                            None::<&VecGraph>,
                            &deg_cumul_func,
                            6,
                            weights,
                            seed,
                        )?
                        .build(no_logs![]);
                        hyperball.run_until_done(no_logs![])?;
                        Ok::<_, anyhow::Error>(
                            (0..N)
                                .map(|i| hyperball.curr_state.get_backend(i).to_vec())
                                .collect::<Vec<_>>(),
                        )
                    };
                    assert_eq!(registers(0)?, registers(0)?);
                    assert_ne!(registers(0)?, registers(1)?);
                }
            };
        }

        check!(with_hyper_log_log);
        check!(with_hyper_log_log8);
        check!(with_hyper_log_log_external);
        check!(with_hyper_log_log8_external);
        Ok(())
    }

    #[test]
    #[cfg(not(miri))]
    fn test_zero_node_graph() -> Result<()> {
        use webgraph::graphs::vec_graph::VecGraph;
        let graph = VecGraph::empty(0);
        let deg_cumul_func = graph.build_dcf();

        // Regression: building HyperBall with HyperLogLog8 counters for a
        // 0-node graph panicked while probing the size of estimator
        // backend 0.
        let mut hb = HyperBallBuilder::with_hyper_log_log8(
            &graph,
            None::<&VecGraph>,
            &deg_cumul_func,
            6,
            None,
            0,
        )?
        .build(no_logs![]);
        hb.run_until_done(no_logs![])?;

        // Regression: the HyperLogLog constructors panicked inside the
        // counter builder (which requires a positive element bound) instead
        // of returning an error.
        assert!(
            HyperBallBuilder::with_hyper_log_log(
                &graph,
                None::<&VecGraph>,
                &deg_cumul_func,
                6,
                None,
                0
            )
            .is_err()
        );

        // Same clean error for all-zero weights and the external variant.
        let weighted_graph = VecGraph::from_arcs([(0, 1)]);
        let weighted_dcf = weighted_graph.build_dcf();
        assert!(
            HyperBallBuilder::with_hyper_log_log(
                &weighted_graph,
                None::<&VecGraph>,
                &weighted_dcf,
                6,
                Some(&[0, 0]),
                0
            )
            .is_err()
        );
        assert!(
            HyperBallBuilder::with_hyper_log_log_external(
                &graph,
                None::<&VecGraph>,
                &deg_cumul_func,
                6,
                None,
                0
            )
            .is_err()
        );
        // A weight sum overflowing usize is a clean error, too.
        assert!(
            HyperBallBuilder::with_hyper_log_log(
                &weighted_graph,
                None::<&VecGraph>,
                &weighted_dcf,
                6,
                Some(&[usize::MAX, 1]),
                0
            )
            .is_err()
        );
        Ok(())
    }

    #[test]
    #[cfg(not(miri))]
    fn test_run_with_more_threads_than_build() -> Result<()> {
        use webgraph::graphs::vec_graph::VecGraph;
        // Regression: the per-thread lists of the local iterations were
        // allocated by `build` for the threads of the pool current at that
        // time, so running in a pool with more threads panicked with an
        // index out of bounds.
        const N: usize = 5;
        let arcs = [
            (0, 1),
            (0, 2),
            (0, 3),
            (1, 2),
            (1, 3),
            (2, 3),
            (2, 4),
            (3, 1),
        ];
        let graph = VecGraph::from_arcs(arcs);
        let transpose = VecGraph::from_arcs(arcs.iter().map(|&(x, y)| (y, x)));
        let deg_cumul_func = graph.build_dcf();
        let logic = HyperLogLogBuilder::new(N)
            .log2_num_regs(6)
            .build::<usize>()?;
        let make = || {
            HyperBallBuilder::with_transpose(
                &graph,
                &transpose,
                &deg_cumul_func,
                SliceEstimatorArray::new(logic.clone(), N),
                SliceEstimatorArray::new(logic.clone(), N),
            )
            .build(no_logs![])
        };

        let mut expected = make();
        expected.run_until_done(no_logs![])?;

        // The same instance, in a larger and then in a smaller pool
        let mut hyperball = make();
        for num_threads in [rayon::current_num_threads() + 1, 1] {
            let pool = rayon::ThreadPoolBuilder::new()
                .num_threads(num_threads)
                .build()?;
            pool.install(|| hyperball.run_until_done(no_logs![]))?;

            for i in 0..N {
                assert_eq!(
                    hyperball.curr_state.get_backend(i),
                    expected.curr_state.get_backend(i),
                    "mismatch at node {i} with {num_threads} threads"
                );
            }
        }
        Ok(())
    }

    /// Generates a test comparing the results of HyperBall with an in-memory
    /// and with an external output store, built by the given constructors.
    macro_rules! spill_store_test {
        ($name:ident, $mem:ident, $ext:ident, $seed:expr) => {
            #[test]
            #[cfg(not(miri))]
            fn $name() -> Result<()> {
                use webgraph::graphs::vec_graph::VecGraph;
                let graph = VecGraph::from_arcs([(0, 1), (1, 2), (2, 0), (1, 3)]);
                let deg_cumul_func = graph.build_dcf();

                let mut hb_mem = HyperBallBuilder::$mem(
                    &graph,
                    None::<&VecGraph>,
                    &deg_cumul_func,
                    6,
                    None,
                    $seed,
                )?
                .build(no_logs![]);
                let mut hb_ext = HyperBallBuilder::$ext(
                    &graph,
                    None::<&VecGraph>,
                    &deg_cumul_func,
                    6,
                    None,
                    $seed,
                )?
                .build(no_logs![]);

                hb_mem.run_until_done(no_logs![])?;
                hb_ext.run_until_done(no_logs![])?;

                let nf_mem = hb_mem.neighborhood_function()?;
                let nf_ext = hb_ext.neighborhood_function()?;

                assert_eq!(nf_mem.len(), nf_ext.len());
                for (m, e) in nf_mem.iter().zip(nf_ext.iter()) {
                    assert!(
                        (m - e).abs() < 1e-6,
                        "neighborhood function mismatch: {m} vs {e}"
                    );
                }

                for i in 0..graph.num_nodes() {
                    assert_eq!(
                        hb_mem.curr_state.get_backend(i),
                        hb_ext.curr_state.get_backend(i),
                        "backend mismatch at node {i}"
                    );
                }

                Ok(())
            }
        };
    }

    spill_store_test!(
        test_spill_store_vs_in_memory,
        with_hyper_log_log,
        with_hyper_log_log_external,
        0
    );

    spill_store_test!(
        test_spill_store_hll8,
        with_hyper_log_log8,
        with_hyper_log_log8_external,
        42
    );
}
