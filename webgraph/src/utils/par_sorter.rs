/*
 * SPDX-FileCopyrightText: 2025-2026 Inria
 * SPDX-FileCopyrightText: 2025 Sebastiano Vigna
 * SPDX-FileCopyrightText: 2025 Tommaso Fontana
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

//! Parallel external sorting of (labeled) pairs of nodes.
//!
//! A [`ParSorter`] sorts pairs of nodes, possibly labeled, that do not
//! necessarily fit in memory, returning a [`ParSortedLabeledGraph`].
//!
//! The algorithm implemented in this module is a derivation of one developed
//! by Valentin Lorentz. It circumvents the bottleneck of merging sorted batches
//! and then partitioning them for parallel compression by building an already
//! partitioned result. Each thread writes the pairs it receives to disk as
//! sorted runs. When all pairs are sorted, the boundaries of a [settable number
//! of partitions] are chosen so that each partition contains about the same
//! number of pairs, and the iterator on each partition merges the pairs of each
//! run that fall in it. At that point the resulting graph can be used directly
//! for parallel compression, without ever building a globally merged list of
//! pairs. Merging happens in parallel in the iterators on the partitions.
//!
//! The pairs to sort can be provided in three ways:
//!
//! - by a [sequence of iterators], each of which is consumed by a thread; for
//!   example, when transposing or permuting a [splittable] graph one obtains
//!   such a sequence. If the iterators return very different numbers of pairs,
//!   the threads that finish first will remain idle: when sorting a graph,
//!   splitting it by arcs rather than by nodes avoids the problem;
//!
//! - by a [parallel iterator]; for example, when reading a graph from a file
//!   containing an arc list one typically is able to produce a parallel
//!   iterator of (labeled) pairs of nodes;
//!
//! - by a [single iterator], which is consumed by the current thread.
//!
//! In the first two cases each thread sorts its batches by itself, as the other
//! threads are sorting theirs; in the last one, each batch is sorted in
//! parallel.
//!
//! Parallelism is controlled via the current Rayon thread pool. Please
//! [install] a custom pool if you want to customize the parallelism. By
//! default the number of partitions is [`PARTITIONS_PER_THREAD`] times the
//! number of threads: the cost of processing a partition is not proportional
//! to its number of pairs, and with several partitions per thread the
//! threads that finish their partitions early take further partitions.
//!
//! The [memory budget] is divided among the threads, each of which sorts its
//! pairs in a buffer of the resulting size. The default budget is not
//! necessarily the best choice: larger buffers mean fewer runs to merge, but
//! beyond some point they no longer make the sort faster, and they can make it
//! slower. If performance matters, take some measurements with smaller
//! budgets.
//!
//! Usually, there is no need to use a [`ParSorter`] directly: the methods of
//! [`ParSortedGraph`] and [`ParSortedLabeledGraph`], and those of the
//! [configurations] they return, provide a simpler interface that uses
//! [`GroupedGapsCodec`] to write batches to disk. The purpose of this module is
//! to make it possible to use a different [`BatchCodec`].
//!
//! [settable number of partitions]: ParSorter::num_partitions
//! [sequence of iterators]: ParSorter::par_sort_pair_iters
//! [parallel iterator]: ParSorter::par_sort_pairs
//! [single iterator]: ParSorter::sort_pairs
//! [memory budget]: ParSorter::memory_usage
//! [install]: rayon::ThreadPool::install
//! [splittable]: crate::traits::SplitLabeling
//! [`ParSortedGraph`]: crate::graphs::par_sorted_graph::ParSortedGraph
//! [configurations]: crate::graphs::par_sorted_graph::ParSortedGraphConf
//! [`GroupedGapsCodec`]: crate::utils::grouped_gaps::GroupedGapsCodec

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use anyhow::{Context, Result, ensure};
use crossbeam_queue::SegQueue;
use dsi_progress_logger::ProgressLog;
use rayon::prelude::*;
use tempfile::TempDir;

use super::MemoryUsage;
use super::batch_codec::{par_sort_batch, sort_batch};
use super::kmerge_iters::KMergeIters;
use crate::graphs::par_sorted_graph::ParSortedLabeledGraph;
use crate::traits::SortedIterator;
use crate::utils::{BatchCodec, BatchFile, BatchFileWriter, BatchIter, CodecIter};

/// The iterators on the partitions of the graphs returned by a [`ParSorter`]
/// using a codec of type `C`.
///
/// Each iterator merges the pairs of the sorted runs that fall in its
/// partition. The temporary directory containing the runs is removed when the
/// last iterator is dropped.
pub type PartitionIter<C> = KMergeIters<
    RunIter<CodecIter<C>>,
    <C as BatchCodec>::State,
    <C as BatchCodec>::Policy,
    Arc<BatchDir>,
>;

/// Sorts in parallel externally (labeled) pairs of nodes, returning a
/// [`ParSortedLabeledGraph`].
///
/// Pairs are written to disk in sorted batches using a [`BatchCodec`], which
/// specifies also, by means of its [merge policy], what happens to repeated
/// pairs. The batches are stored in temporary files, which are memory-mapped.
///
/// See the [module documentation] for more details. If you do not need a
/// specific codec, use [`ParSortedGraph`] or [`ParSortedLabeledGraph`], which
/// have a simpler interface.
///
/// # Examples
///
/// In this example we sort some labeled pairs using a [`GapsCodec`]:
///
/// ```
/// # if cfg!(miri) { return Ok::<(), Box<dyn std::error::Error>>(()); }
/// # use dsi_bitstream::traits::NE;
/// # use dsi_progress_logger::no_logs;
/// # use rayon::prelude::*;
/// # use std::convert::Infallible;
/// # use webgraph::traits::FixedWidth;
/// # use webgraph::utils::ParSorter;
/// # use webgraph::utils::gaps::GapsCodec;
/// let pairs = [((1, 3), 5), ((3, 2), 0), ((2, 1), 7), ((1, 0), 2), ((0, 4), 1)];
///
/// let sorted = ParSorter::new(5).num_partitions(2).par_sort_pairs(
///     GapsCodec::<NE, FixedWidth<u8>, FixedWidth<u8>>::default(),
///     pairs.into_par_iter().map(Ok::<_, Infallible>),
///     no_logs![],
/// )?;
///
/// // The boundaries are chosen after sorting, so that the partitions
/// // contain about the same number of pairs
/// let (boundaries, iters) = sorted.into_parts();
/// assert_eq!(boundaries.len(), 3);
/// assert_eq!(boundaries[0], 0);
/// assert_eq!(boundaries[2], 5);
///
/// let collected: Vec<_> = iters.into_iter().flatten().collect();
/// assert_eq!(
///     collected,
///     [((0, 4), 1), ((1, 0), 2), ((1, 3), 5), ((2, 1), 7), ((3, 2), 0)]
/// );
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
///
/// [merge policy]: crate::utils::merge_policy
/// [module documentation]: self
/// [`ParSortedGraph`]: crate::graphs::par_sorted_graph::ParSortedGraph
/// [`GapsCodec`]: crate::utils::gaps::GapsCodec
#[derive(Debug, Clone)]
pub struct ParSorter {
    num_nodes: usize,
    num_partitions: usize,
    memory_usage: Option<MemoryUsage>,
}

impl ParSorter {
    /// Creates a new [`ParSorter`] for pairs of nodes smaller than the given
    /// number of nodes.
    ///
    /// The methods [`num_partitions`] and [`memory_usage`] can be used to
    /// customize the instance.
    ///
    /// [`num_partitions`]: ParSorter::num_partitions
    /// [`memory_usage`]: ParSorter::memory_usage
    pub fn new(num_nodes: usize) -> Self {
        Self {
            num_nodes,
            num_partitions: rayon::current_num_threads() * PARTITIONS_PER_THREAD,
            memory_usage: None,
        }
    }

    /// How many partitions to split the nodes into.
    ///
    /// This is the number of lenders of the resulting graph. The boundaries of
    /// the partitions are chosen after sorting, so that each partition contains
    /// about the same number of pairs.
    ///
    /// Defaults to [`PARTITIONS_PER_THREAD`] times
    /// [`rayon::current_num_threads`].
    ///
    /// # Panics
    ///
    /// This method will panic if `num_partitions` is zero.
    pub const fn num_partitions(self, num_partitions: usize) -> Self {
        assert!(num_partitions > 0, "num_partitions must be positive");
        Self {
            num_partitions,
            ..self
        }
    }

    /// How much memory to use for in-memory sorts.
    ///
    /// The memory is divided among the threads, each of which sorts its
    /// pairs in a buffer of the resulting size. Larger values reduce the
    /// number of runs to merge but consume linearly more memory, and
    /// beyond some point they no longer make the sort faster, and they
    /// can make it slower. The default is the default of
    /// [`MemoryUsage`], which is not necessarily the best choice: if
    /// performance matters, take some measurements with smaller values.
    pub const fn memory_usage(self, memory_usage: MemoryUsage) -> Self {
        Self {
            memory_usage: Some(memory_usage),
            ..self
        }
    }

    /// Sorts the labeled pairs returned by an iterator.
    ///
    /// The iterator is consumed by the current thread, but each batch is sorted
    /// in parallel.
    pub fn sort_pairs<C: BatchCodec, E: Into<anyhow::Error>>(
        &self,
        batch_codec: C,
        pairs: impl IntoIterator<Item = Result<((usize, usize), C::Label), E>>,
        pl: &mut impl ProgressLog,
    ) -> Result<ParSortedLabeledGraph<PartitionIter<C>>> {
        let sorter = self.sorter(batch_codec, None)?;
        sorter.start(pl);

        let mut buffer = sorter.buffers(0);
        for pair in pairs {
            sorter.push(&mut buffer, pair.map_err(Into::into)?, pl)?;
        }
        let runs = sorter.finish(&mut buffer, pl)?;
        pl.done();

        sorter.into_sorted_graph(runs)
    }

    /// Sorts the labeled pairs returned by a sequence of iterators in parallel.
    ///
    /// Each iterator is consumed by a thread.
    pub fn par_sort_pair_iters<C: BatchCodec>(
        &self,
        batch_codec: C,
        iters: impl IntoIterator<
            Item: IntoIterator<Item = ((usize, usize), C::Label), IntoIter: Send> + Send,
            IntoIter: Send,
        >,
        pl: &mut impl ProgressLog,
    ) -> Result<ParSortedLabeledGraph<PartitionIter<C>>> {
        let sorter = self.sorter(batch_codec, Some(rayon::current_num_threads()))?;
        let mut pl = pl.concurrent();
        sorter.start(&mut pl);

        // Each iterator is sorted by a thread in its own runs
        let runs = iters
            .into_iter()
            .enumerate()
            .par_bridge()
            .map_init(
                || pl.clone(),
                |pl, (block_id, pairs)| {
                    let mut buffer = sorter.buffers(block_id);
                    for pair in pairs {
                        sorter.push(&mut buffer, pair, pl)?;
                    }
                    sorter.finish(&mut buffer, pl)
                },
            )
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .flatten()
            .collect();
        pl.done();

        sorter.into_sorted_graph(runs)
    }

    /// Sorts the labeled pairs returned by a parallel iterator.
    pub fn par_sort_pairs<C: BatchCodec, E: Into<anyhow::Error>>(
        &self,
        batch_codec: C,
        pairs: impl ParallelIterator<Item = Result<((usize, usize), C::Label), E>>,
        pl: &mut impl ProgressLog,
    ) -> Result<ParSortedLabeledGraph<PartitionIter<C>>> {
        let sorter = self.sorter(batch_codec, Some(rayon::current_num_threads()))?;
        let mut pl = pl.concurrent();
        sorter.start(&mut pl);

        let worker_id = AtomicUsize::new(0);
        let sorter_thread_states = Arc::new(SegQueue::<SorterThreadState<C>>::new());

        pairs
            .try_for_each_init(
                // Rayon calls this initializer on every sequential iterator inside
                // the parallel iterator. Depending on how the parallel iterator was
                // constructed (and if IndexedParallelIterator::with_min_len was not
                // used) this can result in lots of:
                //
                // * tiny iterators, and we don't want to create as many tiny
                // BatchIterators because that's extremely inefficient.
                //
                // * unsorted buffers with batch_size as capacity, but are
                // mostly empty and sit in memory until we flush them
                //
                // Thus, we keep the SorterThreadStates in a queue: each
                // sequential iterator pops one (or creates one if the queue is
                // empty) and pushes it back when it is done, so the states
                // are reused across iterators.
                || {
                    let mut state =
                        sorter_thread_states
                            .pop()
                            .unwrap_or_else(|| SorterThreadState {
                                buffers: sorter.buffers(worker_id.fetch_add(1, Ordering::Relaxed)),
                                queue: None,
                            });

                    // So it adds itself back to the queue when dropped
                    state.queue = Some(Arc::clone(&sorter_thread_states));
                    (pl.clone(), state)
                },
                |(pl, state), pair| -> Result<()> {
                    sorter.push(&mut state.buffers, pair.map_err(Into::into)?, pl)
                },
            )
            .inspect_err(|_| {
                // SorterThreadState panics when dropped while holding data, so we have to explicitly
                // clear it before returning an error
                while let Some(mut sorter_thread_state) = sorter_thread_states.pop() {
                    sorter_thread_state.buffers.clear();
                }
            })?;

        // Take the buffers out of the states, so that, if a flush fails, the
        // buffers that are dropped unflushed are not in a state, whose drop
        // would panic
        let buffers: Vec<SortBuffer<C>> = std::iter::repeat(())
            .map_while(|()| sorter_thread_states.pop())
            .map(|mut state| std::mem::take(&mut state.buffers))
            .collect();

        // Flush the remaining buffers and collect the runs of all threads
        let runs = buffers
            .into_par_iter()
            .map_with(pl.clone(), |pl, mut buffers| {
                sorter.finish(&mut buffers, pl)
            })
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .flatten()
            .collect();
        pl.done();

        sorter.into_sorted_graph(runs)
    }

    /// Returns a [`Sorter`] with the parameters of this instance, using the
    /// given number of sorting threads, or `None` for a sequential sort.
    fn sorter<C: BatchCodec>(
        &self,
        batch_codec: C,
        num_threads: Option<usize>,
    ) -> Result<Sorter<C>> {
        Sorter::new(
            batch_codec,
            self.num_nodes,
            self.num_partitions,
            self.memory_usage,
            num_threads,
        )
    }
}

/// The number of partitions per thread used by default by the sorters.
///
/// The boundaries of the partitions are chosen after the sort so that the
/// partitions contain about the same number of pairs, but the cost of
/// processing a partition (e.g., compressing it) is not proportional to its
/// number of pairs. With several partitions per thread, the threads that
/// finish their partitions early take further partitions, instead of waiting
/// for the slowest one.
pub const PARTITIONS_PER_THREAD: usize = 16;

/// The pieces of a run that cover the pairs of a partition, in the expected
/// case.
///
/// The iterator on the pairs of a run in a partition skips the pairs of its
/// first piece that precede the partition, on average half a piece; with
/// this number of pieces per partition, the pairs skipped are about a
/// thirty-second of the pairs of the run.
const PIECES_PER_PARTITION: usize = 16;

/// The minimum number of pairs of a piece, unless the run is smaller.
const MIN_PIECE_SIZE: usize = 2048;

/// The maximum number of pairs of a piece.
const MAX_PIECE_SIZE: usize = 65536;

/// The buffer of a sorting thread, and the runs it has written.
struct SortBuffer<C: BatchCodec> {
    /// An identifier for the buffer, used in the name of its batch file.
    id: usize,
    /// The pairs not yet written to the batch file.
    pairs: Vec<((usize, usize), C::Label)>,
    /// The batch file, created when the first run is written.
    file: Option<BatchFileWriter>,
    /// The pieces of each run written to the batch file.
    runs: Vec<Box<[Piece]>>,
}

impl<C: BatchCodec> Default for SortBuffer<C> {
    fn default() -> Self {
        Self {
            id: usize::MAX,
            pairs: Vec::new(),
            file: None,
            runs: Vec::new(),
        }
    }
}

impl<C: BatchCodec> SortBuffer<C> {
    /// Drops the pairs and the runs.
    fn clear(&mut self) {
        self.pairs.clear();
        self.file = None;
        self.runs.clear();
    }
}

/// The temporary directory containing the batch files of a sort.
///
/// The directory is removed with its content when this structure is dropped,
/// as it happens with a [`TempDir`], but the files are removed in parallel:
/// batch files are large, and when the operating system has not finished
/// writing them to disk, removing them one after the other in the order of
/// the directory can end up waiting for each of them in turn.
///
/// The merge iterators returned by the sorters keep this structure alive as
/// their [anchor].
///
/// [anchor]: KMergeIters::with_anchor
#[derive(Debug)]
pub struct BatchDir(TempDir);

impl BatchDir {
    /// Creates a new, empty directory for batch files in the directory for
    /// temporary files of the system.
    pub fn new() -> std::io::Result<Self> {
        tempfile::tempdir().map(Self)
    }

    /// Returns the path of the directory.
    pub fn path(&self) -> &Path {
        self.0.path()
    }
}

impl Drop for BatchDir {
    fn drop(&mut self) {
        // Errors are ignored, as TempDir does when it is dropped; the
        // directory, with whatever is left in it, is then removed by the
        // TempDir
        if let Ok(entries) = std::fs::read_dir(self.0.path()) {
            let files: Vec<PathBuf> = entries.filter_map(|e| e.ok().map(|e| e.path())).collect();
            files.par_iter().for_each(|file| {
                let _ = std::fs::remove_file(file);
            });
        }
    }
}

/// A piece of a sorted run: a batch, with its first source, its position in
/// the batch file, and the number of pairs it was written from.
#[derive(Clone, Copy, Debug)]
struct Piece {
    first_src: usize,
    pos: u64,
    len: usize,
}

/// A sorted run: the pieces written from a sorted buffer, in order, and the
/// memory-mapped file containing them.
struct Run {
    batches: BatchFile,
    pieces: Arc<[Piece]>,
}

impl Run {
    /// Returns an iterator on the pairs of the run with source in
    /// [`lo` . . `hi`), or `None` if no piece can contain such pairs.
    ///
    /// The first piece that can contain such pairs is decoded immediately.
    fn restrict<C: BatchCodec>(
        &self,
        codec: &C,
        lo: usize,
        hi: usize,
    ) -> Result<Option<RunIter<CodecIter<C>>>> {
        // The sources of piece j lie between its first source and the first
        // source of piece j + 1, both included
        let start = self.pieces[1..].partition_point(|piece| piece.first_src < lo);
        let end = self.pieces.partition_point(|piece| piece.first_src < hi);
        if start >= end {
            return Ok(None);
        }
        let curr = codec
            .decode_batch(&self.batches, self.pieces[start].pos)?
            .into_iter();
        Ok(Some(RunIter {
            batches: self.batches.clone(),
            pieces: Arc::clone(&self.pieces),
            next_piece: start + 1,
            end_piece: end,
            curr,
            lo,
            hi,
            done: false,
        }))
    }
}

/// An iterator on the pairs of a sorted run of a sort whose source lies in
/// the range of a partition.
///
/// The sorters write each sorted buffer as a run of batches, the *pieces*,
/// and remember the first source of each piece: the pairs of a partition
/// are then read decoding only the pieces that can contain them, one at a
/// time.
///
/// The merge iterators returned by the sorters merge iterators of this type,
/// one for each run.
///
/// # Panics
///
/// The iterator panics if a piece after the first cannot be decoded, which
/// happens only if the file of batches has been modified meanwhile, and
/// whenever the iterator on a piece panics: the iterators of the codecs of
/// this crate panic on read errors and on errors deserializing a label.
#[derive(Debug, Clone)]
pub struct RunIter<I> {
    batches: BatchFile,
    pieces: Arc<[Piece]>,
    /// The next piece to decode.
    next_piece: usize,
    /// One past the last piece that can contain pairs of the partition.
    end_piece: usize,
    /// The iterator on the piece being decoded.
    curr: I,
    /// The first source of the partition.
    lo: usize,
    /// One past the last source of the partition.
    hi: usize,
    /// Whether a pair past the partition has been met.
    done: bool,
}

impl<T, I: BatchIter<Item = ((usize, usize), T)>> Iterator for RunIter<I> {
    type Item = ((usize, usize), T);

    #[inline(always)]
    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        loop {
            match self.curr.next() {
                Some(item) => {
                    let src = item.0.0;
                    // Only the first piece can contain pairs preceding the
                    // partition
                    if src < self.lo {
                        continue;
                    }
                    if src >= self.hi {
                        self.done = true;
                        return None;
                    }
                    return Some(item);
                }
                None => {
                    if self.next_piece == self.end_piece {
                        self.done = true;
                        return None;
                    }
                    let pos = self.pieces[self.next_piece].pos;
                    self.curr = self
                        .curr
                        .decode_at(&self.batches, pos)
                        .unwrap_or_else(|e| panic!("Could not decode a batch: {e:#}"));
                    self.next_piece += 1;
                }
            }
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        if self.done {
            return (0, Some(0));
        }
        let pending: usize = self.pieces[self.next_piece..self.end_piece]
            .iter()
            .map(|piece| piece.len)
            .sum();
        (0, self.curr.size_hint().1.map(|curr| curr + pending))
    }
}

impl<T, I: BatchIter<Item = ((usize, usize), T)>> core::iter::FusedIterator for RunIter<I> {}

// SAFETY: the pieces of a run are sorted, and so is their concatenation.
unsafe impl<T, I: BatchIter<Item = ((usize, usize), T)> + SortedIterator> SortedIterator
    for RunIter<I>
{
}

/// The parameters of a sort, and the resources shared by its threads.
///
/// Pairs are accumulated in buffers (one per input iterator when sorting a
/// sequence of iterators, one per thread otherwise) that, when full, are sorted and written to disk as a *run* of batches, the *pieces*. All
/// the runs of a buffer are appended to the same file, which stays open while
/// the buffer is used and is memory-mapped once when it has no more pairs:
/// thus, the number of files and of mappings does not depend on the number
/// of partitions or of runs.
///
/// When all pairs are sorted, the boundaries of the partitions are chosen so
/// that the partitions contain about the same number of pairs, using the
/// first sources of the pieces, and each partition merges the pairs of each
/// run that fall in it.
struct Sorter<C: BatchCodec> {
    batch_codec: C,
    num_nodes: usize,
    num_partitions: usize,
    /// The number of sorting threads, or `None` for a sequential sort.
    num_threads: Option<usize>,
    /// The number of pairs in a buffer.
    batch_size: usize,
    /// The number of pairs in a piece.
    piece_size: usize,
    tmp_dir: Arc<BatchDir>,
}

impl<C: BatchCodec> Sorter<C> {
    /// Creates a new sorter using `num_threads` threads, or the current thread
    /// if `num_threads` is `None`.
    fn new(
        batch_codec: C,
        num_nodes: usize,
        num_partitions: usize,
        memory_usage: Option<MemoryUsage>,
        num_threads: Option<usize>,
    ) -> Result<Self> {
        // max(1): a zero batch size (BatchSize(0), or a MemorySize smaller
        // than one element) would allocate zero-capacity buffers, whose
        // effective batch size would then be whatever Vec's growth policy
        // picks on the first push.
        let batch_size = memory_usage
            .unwrap_or_default()
            .batch_size::<((usize, usize), C::Label)>()
            .div_ceil(num_threads.unwrap_or(1))
            .max(1);
        let piece_size = (batch_size / (PIECES_PER_PARTITION * num_partitions))
            .clamp(MIN_PIECE_SIZE, MAX_PIECE_SIZE);
        Ok(Self {
            batch_codec,
            num_nodes,
            num_partitions,
            num_threads,
            batch_size,
            piece_size,
            tmp_dir: Arc::new(BatchDir::new().context("Could not create temporary directory")?),
        })
    }

    /// Sets the number of pairs in a piece.
    #[cfg(test)]
    fn set_piece_size(&mut self, piece_size: usize) {
        self.piece_size = piece_size;
    }

    /// Starts the progress logger, logging the parameters of the sort.
    fn start(&self, pl: &mut impl ProgressLog) {
        let num_buffers = self.num_threads.unwrap_or(1);
        let memory = super::humanize(
            (self.batch_size * num_buffers * std::mem::size_of::<((usize, usize), C::Label)>())
                as f64,
        );
        pl.item_name("pair");
        match self.num_threads {
            Some(num_threads) => {
                pl.start("Reading and sorting pairs...");
                pl.info(format_args!(
                    "Threads: {}; partitions: {}; batch size: {}; piece size: {}; memory: {}B",
                    num_threads, self.num_partitions, self.batch_size, self.piece_size, memory,
                ));
            }
            None => {
                pl.start("Reading and sorting pairs (sequential)...");
                pl.info(format_args!(
                    "Partitions: {}; batch size: {}; piece size: {}; memory: {}B",
                    self.num_partitions, self.batch_size, self.piece_size, memory,
                ));
            }
        }
    }

    /// Returns a new, empty buffer for a sorting thread.
    ///
    /// The identifier `id` must be unique among the buffers of the sort.
    fn buffers(&self, id: usize) -> SortBuffer<C> {
        SortBuffer {
            id,
            pairs: Vec::with_capacity(self.batch_size),
            file: None,
            runs: Vec::new(),
        }
    }

    /// Adds a labeled pair to a buffer, first writing the buffer to disk as
    /// a sorted run if it is full.
    fn push(
        &self,
        buffer: &mut SortBuffer<C>,
        ((src, dst), label): ((usize, usize), C::Label),
        pl: &mut impl ProgressLog,
    ) -> Result<()> {
        ensure!(
            src < self.num_nodes,
            "Source node {src} is out of bounds (num_nodes = {})",
            self.num_nodes
        );
        ensure!(
            dst < self.num_nodes,
            "Destination node {dst} is out of bounds (num_nodes = {})",
            self.num_nodes
        );
        if buffer.pairs.len() >= buffer.pairs.capacity() {
            self.flush(buffer, pl).context("Could not flush buffer")?;
        }
        buffer.pairs.push(((src, dst), label));
        Ok(())
    }

    /// Writes the buffer to disk, memory-maps the batch file, and returns the
    /// runs written through the buffer, leaving `buffer` empty.
    fn finish(&self, buffer: &mut SortBuffer<C>, pl: &mut impl ProgressLog) -> Result<Vec<Run>> {
        let mut buffer = std::mem::take(buffer);
        self.flush(&mut buffer, pl)
            .context("Could not flush buffer at the end")?;
        // Closes the batch file, if any
        let Some(file) = buffer.file.take() else {
            // No run has been written, so there is no batch file
            return Ok(Vec::new());
        };
        let path = file.path().to_owned();
        drop(file);

        let batches = BatchFile::mmap(&path)?;
        Ok(buffer
            .runs
            .into_iter()
            .map(|pieces| Run {
                batches: batches.clone(),
                pieces: Arc::from(pieces),
            })
            .collect())
    }

    /// Returns boundaries for the partitions such that each partition
    /// contains approximately the same number of pairs.
    ///
    /// The boundaries are first sources of pieces, and the pairs of each
    /// piece are attributed to its first source.
    fn cutpoints(&self, runs: &[Run]) -> Box<[usize]> {
        let mut pieces: Vec<(usize, usize)> = runs
            .iter()
            .flat_map(|run| run.pieces.iter().map(|piece| (piece.first_src, piece.len)))
            .collect();
        pieces.sort_unstable();
        let total: u128 = pieces.iter().map(|&(_, len)| len as u128).sum();
        let num_partitions = self.num_partitions as u128;
        let mut cutpoints = Vec::with_capacity(self.num_partitions + 1);
        cutpoints.push(0);
        // The number of pairs of the pieces preceding the current one
        let mut before = 0_u128;
        for &(first_src, len) in &pieces {
            // Boundary i is the first source of the first piece preceded by
            // at least i / num_partitions of the pairs
            while cutpoints.len() < self.num_partitions
                && before * num_partitions >= cutpoints.len() as u128 * total
            {
                cutpoints.push(first_src);
            }
            before += len as u128;
        }
        cutpoints.resize(self.num_partitions + 1, self.num_nodes);
        cutpoints.into_boxed_slice()
    }

    /// Returns a sorted graph whose iterators merge the pairs of the runs
    /// in each partition, choosing boundaries for the partitions such that
    /// each contains approximately the same number of pairs.
    fn into_sorted_graph(self, runs: Vec<Run>) -> Result<ParSortedLabeledGraph<PartitionIter<C>>> {
        let start = std::time::Instant::now();
        let cutpoints = self.cutpoints(&runs);
        // The merges are built in parallel, as building a merge decodes the
        // first piece of each run that can contain pairs of the partition,
        // skipping the pairs that precede the partition
        let iters = (0..self.num_partitions)
            .into_par_iter()
            .map(|i| {
                let runs = runs
                    .iter()
                    .filter_map(|run| {
                        run.restrict(&self.batch_codec, cutpoints[i], cutpoints[i + 1])
                            .transpose()
                    })
                    .collect::<Result<Vec<_>>>()?;
                Ok(KMergeIters::with_policy_and_anchor(
                    runs,
                    self.batch_codec.merge_policy(),
                    Arc::clone(&self.tmp_dir),
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        log::info!(
            "Boundaries of {} partitions chosen over {} runs, and merges built, in {:.3} s",
            self.num_partitions,
            runs.len(),
            start.elapsed().as_secs_f64()
        );
        Ok(ParSortedLabeledGraph::from_parts(
            cutpoints,
            iters.into_boxed_slice(),
        ))
    }

    /// Returns the path of the batch file of the buffer with the given
    /// identifier.
    fn batch_file(&self, id: usize) -> PathBuf {
        self.tmp_dir.path().join(format!("sorted_batches_{id}"))
    }

    /// Sorts the content of a buffer and appends it as a run of pieces to the
    /// batch file of the buffer, recording the run and leaving the buffer
    /// empty.
    fn flush(&self, buffer: &mut SortBuffer<C>, pl: &mut impl ProgressLog) -> Result<()> {
        if buffer.pairs.is_empty() {
            return Ok(());
        }
        if self.num_threads.is_some() {
            // The other threads are sorting their own buffers: a parallel
            // sort would just make the threads contend
            sort_batch(&mut buffer.pairs);
        } else {
            par_sort_batch(&mut buffer.pairs);
        }

        let file = match &mut buffer.file {
            Some(file) => file,
            None => buffer
                .file
                .insert(BatchFileWriter::create(self.batch_file(buffer.id))?),
        };
        let pieces = buffer
            .pairs
            .chunks(self.piece_size)
            .map(|piece| {
                let (pos, _, _) = self
                    .batch_codec
                    .encode_sorted_batch(file, piece)
                    .with_context(|| {
                        format!("Could not write sorted batch to {}", file.path().display())
                    })?;
                Ok(Piece {
                    first_src: piece[0].0.0,
                    pos,
                    len: piece.len(),
                })
            })
            .collect::<Result<Box<[_]>>>()?;
        buffer.runs.push(pieces);
        pl.update_with_count(buffer.pairs.len());
        buffer.pairs.clear();
        Ok(())
    }
}

struct SorterThreadState<C: BatchCodec> {
    buffers: SortBuffer<C>,
    /// Where should this SorterThreadState put itself back to when dropped
    queue: Option<Arc<SegQueue<Self>>>,
}

impl<C: BatchCodec> Drop for SorterThreadState<C> {
    fn drop(&mut self) {
        match self.queue.take() {
            Some(queue) => {
                // Put self back on the queue
                queue.push(SorterThreadState {
                    buffers: std::mem::take(&mut self.buffers),
                    queue: None,
                });
            }
            // If we are unwinding, a second panic would abort the process
            None if std::thread::panicking() => {}
            None => {
                assert!(
                    self.buffers.runs.is_empty(),
                    "Dropped SorterThreadState without consuming its sorted runs"
                );
                assert!(
                    self.buffers.pairs.is_empty(),
                    "Dropped SorterThreadState without consuming its unsorted buffer"
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graphs::par_sorted_graph::LabeledCodec;
    use crate::traits::{CountRepeats, FixedWidth};
    use crate::utils::{Dedup, DefaultBatchCodec, NoMerge, WithMerge};
    use dsi_progress_logger::no_logs;
    use rand::{RngExt, SeedableRng, rngs::SmallRng};

    /// Sorts `inputs`, each through its own buffers as a thread would, with
    /// batches of `batch_size` pairs written in pieces of `piece_size` pairs,
    /// into `num_partitions` partitions.
    fn sort_in_pieces<C: BatchCodec>(
        codec: C,
        num_nodes: usize,
        num_partitions: usize,
        batch_size: usize,
        piece_size: usize,
        inputs: &[Vec<((usize, usize), C::Label)>],
    ) -> Result<ParSortedLabeledGraph<PartitionIter<C>>> {
        let mut sorter = Sorter::new(
            codec,
            num_nodes,
            num_partitions,
            Some(MemoryUsage::BatchSize(batch_size)),
            None,
        )?;
        sorter.set_piece_size(piece_size);
        let mut runs = vec![];
        for (id, input) in inputs.iter().enumerate() {
            let mut buffers = sorter.buffers(id);
            for &pair in input {
                sorter.push(&mut buffers, pair, no_logs![])?;
            }
            runs.extend(sorter.finish(&mut buffers, no_logs![])?);
        }
        sorter.into_sorted_graph(runs)
    }

    /// Checks that the graph has `num_partitions` partitions with
    /// non-decreasing boundaries from zero to `num_nodes`, that each
    /// partition returns only pairs with source within its boundaries, and
    /// returns the concatenation of the partitions.
    fn collect<T>(
        sorted: ParSortedLabeledGraph<impl Iterator<Item = ((usize, usize), T)>>,
        num_partitions: usize,
        num_nodes: usize,
    ) -> Vec<((usize, usize), T)> {
        let (boundaries, iters) = sorted.into_parts();
        assert_eq!(boundaries.len(), num_partitions + 1);
        assert_eq!(boundaries[0], 0);
        assert_eq!(boundaries[num_partitions], num_nodes);
        assert!(boundaries.is_sorted());
        let mut all = vec![];
        for (i, iter) in iters.into_iter().enumerate() {
            for item in iter {
                assert!(
                    (boundaries[i]..boundaries[i + 1]).contains(&item.0.0),
                    "source {} out of partition {i} [{}..{})",
                    item.0.0,
                    boundaries[i],
                    boundaries[i + 1]
                );
                all.push(item);
            }
        }
        all
    }

    /// Returns `num_inputs` inputs of `len` random pairs on `num_nodes`
    /// nodes, with many repeated pairs, each labeled with its position.
    fn random_inputs(
        num_inputs: usize,
        len: usize,
        num_nodes: usize,
        seed: u64,
    ) -> Vec<Vec<((usize, usize), u32)>> {
        let mut rng = SmallRng::seed_from_u64(seed);
        (0..num_inputs)
            .map(|_| {
                (0..len)
                    .map(|i| {
                        let pair = (
                            rng.random_range(0..num_nodes),
                            rng.random_range(0..num_nodes.min(4)),
                        );
                        (pair, i as u32)
                    })
                    .collect()
            })
            .collect()
    }

    /// Returns the pairs of `inputs`, sorted, without labels.
    fn sorted_pairs<L>(inputs: &[Vec<((usize, usize), L)>]) -> Vec<(usize, usize)> {
        let mut pairs: Vec<_> = inputs.iter().flatten().map(|&(pair, _)| pair).collect();
        pairs.sort();
        pairs
    }

    /// Checks that the partitions return exactly the sorted pairs, also when
    /// the boundaries of the partitions fall inside pieces, and when the
    /// pieces split the pairs with the same source and the repeated pairs.
    #[test]
    #[cfg(not(miri))]
    fn test_runs_in_pieces() -> Result<()> {
        for (num_nodes, seed) in [(1, 0), (2, 1), (10, 2), (50, 3), (1000, 4)] {
            let inputs = random_inputs(3, 200, num_nodes, seed);
            let expected = sorted_pairs(&inputs);
            let unlabeled: Vec<Vec<_>> = inputs
                .iter()
                .map(|input| input.iter().map(|&(pair, _)| (pair, ())).collect())
                .collect();
            for num_partitions in [1, 2, 3, 7, 64] {
                for (batch_size, piece_size) in [(1, 1), (37, 5), (37, 37), (1000, 3)] {
                    let split = sort_in_pieces(
                        DefaultBatchCodec::<NoMerge>::default(),
                        num_nodes,
                        num_partitions,
                        batch_size,
                        piece_size,
                        &unlabeled,
                    )?;
                    let pairs: Vec<_> = collect(split, num_partitions, num_nodes)
                        .into_iter()
                        .map(|(pair, ())| pair)
                        .collect();
                    assert_eq!(
                        pairs, expected,
                        "{num_nodes} nodes, {num_partitions} partitions, batch size {batch_size}, piece size {piece_size}"
                    );

                    let split = sort_in_pieces(
                        DefaultBatchCodec::<Dedup>::default(),
                        num_nodes,
                        num_partitions,
                        batch_size,
                        piece_size,
                        &unlabeled,
                    )?;
                    let pairs: Vec<_> = collect(split, num_partitions, num_nodes)
                        .into_iter()
                        .map(|(pair, ())| pair)
                        .collect();
                    let mut dedup = expected.clone();
                    dedup.dedup();
                    assert_eq!(
                        pairs, dedup,
                        "dedup: {num_nodes} nodes, {num_partitions} partitions, batch size {batch_size}, piece size {piece_size}"
                    );

                    let split = sort_in_pieces(
                        LabeledCodec::<FixedWidth<u64>, _, u32>::with_policy(
                            FixedWidth::<u64>::new(),
                            WithMerge(CountRepeats),
                        ),
                        num_nodes,
                        num_partitions,
                        batch_size,
                        piece_size,
                        &inputs,
                    )?;
                    let counted = collect(split, num_partitions, num_nodes);
                    let mut expected_counts: Vec<((usize, usize), u64)> = vec![];
                    for &pair in &expected {
                        match expected_counts.last_mut() {
                            Some((last, count)) if *last == pair => *count += 1,
                            _ => expected_counts.push((pair, 1)),
                        }
                    }
                    assert_eq!(
                        counted, expected_counts,
                        "counts: {num_nodes} nodes, {num_partitions} partitions, batch size {batch_size}, piece size {piece_size}"
                    );
                }
            }
        }
        Ok(())
    }

    /// Checks that the boundaries of the partitions balance the pairs when
    /// their sources are concentrated in a small range of nodes.
    #[test]
    #[cfg(not(miri))]
    fn test_boundaries_balance_pairs() -> Result<()> {
        const NUM_NODES: usize = 10_000;
        const NUM_PARTITIONS: usize = 8;
        let mut rng = SmallRng::seed_from_u64(0);
        // Nine tenths of the pairs have their source among the first
        // hundredth of the nodes
        let inputs: Vec<Vec<_>> = (0..4)
            .map(|_| {
                (0..20_000)
                    .map(|i| {
                        let src = if i % 10 == 0 {
                            rng.random_range(0..NUM_NODES)
                        } else {
                            rng.random_range(0..NUM_NODES / 100)
                        };
                        ((src, rng.random_range(0..NUM_NODES)), ())
                    })
                    .collect()
            })
            .collect();
        let split = sort_in_pieces(
            DefaultBatchCodec::<NoMerge>::default(),
            NUM_NODES,
            NUM_PARTITIONS,
            5_000,
            100,
            &inputs,
        )?;
        let sizes: Vec<usize> = Vec::from(split.into_parts().1)
            .into_iter()
            .map(Iterator::count)
            .collect();
        let fair = 80_000 / NUM_PARTITIONS;
        assert!(
            sizes.iter().all(|&size| size <= fair * 3 / 2),
            "partition sizes {sizes:?} with a fair share of {fair}"
        );
        Ok(())
    }

    /// Checks that a sort in which all pairs have the same source gives a
    /// single nonempty partition, and that a sort without pairs gives empty
    /// partitions, both with valid boundaries.
    #[test]
    #[cfg(not(miri))]
    fn test_degenerate_sources() -> Result<()> {
        let hub: Vec<Vec<_>> = vec![(0..300).map(|i| ((7, i % 20), ())).collect(); 2];
        let split = sort_in_pieces(DefaultBatchCodec::<NoMerge>::default(), 20, 5, 64, 4, &hub)?;
        let pairs: Vec<_> = collect(split, 5, 20)
            .into_iter()
            .map(|(pair, ())| pair)
            .collect();
        assert_eq!(pairs, sorted_pairs(&hub));

        let empty: Vec<Vec<((usize, usize), ())>> = vec![vec![], vec![]];
        let split = sort_in_pieces(
            DefaultBatchCodec::<NoMerge>::default(),
            20,
            5,
            64,
            4,
            &empty,
        )?;
        assert!(collect(split, 5, 20).is_empty());
        Ok(())
    }

    /// Checks that all the batches written through a set of buffers end up
    /// in a single file, whatever the number of batches and of pieces.
    #[test]
    #[cfg(not(miri))]
    fn test_one_batch_file_per_buffers() -> Result<()> {
        const NUM_BUFFERS: usize = 3;
        let mut sorter = Sorter::new(
            DefaultBatchCodec::<NoMerge>::default(),
            100,
            4,
            Some(MemoryUsage::BatchSize(10)),
            None,
        )?;
        sorter.set_piece_size(3);
        let tmp_dir = Arc::clone(&sorter.tmp_dir);
        let mut runs = vec![];
        for id in 0..NUM_BUFFERS {
            let mut buffers = sorter.buffers(id);
            for i in 0..501 {
                let pair = ((i * 37 + id) % 100, (i * 61 + 7 * id) % 100);
                sorter.push(&mut buffers, (pair, ()), no_logs![])?;
            }
            runs.extend(sorter.finish(&mut buffers, no_logs![])?);
        }
        assert_eq!(std::fs::read_dir(tmp_dir.path())?.count(), NUM_BUFFERS);
        Ok(())
    }

    /// Checks that the directory of the batch files exists, with the files,
    /// as long as one of the merge iterators does, and that it is removed
    /// when the last one is dropped.
    #[test]
    #[cfg(not(miri))]
    fn test_batch_dir_removed_with_last_iter() -> Result<()> {
        const NUM_NODES: usize = 100;
        const NUM_PARTITIONS: usize = 4;
        const NUM_BUFFERS: usize = 3;
        let sorter = Sorter::new(
            DefaultBatchCodec::<NoMerge>::default(),
            NUM_NODES,
            NUM_PARTITIONS,
            Some(MemoryUsage::BatchSize(8)),
            None,
        )?;
        let path = sorter.tmp_dir.path().to_owned();

        let mut runs = vec![];
        for id in 0..NUM_BUFFERS {
            let mut buffers = sorter.buffers(id);
            for i in 0..NUM_NODES {
                let pair = (i, (i * 61 + 7 * id) % NUM_NODES);
                sorter.push(&mut buffers, (pair, ()), no_logs![])?;
            }
            runs.extend(sorter.finish(&mut buffers, no_logs![])?);
        }

        let mut iters = Vec::from(sorter.into_sorted_graph(runs)?.into_parts().1);
        assert_eq!(iters.len(), NUM_PARTITIONS);
        let last = iters.pop().unwrap();
        drop(iters);
        assert_eq!(std::fs::read_dir(&path)?.count(), NUM_BUFFERS);
        drop(last);
        assert!(!path.exists());
        Ok(())
    }
}
