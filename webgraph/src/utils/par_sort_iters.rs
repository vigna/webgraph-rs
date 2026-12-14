/*
 * SPDX-FileCopyrightText: 2025-2026 Inria
 * SPDX-FileCopyrightText: 2025 Sebastiano Vigna
 * SPDX-FileCopyrightText: 2025 Tommaso Fontana
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

//! Facilities to sort in parallel externally (labeled) pairs of nodes
//! returned by a sequence of iterators, returning [partitioned sorted iterators of
//! (labeled) pairs of nodes](SplitIters).
//!
//! The algorithm implemented in this module is a derivation of
//! [`ParSortPairs`]. It circumvents the bottleneck of merging sorted batches
//! and then partitioning them for parallel compression by building an already
//! partitioned result. Each thread sorts one of the input iterators, writing
//! its pairs to disk as sorted runs. When all pairs are sorted, the boundaries
//! of a [settable number of partitions] are chosen so that each partition
//! contains about the same number of pairs, and each result iterator merges
//! the pairs of each run that fall in its partition. At that point the
//! iterators can be used directly for parallel compression, without ever
//! building a globally merged list of pairs. Merging happens in parallel in
//! each returned iterator.
//!
//! Parallelism is controlled via the current Rayon thread pool. Please
//! [install] a custom pool if you want to customize the parallelism. By
//! default the number of partitions is [`PARTITIONS_PER_THREAD`] times the
//! number of threads: the cost of processing a partition is not proportional
//! to its number of pairs, and with several partitions per thread the
//! threads that finish their partitions early take further partitions.
//!
//! Each thread sorts its batches by itself, as the other threads are sorting
//! theirs. Thus, if the input iterators return very different numbers of
//! pairs, the threads that finish first will remain idle: when sorting a
//! graph, splitting it by arcs rather than by nodes avoids the problem. The
//! [sequential methods] sort instead each batch in parallel.
//!
//! The [memory budget] is divided among the threads, each of which sorts its
//! pairs in a buffer of the resulting size. The default budget is not
//! necessarily the best choice: larger buffers mean fewer runs to merge, but
//! beyond some point they no longer make the sort faster, and they can make it
//! slower. If performance matters, take some measurements with smaller
//! budgets.
//!
//! The typical use of [`ParSortIters`] is to sort (labeled) pairs of nodes
//! representing a (labeled) graph; the resulting [`SplitIters`] structure can
//! be wrapped in a [`ParSortedGraph`] (or [`ParSortedLabeledGraph`]) and then
//! compressed using, for example, [`BvCompConf::par_comp`].
//!
//! For example, when transposing or permuting a [splittable] graph one obtains
//! such a sequence of iterators.
//!
//! If your pairs are emitted by a single parallel iterator, consider using
//! [`ParSortPairs`] instead.
//!
//! [`ParSortPairs`]: crate::utils::par_sort_pairs::ParSortPairs
//! [settable number of partitions]: ParSortIters::num_partitions
//! [sequential methods]: ParSortIters::try_sort_seq
//! [memory budget]: ParSortIters::memory_usage
//! [install]: rayon::ThreadPool::install
//! [`BvCompConf::par_comp`]: crate::graphs::bvgraph::BvCompConf::par_comp
//! [splittable]: crate::traits::SplitLabeling
//! [`ParSortedGraph`]: crate::graphs::par_sorted_graph::ParSortedGraph
//! [`ParSortedLabeledGraph`]: crate::graphs::par_sorted_graph::ParSortedLabeledGraph

use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result, ensure};
use dsi_progress_logger::ProgressLog;
use rayon::prelude::*;
use tempfile::TempDir;

use super::MemoryUsage;
use super::batch_codec::{par_sort_batch, sort_batch};
use super::kmerge_iters::KMergeIters;
use crate::traits::SortedIterator;
use crate::utils::{
    AddPolicy, BatchCodec, BatchFile, BatchFileWriter, BatchIter, CodecIter, DefaultBatchCodec,
    MergePolicy, NoMerge,
};
use crate::utils::{SortedPairIter, SplitIters};

/// Implements the constructors and the setters of a sorter.
///
/// The sorter must be a structure with a merge-policy type parameter and
/// fields `num_nodes`, `num_partitions`, `memory_usage`, and `_policy`.
macro_rules! impl_sorter_conf {
    ($ty:ident) => {
        impl<P> $ty<P> {
            #[doc = concat!("Creates a new [`", stringify!($ty), "`] instance.")]
            pub(crate) fn create(num_nodes: usize) -> ::anyhow::Result<Self> {
                Ok(Self {
                    num_nodes,
                    num_partitions: rayon::current_num_threads()
                        * $crate::utils::par_sort_iters::PARTITIONS_PER_THREAD,
                    memory_usage: None,
                    _policy: ::core::marker::PhantomData,
                })
            }
        }

        impl $ty {
            #[doc = concat!("Creates a new [`", stringify!($ty), "`] instance.")]
            ///
            /// The methods [`num_partitions`] (which sets the number of iterators in
            /// the resulting [`SplitIters`]) and [`memory_usage`] can be used to
            /// customize the instance.
            ///
            #[doc = concat!("[`num_partitions`]: ", stringify!($ty), "::num_partitions")]
            #[doc = concat!("[`memory_usage`]: ", stringify!($ty), "::memory_usage")]
            pub fn new(num_nodes: usize) -> ::anyhow::Result<Self> {
                Self::create(num_nodes)
            }

            #[doc = concat!("Creates a new [`", stringify!($ty), "`] instance with deduplication enabled.")]
            ///
            /// When enabled, the iterators in the resulting [`SplitIters`] return
            /// each pair of nodes once. Deduplication applies to the methods
            /// sorting unlabeled pairs: methods sorting labeled pairs are
            /// available only on instances created by [`new`], as they use the
            /// merge policy of their batch codec.
            ///
            /// See [`new`] for details.
            ///
            #[doc = concat!("[`new`]: ", stringify!($ty), "::new")]
            pub fn new_dedup(num_nodes: usize) -> ::anyhow::Result<$ty<$crate::utils::Dedup>> {
                $ty::create(num_nodes)
            }
        }

        impl<P> $ty<P> {
            /// How many partitions to split the nodes into.
            ///
            /// This is the number of iterators in the resulting [`SplitIters`].
            /// The boundaries of the partitions are chosen after sorting, so
            /// that each partition contains about the same number of pairs.
            ///
            /// Defaults to [`PARTITIONS_PER_THREAD`] times
            /// [`rayon::current_num_threads`].
            ///
            /// [`PARTITIONS_PER_THREAD`]: crate::utils::PARTITIONS_PER_THREAD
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
        }
    };
}

pub(crate) use impl_sorter_conf;

/// Takes a sequence of iterators of (labeled) pairs as input, and turns them
/// into a [`SplitIters`] structure which can be wrapped in a
/// [`ParSortedGraph`] for compression with
/// [`BvCompConf::par_comp`].
///
/// Note that the sorted runs obtained from each input iterator are stored in
/// a single temporary file, which is memory-mapped.
///
/// See the [module documentation] for more details.
///
/// # Examples
///
/// In this example we transpose a graph in parallel by splitting it, exchanging
/// the source and destination of each arc, sorting the resulting pairs in
/// parallel using [`ParSortIters`], wrapping the result in a [`ParSortedGraph`],
/// and then compressing it using [`BvCompConf::par_comp`]:
///
/// ```
/// # if cfg!(miri) { return Ok::<(), Box<dyn std::error::Error>>(()); }
/// # use dsi_bitstream::traits::BE;
/// # use dsi_progress_logger::no_logs;
/// # use rayon::prelude::*;
/// # use webgraph::prelude::*;
/// # use webgraph::graphs::bvgraph::{BvComp, CompFlags};
/// # use webgraph::traits::{SequentialLabeling, SplitLabeling};
/// # use webgraph::utils::par_sort_iters::ParSortIters;
/// # use webgraph::graphs::par_sorted_graph::ParSortedGraph;
/// // Build a small VecGraph
/// let g = VecGraph::from_arcs([
///     (0, 4),
///     (1, 0),
///     (1, 3),
///     (2, 1),
///     (3, 2),
/// ]);
///
/// let num_nodes = g.num_nodes();
/// let num_partitions = 2;
///
/// // Split the graph into lenders and convert each to pairs
/// let pairs: Vec<_> = g
///     .split_iter(num_partitions)
///     .into_iter()
///     .map(|lender| lender.into_pairs().map(|(src, dst)| (dst, src)))
///     .collect();
///
/// // Sort the pairs using ParSortIters
/// let pair_sorter = ParSortIters::new(num_nodes)?
///     .num_partitions(num_partitions);
///
/// let sorted = pair_sorter.sort(pairs, no_logs![])?;
///
/// // Wrap in ParSortedGraph and compress in parallel
/// let sorted_graph = ParSortedGraph::from_parts(sorted.boundaries, sorted.iters);
/// let bvcomp_out_dir = tempfile::tempdir()?;
///
/// BvComp::with_basename(bvcomp_out_dir.path().join("graph")).
///     par_comp::<BE, _>(sorted_graph)?;
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
///
/// [`BvCompConf::par_comp`]: crate::graphs::bvgraph::BvCompConf::par_comp
/// [`ParSortedGraph`]: crate::graphs::par_sorted_graph::ParSortedGraph
/// [module documentation]: self
pub struct ParSortIters<P = NoMerge> {
    num_nodes: usize,
    num_partitions: usize,
    memory_usage: Option<MemoryUsage>,
    _policy: core::marker::PhantomData<P>,
}

impl<P: MergePolicy<(), Output = ()> + AddPolicy<(), State = ()> + Default> ParSortIters<P> {
    /// Sorts the output of the provided sequence of iterators, returning a
    /// [`SplitIters`] structure.
    ///
    /// With deduplication (see [`new_dedup`]), duplicates are also eliminated
    /// during batch serialization.
    ///
    /// [`new_dedup`]: ParSortIters::new_dedup
    pub fn sort(
        &self,
        pairs: impl IntoIterator<
            Item: IntoIterator<Item = (usize, usize), IntoIter: Send + Sync> + Send + Sync,
            IntoIter: ExactSizeIterator + Send + Sync,
        >,
        pl: &mut impl ProgressLog,
    ) -> Result<SplitIters<SortedPairIter<P>>> {
        Ok(strip_labels(
            self.sort_codec(
                DefaultBatchCodec::<P>::default(),
                pairs
                    .into_iter()
                    .map(|iter| iter.into_iter().map(|pair| (pair, ()))),
                pl,
            )?,
        ))
    }

    /// See [`try_sort_seq`].
    ///
    /// This is a convenience method for iterators that cannot fail.
    ///
    /// [`try_sort_seq`]: ParSortIters::try_sort_seq
    pub fn sort_seq(
        &self,
        pairs: impl IntoIterator<Item = (usize, usize)>,
        pl: &mut impl ProgressLog,
    ) -> Result<SplitIters<SortedPairIter<P>>> {
        self.try_sort_seq::<std::convert::Infallible>(pairs.into_iter().map(Ok), pl)
    }

    /// Sorts the output of the provided iterator sequentially, returning a
    /// [`SplitIters`] structure.
    ///
    /// Unlike [`sort`], this method processes the input on the current
    /// thread and does not require `Send` or `Sync` on the iterator.
    /// The output is still partitioned for parallel compression, and each
    /// batch is sorted in parallel using the current Rayon thread pool.
    ///
    /// [`sort`]: ParSortIters::sort
    pub fn try_sort_seq<E: Into<anyhow::Error>>(
        &self,
        pairs: impl IntoIterator<Item = Result<(usize, usize), E>>,
        pl: &mut impl ProgressLog,
    ) -> Result<SplitIters<SortedPairIter<P>>> {
        Ok(strip_labels(
            self.try_sort_codec_seq::<DefaultBatchCodec<P>, E, _>(
                DefaultBatchCodec::<P>::default(),
                pairs.into_iter().map(|r| r.map(|pair| (pair, ()))),
                pl,
            )?,
        ))
    }
}

impl_sorter_conf!(ParSortIters);

impl<P> ParSortIters<P> {
    /// Sorts in parallel using a given codec.
    fn sort_codec<
        C: BatchCodec,
        I: IntoIterator<
                Item: IntoIterator<Item = ((usize, usize), C::Label), IntoIter: Send> + Send,
                IntoIter: ExactSizeIterator + Send,
            >,
    >(
        &self,
        batch_codec: C,
        pairs: I,
        pl: &mut impl ProgressLog,
    ) -> Result<SplitIters<KMergeIters<RunIter<CodecIter<C>>, C::State, C::Policy, Arc<BatchDir>>>>
    {
        let sorter = Sorter::new(
            batch_codec,
            self.num_nodes,
            self.num_partitions,
            self.memory_usage,
            Some(rayon::current_num_threads()),
        )?;
        let mut pl = pl.concurrent();
        sorter.start(&mut pl);

        // Each iterator is sorted by a thread in its own runs
        let runs = pairs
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

        sorter.into_split_iters(runs)
    }

    /// Sorts sequentially using a given codec.
    fn try_sort_codec_seq<
        C: BatchCodec,
        E: Into<anyhow::Error>,
        I: IntoIterator<Item = Result<((usize, usize), C::Label), E>>,
    >(
        &self,
        batch_codec: C,
        pairs: I,
        pl: &mut impl ProgressLog,
    ) -> Result<SplitIters<KMergeIters<RunIter<CodecIter<C>>, C::State, C::Policy, Arc<BatchDir>>>>
    {
        let sorter = Sorter::new(
            batch_codec,
            self.num_nodes,
            self.num_partitions,
            self.memory_usage,
            None,
        )?;
        sorter.start(pl);

        let mut buffer = sorter.buffers(0);
        for pair in pairs {
            sorter.push(&mut buffer, pair.map_err(Into::into)?, pl)?;
        }
        let runs = sorter.finish(&mut buffer, pl)?;
        pl.done();

        sorter.into_split_iters(runs)
    }
}

impl ParSortIters {
    /// Sorts the output of the provided sequence of iterators of (labeled)
    /// pairs, returning a [`SplitIters`] structure.
    ///
    /// This method accepts as type parameter a [`BitSerializer`] and a
    /// [`BitDeserializer`] that are used to serialize and deserialize the
    /// labels.
    ///
    /// The bit deserializer must be [`Clone`] because we need one for each
    /// `BatchIterator`, and there are possible scenarios in which the
    /// deserializer might be stateful.
    ///
    /// Repeated pairs are handled by the [merge policy] of the codec: thus,
    /// this method is available only on instances created by [`new`].
    ///
    /// [`BitSerializer`]: crate::traits::BitSerializer
    /// [`BitDeserializer`]: crate::traits::BitDeserializer
    /// [merge policy]: crate::utils::merge_policy
    /// [`new`]: ParSortIters::new
    pub fn sort_labeled<
        C: BatchCodec,
        P: IntoIterator<
                Item: IntoIterator<Item = ((usize, usize), C::Label), IntoIter: Send> + Send,
                IntoIter: ExactSizeIterator + Send,
            >,
    >(
        &self,
        batch_codec: C,
        pairs: P,
        pl: &mut impl ProgressLog,
    ) -> Result<SplitIters<KMergeIters<RunIter<CodecIter<C>>, C::State, C::Policy, Arc<BatchDir>>>>
    {
        self.sort_codec(batch_codec, pairs, pl)
    }

    /// See [`try_sort_labeled_seq`].
    ///
    /// This is a convenience method for iterators that cannot fail.
    ///
    /// Repeated pairs are handled by the [merge policy] of the codec: thus,
    /// this method is available only on instances created by [`new`].
    ///
    /// [`try_sort_labeled_seq`]: ParSortIters::try_sort_labeled_seq
    /// [merge policy]: crate::utils::merge_policy
    /// [`new`]: ParSortIters::new
    pub fn sort_labeled_seq<C: BatchCodec, P: IntoIterator<Item = ((usize, usize), C::Label)>>(
        &self,
        batch_codec: C,
        pairs: P,
        pl: &mut impl ProgressLog,
    ) -> Result<SplitIters<KMergeIters<RunIter<CodecIter<C>>, C::State, C::Policy, Arc<BatchDir>>>>
    {
        self.try_sort_codec_seq::<C, std::convert::Infallible, _>(
            batch_codec,
            pairs.into_iter().map(Ok),
            pl,
        )
    }

    /// Sorts the output of the provided iterator of (labeled) pairs
    /// sequentially, returning a [`SplitIters`] structure.
    ///
    /// Unlike [`sort_labeled`], this method processes the input on the
    /// current thread and does not require `Send` or `Sync` on the iterator
    /// or its items. The output is still partitioned, so the resulting
    /// [`SplitIters`] can be wrapped in a [`ParSortedGraph`] and compressed
    /// in parallel via
    /// [`BvCompConf::par_comp`].
    ///
    /// Repeated pairs are handled by the [merge policy] of the codec: thus,
    /// this method is available only on instances created by [`new`].
    ///
    /// [`sort_labeled`]: ParSortIters::sort_labeled
    /// [`BvCompConf::par_comp`]: crate::graphs::bvgraph::BvCompConf::par_comp
    /// [`ParSortedGraph`]: crate::graphs::par_sorted_graph::ParSortedGraph
    /// [merge policy]: crate::utils::merge_policy
    /// [`new`]: ParSortIters::new
    pub fn try_sort_labeled_seq<
        C: BatchCodec,
        E: Into<anyhow::Error>,
        P: IntoIterator<Item = Result<((usize, usize), C::Label), E>>,
    >(
        &self,
        batch_codec: C,
        pairs: P,
        pl: &mut impl ProgressLog,
    ) -> Result<SplitIters<KMergeIters<RunIter<CodecIter<C>>, C::State, C::Policy, Arc<BatchDir>>>>
    {
        self.try_sort_codec_seq(batch_codec, pairs, pl)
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
pub(crate) struct SortBuffer<C: BatchCodec> {
    /// An identifier for the buffer, used in the name of its batch file.
    id: usize,
    /// The pairs not yet written to the batch file.
    pub(super) pairs: Vec<((usize, usize), C::Label)>,
    /// The batch file, created when the first run is written.
    file: Option<BatchFileWriter>,
    /// The pieces of each run written to the batch file.
    pub(super) runs: Vec<Box<[Piece]>>,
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
    pub(super) fn clear(&mut self) {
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
pub(crate) struct Piece {
    first_src: usize,
    pos: u64,
    len: usize,
}

/// A sorted run: the pieces written from a sorted buffer, in order, and the
/// memory-mapped file containing them.
pub(crate) struct Run {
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
/// This structure implements the sorting logic of both [`ParSortIters`] and
/// [`ParSortPairs`].
///
/// Pairs are accumulated in buffers (one per input iterator for
/// [`ParSortIters`], one per thread for [`ParSortPairs`]) that, when full,
/// are sorted and written to disk as a *run* of batches, the *pieces*. All
/// the runs of a buffer are appended to the same file, which stays open while
/// the buffer is used and is memory-mapped once when it has no more pairs:
/// thus, the number of files and of mappings does not depend on the number
/// of partitions or of runs.
///
/// When all pairs are sorted, the boundaries of the partitions are chosen so
/// that the partitions contain about the same number of pairs, using the
/// first sources of the pieces, and each partition merges the pairs of each
/// run that fall in it.
///
/// [`ParSortPairs`]: crate::utils::par_sort_pairs::ParSortPairs
pub(crate) struct Sorter<C: BatchCodec> {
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
    pub(super) fn new(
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
    pub(super) fn start(&self, pl: &mut impl ProgressLog) {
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
    pub(super) fn buffers(&self, id: usize) -> SortBuffer<C> {
        SortBuffer {
            id,
            pairs: Vec::with_capacity(self.batch_size),
            file: None,
            runs: Vec::new(),
        }
    }

    /// Adds a labeled pair to a buffer, first writing the buffer to disk as
    /// a sorted run if it is full.
    pub(super) fn push(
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
    pub(super) fn finish(
        &self,
        buffer: &mut SortBuffer<C>,
        pl: &mut impl ProgressLog,
    ) -> Result<Vec<Run>> {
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

    /// Returns a [`SplitIters`] whose iterators merge the pairs of the runs
    /// in each partition, choosing boundaries for the partitions such that
    /// each contains approximately the same number of pairs.
    pub(super) fn into_split_iters(
        self,
        runs: Vec<Run>,
    ) -> Result<SplitIters<KMergeIters<RunIter<CodecIter<C>>, C::State, C::Policy, Arc<BatchDir>>>>
    {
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
        Ok(SplitIters::new(cutpoints, iters.into_boxed_slice()))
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

/// Strips the `()` labels from the result of sorting unlabeled pairs.
pub(super) fn strip_labels<P: MergePolicy<(), Output = ()> + AddPolicy<(), State = ()>>(
    split: SplitIters<KMergeIters<RunIter<CodecIter<DefaultBatchCodec<P>>>, (), P, Arc<BatchDir>>>,
) -> SplitIters<SortedPairIter<P>> {
    let strip: fn(((usize, usize), ())) -> (usize, usize) = |(pair, _)| pair;
    SplitIters::new(
        split.boundaries,
        split
            .iters
            .into_iter()
            .map(|iter| iter.map(strip))
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graphs::par_sorted_graph::LabeledCodec;
    use crate::traits::{CountRepeats, FixedWidth};
    use crate::utils::{Dedup, WithMerge};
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
    ) -> Result<SplitIters<KMergeIters<RunIter<CodecIter<C>>, C::State, C::Policy, Arc<BatchDir>>>>
    {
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
        sorter.into_split_iters(runs)
    }

    /// Checks that the split has `num_partitions` partitions with
    /// non-decreasing boundaries from zero to `num_nodes`, that each
    /// partition returns only pairs with source within its boundaries, and
    /// returns the concatenation of the partitions.
    fn collect<T>(
        split: SplitIters<impl Iterator<Item = ((usize, usize), T)>>,
        num_partitions: usize,
        num_nodes: usize,
    ) -> Vec<((usize, usize), T)> {
        let boundaries = split.boundaries;
        assert_eq!(boundaries.len(), num_partitions + 1);
        assert_eq!(boundaries[0], 0);
        assert_eq!(boundaries[num_partitions], num_nodes);
        assert!(boundaries.is_sorted());
        let mut all = vec![];
        for (i, iter) in split.iters.into_vec().into_iter().enumerate() {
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
        let sizes: Vec<usize> = Vec::from(split.iters)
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

        let mut iters = Vec::from(sorter.into_split_iters(runs)?.iters);
        assert_eq!(iters.len(), NUM_PARTITIONS);
        let last = iters.pop().unwrap();
        drop(iters);
        assert_eq!(std::fs::read_dir(&path)?.count(), NUM_BUFFERS);
        drop(last);
        assert!(!path.exists());
        Ok(())
    }
}
