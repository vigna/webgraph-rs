/*
 * SPDX-FileCopyrightText: 2025 Inria
 * SPDX-FileCopyrightText: 2025 Tommaso Fontana
 * SPDX-FileCopyrightText: 2025 Sebastiano Vigna
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

//! Facilities to sort in parallel externally (labeled) pairs of nodes returned
//! by a [`ParallelIterator`], returning [partitioned sorted iterators of
//! (labeled) pairs of nodes](SplitIters).
//!
//! The algorithm implemented in this module was developed by Valentin Lorentz.
//! It circumvents the bottleneck of merging sorted batches and then
//! partitioning them for parallel compression by building an already
//! partitioned result. Each thread feeds from the parallel iterator, writing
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
//! The [memory budget] is divided among the threads, each of which sorts its
//! pairs in a buffer of the resulting size. The default budget is not
//! necessarily the best choice: larger buffers mean fewer runs to merge, but
//! beyond some point they no longer make the sort faster, and they can make it
//! slower. If performance matters, take some measurements with smaller
//! budgets.
//!
//! The typical use of [`ParSortPairs`] is to sort (labeled) pairs of nodes
//! representing a (labeled) graph; the resulting [`SplitIters`] structure can
//! be wrapped in a [`ParSortedGraph`] (or [`SortedLabeledGraph`]) and then
//! compressed using, for example, [`BvCompConf::par_comp`].
//!
//! For example, when reading a graph from a file containing an arc list one
//! typically is able to produce a parallel iterator of (labeled) pairs of
//! nodes.
//!
//! If your pairs are emitted by a sequence of sequential iterators, consider
//! using [`ParSortIters`] instead.
//!
//! [settable number of partitions]: ParSortPairs::num_partitions
//! [memory budget]: ParSortPairs::memory_usage
//! [`PARTITIONS_PER_THREAD`]: crate::utils::PARTITIONS_PER_THREAD
//! [install]: rayon::ThreadPool::install
//! [`BvCompConf::par_comp`]: crate::graphs::bvgraph::BvCompConf::par_comp
//! [`ParSortIters`]: crate::utils::par_sort_iters::ParSortIters
//! [`ParSortedGraph`]: crate::graphs::par_sorted_graph::ParSortedGraph
//! [`SortedLabeledGraph`]: crate::graphs::par_sorted_graph::ParSortedLabeledGraph

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use anyhow::Result;
use crossbeam_queue::SegQueue;
use dsi_progress_logger::ProgressLog;
use rayon::prelude::*;

use super::MemoryUsage;
use super::kmerge_iters::KMergeIters;
use super::par_sort_iters::{RunIter, SortBuffer, Sorter, impl_sorter_conf, strip_labels};
use super::{AddPolicy, BatchCodec, BatchDir, CodecIter, MergePolicy, NoMerge};
use crate::utils::DefaultBatchCodec;
use crate::utils::{SortedPairIter, SplitIters};

/// Takes a parallel iterator of (labeled) pairs as input, and turns them into
/// a [`SplitIters`] structure which can be wrapped in a
/// [`ParSortedGraph`] for compression with
/// [`BvCompConf::par_comp`].
///
/// Note that the sorted batches written by each thread are stored in a
/// single temporary file, which is memory-mapped.
///
/// See the [module documentation] for more details.
///
/// # Examples
///
/// ```
/// # if cfg!(miri) { return Ok::<(), Box<dyn std::error::Error>>(()); }
/// # use dsi_bitstream::traits::BE;
/// # use dsi_progress_logger::no_logs;
/// # use lender::Lender;
/// # use rayon::prelude::*;
/// # use webgraph::traits::SequentialLabeling;
/// # use webgraph::graphs::bvgraph::{BvComp, CompFlags};
/// # use webgraph::graphs::arc_list_graph;
/// # use webgraph::utils::par_sort_pairs::ParSortPairs;
/// # use webgraph::graphs::par_sorted_graph::ParSortedGraph;
/// let num_partitions = 2;
/// let num_nodes: usize = 5;
/// let unsorted_pairs = vec![(1, 3), (3, 2), (2, 1), (1, 0), (0, 4)];
///
/// let pair_sorter = ParSortPairs::new(num_nodes)?
///     .num_partitions(num_partitions);
///
/// let split_iters = pair_sorter.sort(
///     unsorted_pairs.par_iter().copied(),
///     no_logs![],
/// )?;
///
/// // The boundaries are chosen after sorting, so that the partitions
/// // contain about the same number of pairs
/// let boundaries = split_iters.boundaries;
/// assert_eq!(boundaries.len(), num_partitions + 1);
/// assert_eq!(boundaries[0], 0);
/// assert_eq!(boundaries[num_partitions], num_nodes);
///
/// let mut collected = vec![];
/// for (i, iter) in split_iters.iters.into_vec().into_iter().enumerate() {
///     for (src, dst) in iter {
///         // Partition i contains the pairs with source in its boundaries
///         assert!((boundaries[i]..boundaries[i + 1]).contains(&src));
///         collected.push((src, dst));
///     }
/// }
/// assert_eq!(collected, vec![(0, 4), (1, 0), (1, 3), (2, 1), (3, 2)]);
///
/// let bvcomp_tmp_dir = tempfile::tempdir()?;
/// let bvcomp_out_dir = tempfile::tempdir()?;
///
/// // Convert pairs to labeled form and compress
/// let split_iters = pair_sorter.sort(
///     unsorted_pairs.par_iter().copied(),
///     no_logs![],
/// )?;
///
/// // Wrap in ParSortedGraph and compress
/// let sorted_graph = ParSortedGraph::from_parts(split_iters.boundaries, split_iters.iters);
/// BvComp::with_basename(bvcomp_out_dir.path().join("graph")).
///     par_comp::<BE, _>(sorted_graph)?;
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
///
/// [`BvCompConf::par_comp`]: crate::graphs::bvgraph::BvCompConf::par_comp
/// [`ParSortedGraph`]: crate::graphs::par_sorted_graph::ParSortedGraph
/// [module documentation]: self
pub struct ParSortPairs<P = NoMerge> {
    num_nodes: usize,
    num_partitions: usize,
    memory_usage: Option<MemoryUsage>,
    _policy: core::marker::PhantomData<P>,
}

impl<P: MergePolicy<(), Output = ()> + AddPolicy<(), State = ()> + Default> ParSortPairs<P> {
    /// See [`try_sort`].
    ///
    /// [`try_sort`]: ParSortPairs::try_sort
    pub fn sort(
        &self,
        pairs: impl ParallelIterator<Item = (usize, usize)>,
        pl: &mut impl ProgressLog,
    ) -> Result<SplitIters<SortedPairIter<P>>> {
        self.try_sort::<std::convert::Infallible>(pairs.map(Ok), pl)
    }

    /// Sorts the output of the provided parallel iterator, returning a
    /// [`SplitIters`] structure.
    ///
    /// With deduplication (see [`new_dedup`]), duplicates are also eliminated
    /// during batch serialization.
    ///
    /// [`new_dedup`]: ParSortPairs::new_dedup
    pub fn try_sort<E: Into<anyhow::Error>>(
        &self,
        pairs: impl ParallelIterator<Item = Result<(usize, usize), E>>,
        pl: &mut impl ProgressLog,
    ) -> Result<SplitIters<SortedPairIter<P>>> {
        Ok(strip_labels(self.try_sort_codec(
            DefaultBatchCodec::<P>::default(),
            pairs.map(|pair| -> Result<_> {
                let (src, dst) = pair.map_err(Into::into)?;
                Ok(((src, dst), ()))
            }),
            pl,
        )?))
    }
}

impl_sorter_conf!(ParSortPairs);

impl ParSortPairs {
    /// See [`try_sort_labeled`].
    ///
    /// This is a convenience method for parallel iterators that cannot fail.
    ///
    /// [`try_sort_labeled`]: ParSortPairs::try_sort_labeled
    pub fn sort_labeled<C: BatchCodec, P: ParallelIterator<Item = ((usize, usize), C::Label)>>(
        &self,
        batch_codec: C,
        pairs: P,
        pl: &mut impl ProgressLog,
    ) -> Result<SplitIters<KMergeIters<RunIter<CodecIter<C>>, C::State, C::Policy, Arc<BatchDir>>>>
    {
        self.try_sort_codec::<C, std::convert::Infallible, _>(batch_codec, pairs.map(Ok), pl)
    }

    /// Sorts the output of the provided parallel iterator,
    /// returning a [`SplitIters`] structure.
    ///
    /// This method accepts as type parameter a [`BitSerializer`] and a
    /// [`BitDeserializer`] that are used to serialize and deserialize the
    /// labels.
    ///
    /// The bit deserializer must be [`Clone`] because we need one for each
    /// `BatchIterator`, and there are possible
    /// scenarios in which the deserializer might be stateful.
    ///
    /// Repeated pairs are handled by the [merge policy] of the codec: thus,
    /// this method is available only on instances created by [`new`].
    ///
    /// [`BitSerializer`]: crate::traits::BitSerializer
    /// [`BitDeserializer`]: crate::traits::BitDeserializer
    /// [merge policy]: crate::utils::merge_policy
    /// [`new`]: ParSortPairs::new
    pub fn try_sort_labeled<
        C: BatchCodec,
        E: Into<anyhow::Error>,
        P: ParallelIterator<Item = Result<((usize, usize), C::Label), E>>,
    >(
        &self,
        batch_codec: C,
        pairs: P,
        pl: &mut impl ProgressLog,
    ) -> Result<SplitIters<KMergeIters<RunIter<CodecIter<C>>, C::State, C::Policy, Arc<BatchDir>>>>
    {
        self.try_sort_codec(batch_codec, pairs, pl)
    }
}

impl<P> ParSortPairs<P> {
    /// Sorts in parallel using a given codec.
    fn try_sort_codec<
        C: BatchCodec,
        E: Into<anyhow::Error>,
        I: ParallelIterator<Item = Result<((usize, usize), C::Label), E>>,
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

        sorter.into_split_iters(runs)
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
