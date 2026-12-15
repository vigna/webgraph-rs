/*
 * SPDX-FileCopyrightText: 2024 Tommaso Fontana
 * SPDX-FileCopyrightText: 2024 Sebastiano Vigna
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

//! Layered Label Propagation.
//!
//! An implementation of the _layered label propagation_ algorithm described by
//! Paolo Boldi, Marco Rosa, Massimo Santini, and Sebastiano Vigna in "[Layered
//! Label Propagation: A MultiResolution Coordinate-Free Ordering for
//! Compressing Social Networks][LLP paper]", _Proceedings of the 20th
//! international conference on World Wide Web_, pages 587–596, ACM, 2011.
//!
//! # Requirements
//!
//! The graph provided should be _symmetric_ and _loopless_. If this is not the
//! case, please use [`symmetrize_seq`] to generate a suitable graph.
//!
//! # Memory Requirements
//!
//! LLP requires two `usize` and a boolean per node, plus the memory that is
//! necessary to load the graph. There is also some local memory per thread
//! (hash maps for counting neighbor labels, and, with
//! [`Decoding::Sequential`], the memory used by a sequential iterator on the
//! graph), but it is usually negligible compared to the memory for labels and
//! volumes.
//!
//! # Algorithm
//!
//! Label propagation assigns a _label_ to each node and then iteratively
//! updates every label to the one that maximizes an objective function based on
//! the frequency of labels among the node's neighbors and on a resolution
//! parameter ɣ. Low ɣ values produce few large communities, while high ɣ
//! values produce many small ones. _Layered_ label propagation runs label
//! propagation for several values of ɣ and combines the resulting labelings
//! into a single one that captures community structure at multiple resolutions.
//!
//! Nodes of the resulting labeling that share the same label are likely
//! co-located in the graph, so [permuting the graph] in label order will
//! increase locality, yielding better compression.
//!
//! # Functions
//!
//! - [`layered_label_propagation`]: runs LLP and returns the final combined
//!   labels;
//! - [`layered_label_propagation_labels_only`]: runs LLP and stores
//!   per-ɣ labels to disk, but does not combine them; this is useful when
//!   you want to combine labels in a separate step;
//! - [`combine_labels`]: combines the per-ɣ labels stored on disk by a
//!   previous call to [`layered_label_propagation_labels_only`];
//! - [`labels_to_ranks`]: converts labels to ranks by their natural order,
//!   yielding a permutation that can be passed to [`permute_seq`].
//!
//! # Choosing ɣ Values
//!
//! More values improve the resulting combined labeling, but each value needs a
//! full run of the label propagation algorithm, so there is a trade-off between
//! quality and running time. A common choice is a set exponentially-spaced
//! values, for example ɣ ∈ {1, 1/2, 1/4, …} or ɣ ∈ {1, 1/4, 1/16, …}.
//!
//! [`symmetrize_seq`]: webgraph::transform::symmetrize_seq
//! [permuting the graph]: webgraph::transform::permute_seq
//! [`permute_seq`]: webgraph::transform::permute_seq
//! [LLP paper]: https://vigna.di.unimi.it/papers.php#BRSLLP
use anyhow::{Context, Result, ensure};
use crossbeam_utils::CachePadded;
use dsi_progress_logger::prelude::*;
use epserde::prelude::*;
use mmap_rs::MmapFlags;
use predicates::Predicate;
use preds::PredParams;

use lender::Lender;
use log::info;
use rand::RngExt;
use rand::SeedableRng;
use rand::rngs::SmallRng;
use rand::seq::IndexedRandom;
use rayon::prelude::*;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::ops::Range;
use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::atomic::{AtomicBool, AtomicUsize};
use sux::traits::{IndexedSeq, Succ};
use tempfile::NamedTempFile;
use webgraph::prelude::PermutedGraph;
use webgraph::traits::{LenderIntoIter, RandomAccessGraph};
use webgraph::utils::Granularity;
use webgraph::utils::MmapHelper;

pub(crate) mod gap_cost;
pub(crate) mod label_store;
mod mix64;
/// Stopping predicates for LLP.
pub mod preds;

use sux::RAYON_MIN_LEN;
// This is a bit ugly but prevents from mistakenly interpreting the gap cost
// files as labels files.
const GAP_COST_EXTENSION: &str = "gap";

/// How the successors of the nodes being updated are decoded.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Decoding {
    /// Each visited node is decoded by random access, using
    /// [`successors`](webgraph::traits::RandomAccessGraph::successors).
    RandomAccess,
    /// Each chunk of nodes is decoded sequentially, using
    /// [`iter_from`](webgraph::traits::SequentialLabeling::iter_from) on its
    /// first node, if at least a fraction `min_frac` of its nodes can change
    /// label; otherwise, the nodes that can change are decoded by random
    /// access.
    ///
    /// Sequential decoding is usually much faster than random access, but it
    /// decodes every node of the chunk, even if its label cannot change. It is
    /// possible only when the functional permutation is the identity; the
    /// algorithm fails otherwise.
    Sequential {
        /// The minimum fraction of nodes of a chunk that can change label
        /// for the chunk to be decoded sequentially, in [0 . . 1]: with zero
        /// every chunk is decoded sequentially, and with one only the chunks
        /// whose nodes can all change label; see
        /// [`DEFAULT_MIN_FRAC`](Decoding::DEFAULT_MIN_FRAC).
        min_frac: f64,
    },
}

impl Decoding {
    /// A reasonable default for the `min_frac` field of
    /// [`Sequential`](Decoding::Sequential).
    pub const DEFAULT_MIN_FRAC: f64 = 0.25;
}

/// A structure combining labels and the associated ɣ for serialization.
///
/// This structure is used by [`layered_label_propagation_labels_only`] to store
/// the labels for each ɣ on disk using [ε-serde].
///
/// [ε-serde]: epserde
#[derive(Epserde, Debug, Clone)]
pub struct LabelsAndGamma<A> {
    pub gamma: f64,
    pub labels: A,
}

/// Runs layered label propagation on the provided symmetric graph and returns
/// the resulting labels.
///
/// Note that no symmetry check is performed, but in that case the algorithm
/// usually will not give satisfactory results.
///
/// # Arguments
///
/// * `sym_graph` - The symmetric graph to run LLP on.
///
/// * `deg_cumul` - The degree cumulative distribution of the graph, as in
///   [`par_apply`]. It is used to split the nodes into chunks with a similar
///   number of arcs when computing the cost of the labels and, if the
///   functional permutation is the identity, when updating them.
///
/// * `gammas` - The ɣ values to use in the LLP algorithm.
///
/// * `granularity` - The granularity of the parallel processing.
///   This is an advanced option: see
///   [`par_apply`].
///
/// * `seed` - The seed to use for pseudorandom number generation.
///
/// * `predicate` - The stopping criterion for the iterations of the algorithm.
///
/// * `func_perm_gen` - A generator for the functional permutation
///   used in each iteration of the algorithm, given the number of
///   nodes and two random seeds. The typical intended usage is
///
///   ```ignore
///   |n: usize, s0: u64, s1: u64| {
///       let funcperm = funcperm::murmur(n as u64, s0, s1);
///       move |x| funcperm.get(x)
///   }
///   ```
///
///   which will use a MurmurHash-based functional permutation
///   from the [`funcperm`] crate, but you can use other techniques
///   as long as two `u64`s are sufficient for initialization.
///   You can pass
///
///   ```ignore
///   |_: usize, _: u64, _: u64| |x: u64| x
///   ```
///
///   to get the identity permutation (i.e., no permutation at all). Whether
///   a permutation is the identity is checked at each update by evaluating
///   it on all nodes in parallel. With any other permutation, the nodes are
///   split into chunks with the same number of nodes, as the nodes visited
///   by a chunk are scattered over the graph, and
///   [`par_node_apply`] is used instead of [`par_apply`].
///
/// * `decoding` - How successor lists are decoded: see [`Decoding`].
///   [`Decoding::Sequential`] requires the identity permutation.
///
/// * `work_dir` - The directory where the labels will be stored; it is created
///   if it does not exist.
///
/// [`par_apply`]: webgraph::traits::SequentialLabeling::par_apply
/// [`par_node_apply`]: webgraph::traits::SequentialLabeling::par_node_apply
/// [`funcperm`]: https://docs.rs/funcperm/latest/funcperm/
#[allow(clippy::too_many_arguments)]
pub fn layered_label_propagation<'g, R: RandomAccessGraph + Sync, F: Fn(u64) -> u64 + Send + Sync>(
    sym_graph: &'g R,
    deg_cumul: &(impl for<'a> Succ<Input = u64, Output<'a> = u64> + IndexedSeq + Send + Sync),
    gammas: Vec<f64>,
    granularity: Granularity,
    seed: u64,
    predicate: impl Predicate<preds::PredParams>,
    func_perm_gen: impl Fn(usize, u64, u64) -> F,
    decoding: Decoding,
    work_dir: impl AsRef<Path>,
) -> Result<Box<[usize]>>
where
    for<'b> LenderIntoIter<'b, R::Lender<'g>>: Clone,
{
    if sym_graph.num_nodes() == 0 {
        return Ok(Box::default());
    }
    // compute the labels
    layered_label_propagation_labels_only(
        sym_graph,
        deg_cumul,
        gammas,
        granularity,
        seed,
        predicate,
        func_perm_gen,
        decoding,
        &work_dir,
    )?;
    // merge them
    combine_labels(work_dir)
}

/// Computes and stores on disk the labels for the given gammas, but
/// does not combine them. For the arguments look at
/// [`layered_label_propagation`].
///
/// Labels are stored with [ε-serde] as a [`LabelsAndGamma`] struct, which contains
/// the gamma and the labels array, with name `labels_{gamma}.bin` (e.g.,
/// `labels_0.25.bin`). The log-gap cost of the resulting labels is also computed
/// and stored with [ε-serde] as an `f64` with name `labels_{gamma}.gap`.
///
/// Labels stored in `work_dir` by previous calls are kept, except for those
/// with the same gamma, which are overwritten.
///
/// # Implementation notes
///
/// The labels and gap costs are stored separately because we reuse the labels
/// as a support to compute the inverse permutation that is necessary to compute
/// the gap cost. This approach saves a large-array allocation but requires to
/// dump the labels before computing the gap cost.
///
/// [ε-serde]: epserde
#[allow(clippy::too_many_arguments)]
pub fn layered_label_propagation_labels_only<
    'g,
    R: RandomAccessGraph + Sync,
    F: Fn(u64) -> u64 + Send + Sync,
>(
    sym_graph: &'g R,
    deg_cumul: &(impl for<'a> Succ<Input = u64, Output<'a> = u64> + IndexedSeq + Send + Sync),
    gammas: Vec<f64>,
    granularity: Granularity,
    seed: u64,
    predicate: impl Predicate<preds::PredParams>,
    func_perm_gen: impl Fn(usize, u64, u64) -> F,
    decoding: Decoding,
    work_dir: impl AsRef<Path>,
) -> Result<()>
where
    for<'b> LenderIntoIter<'b, R::Lender<'g>>: Clone,
{
    // work-around to make TempDir Live as much as needed but only create it if
    // the user didn't provide a work_dir, which can also be a TempDir.
    let work_path = work_dir.as_ref();
    // Debug formatting always prints a decimal point or an exponent, so these
    // names never clash with those of previous versions, which were numbered
    let labels_path = |gamma: f64| work_path.join(format!("labels_{gamma:?}.bin"));
    const IMPROV_WINDOW: usize = 10;
    let num_nodes = sym_graph.num_nodes();
    // No labels are stored for an empty graph
    if num_nodes == 0 {
        return Ok(());
    }
    // We do this now because labels are stored only at the end of the
    // computation for the first gamma, which might take hours
    std::fs::create_dir_all(work_path)
        .with_context(|| format!("Could not create work directory {}", work_path.display()))?;
    let num_threads = rayon::current_num_threads();

    let mut can_change = Vec::with_capacity(num_nodes as _);
    can_change.extend((0..num_nodes).map(|_| AtomicBool::new(true)));
    let mut label_store = label_store::LabelStore::new(num_nodes as _);
    // init the gamma progress logger
    let mut gamma_pl = progress_logger![
        display_memory = true,
        item_name = "gamma",
        expected_updates = Some(gammas.len()),
    ];

    // init the iteration progress logger
    let mut iter_pl = progress_logger![item_name = "update"];

    let hash_map_init = Ord::max(sym_graph.num_arcs() / sym_graph.num_nodes() as u64, 16) as usize;

    // init the update progress logger
    let mut update_pl = concurrent_progress_logger![item_name = "node", local_speed = true];

    let mut costs = Vec::with_capacity(gammas.len());

    gamma_pl.start("Starting Layered Label Propagation...");
    gamma_pl.info(format_args!(
        "Running {num_threads} threads; stopping criterion: {predicate}"
    ));

    for (gamma_index, gamma) in gammas.iter().enumerate() {
        // Reset mutable state for the next gamma
        iter_pl.start(format!(
            "Starting iterations with gamma={} ({}/{})...",
            gamma,
            gamma_index + 1,
            gammas.len(),
        ));
        label_store.init();
        can_change
            .par_iter()
            .with_min_len(RAYON_MIN_LEN)
            .for_each(|c| c.store(true, Ordering::Relaxed));

        let mut obj_func = 0.0;
        let mut prev_gain = f64::MAX;
        let mut improv_window: VecDeque<_> = vec![1.0; IMPROV_WINDOW].into();

        let mut rand = SmallRng::seed_from_u64(seed);

        for update in 0.. {
            update_pl.expected_updates(num_nodes);
            update_pl.start(format!(
                "Starting update {} (for gamma={}, {}/{})...",
                update,
                gamma,
                gamma_index + 1,
                gammas.len()
            ));

            let (s0, s1): (u64, u64) = (rand.random(), rand.random());
            let func_perm = func_perm_gen(num_nodes, s0, s1);
            // The generators used to break ties depend on the seed and on
            // the update, even if the functional permutation ignores its
            // seeds
            let update_seed = s0 ^ s1.rotate_left(32);

            let identity = is_identity(&func_perm, num_nodes);
            ensure!(
                identity || decoding == Decoding::RandomAccess,
                "Sequential decoding requires the identity permutation"
            );

            // If this iteration modified anything (early stop)
            let modified = CachePadded::new(AtomicUsize::new(0));

            let ctx = UpdateCtx {
                label_store: &label_store,
                can_change: &can_change,
                gamma: *gamma,
                hash_map_init,
                modified: &modified,
            };

            let update_chunk = |range: Range<usize>| {
                let mut rand = SmallRng::seed_from_u64(
                    update_seed ^ (range.start as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15),
                );
                let mut majorities = Vec::new();
                let mut local_obj_func = 0.0;

                let sequential = match decoding {
                    Decoding::RandomAccess => false,
                    Decoding::Sequential { min_frac } => {
                        enough_can_change(&can_change[range.clone()], min_frac)
                    }
                };

                if sequential {
                    let mut iter = sym_graph.iter_from(range.start);
                    for _ in range {
                        // Every successor list must be decoded to keep the
                        // iterator in sync, even if the node cannot change
                        let (node, succ) = iter.next().unwrap();
                        if ctx.take(node) {
                            let succ = succ.into_iter();
                            let succ_again = succ.clone();
                            local_obj_func +=
                                ctx.update(node, succ, || succ_again, &mut majorities, &mut rand);
                        }
                    }
                } else {
                    for node in range {
                        let node = func_perm(node as u64) as usize;
                        if ctx.take(node) {
                            local_obj_func += ctx.update(
                                node,
                                sym_graph.successors(node),
                                || sym_graph.successors(node),
                                &mut majorities,
                                &mut rand,
                            );
                        }
                    }
                }
                local_obj_func
            };
            let fold =
                |delta_obj_func_0: f64, delta_obj_func_1| delta_obj_func_0 + delta_obj_func_1;

            let delta_obj_func = if identity {
                sym_graph.par_apply(update_chunk, fold, granularity, deg_cumul, &mut update_pl)
            } else {
                // The permutation scatters the nodes of a chunk, so the
                // number of arcs of a chunk of consecutive nodes says nothing
                // about the work it requires. The granularity is converted
                // to nodes here, as the graph might not return its number of
                // arcs through get_num_arcs.
                let node_granularity =
                    granularity.node_granularity(num_nodes, Some(sym_graph.num_arcs()));
                sym_graph.par_node_apply(
                    update_chunk,
                    fold,
                    Granularity::Nodes(node_granularity),
                    &mut update_pl,
                )
            };

            update_pl.done_with_count(num_nodes);
            iter_pl.update_and_display();

            obj_func += delta_obj_func;
            let gain = if obj_func > 0.0 {
                delta_obj_func / obj_func
            } else {
                0.0
            };
            let gain_impr = if prev_gain > 0.0 {
                (prev_gain - gain) / prev_gain
            } else {
                0.0
            };
            prev_gain = gain;
            improv_window.pop_front();
            improv_window.push_back(gain_impr);
            let avg_gain_impr = improv_window.iter().sum::<f64>() / IMPROV_WINDOW as f64;

            info!("Gain: {gain}");
            info!("Gain improvement: {gain_impr}");
            info!("Average gain improvement: {avg_gain_impr}");
            info!("Modified: {}", modified.load(Ordering::Relaxed),);

            if predicate.eval(&PredParams {
                num_nodes: sym_graph.num_nodes(),
                num_arcs: sym_graph.num_arcs(),
                gain,
                avg_gain_impr,
                modified: modified.load(Ordering::Relaxed),
                update,
            }) || modified.load(Ordering::Relaxed) == 0
            {
                break;
            }
        }

        iter_pl.done();

        // Save labels
        let (labels, volumes) = label_store.labels_and_volumes();
        // We use the volume array to compute the sorting permutation of the
        // labels.
        let perm = volumes;

        perm.par_iter_mut()
            .with_min_len(RAYON_MIN_LEN)
            .enumerate()
            .for_each(|(i, x)| *x = i);
        // Sort by label
        perm.par_sort_unstable_by(|&a, &b| labels[a].cmp(&labels[b]).then_with(|| a.cmp(&b)));

        // store the labels on disk with their cost and gamma
        let labels_store = LabelsAndGamma {
            gamma: *gamma,
            labels: &*labels,
        };

        let labels_path = labels_path(*gamma);

        unsafe {
            labels_store
                .store(&labels_path)
                .context("Could not serialize labels")
        }?;

        let inv_perm = labels;

        // We temporarily use the label array from the label store to compute
        // the inverse permutation. It will be reinitialized at the next
        // iteration anyway.
        invert_permutation(perm, inv_perm);

        update_pl.expected_updates(num_nodes);
        update_pl.start("Computing log-gap cost...");

        let gap_cost = gap_cost::compute_log_gap_cost(
            PermutedGraph::new(sym_graph, &inv_perm),
            granularity,
            deg_cumul,
            &mut update_pl,
        );

        update_pl.done();

        info!("Log-gap cost: {}", gap_cost);
        costs.push(gap_cost);

        unsafe {
            gap_cost
                .store(labels_path.with_extension(GAP_COST_EXTENSION))
                .context("Could not serialize gap cost")
        }?;

        gamma_pl.update_and_display();
    }

    gamma_pl.done();

    Ok(())
}

/// The shared state needed to update labels.
struct UpdateCtx<'a> {
    label_store: &'a label_store::LabelStore,
    can_change: &'a [AtomicBool],
    gamma: f64,
    /// The initial capacity of the hash map counting the labels of the
    /// successors of a node.
    hash_map_init: usize,
    /// The number of labels modified by the current update.
    modified: &'a AtomicUsize,
}

impl UpdateCtx<'_> {
    /// Returns whether the label of a node can change, and marks the node as
    /// not changeable; it will be marked again if a successor changes label.
    ///
    /// Note that here we are using a heuristic optimization: if no neighbor
    /// has changed, the label of a node cannot change. If gamma != 0, this is
    /// not necessarily true, as a node might need to change its value just
    /// because of a change of volume of the adjacent labels.
    #[inline(always)]
    fn take(&self, node: usize) -> bool {
        if !self.can_change[node].load(Ordering::Relaxed) {
            return false;
        }
        self.can_change[node].store(false, Ordering::Relaxed);
        true
    }

    /// Updates the label of a node given its successors, returning the
    /// change in the objective function.
    ///
    /// If the label changes, the successors are needed a second time, and
    /// they are obtained from `succ_again`. The vector `majorities` is
    /// scratch space that is reused for all nodes of a chunk.
    #[inline(always)]
    fn update<I: IntoIterator<Item = usize>>(
        &self,
        node: usize,
        succ: impl IntoIterator<Item = usize>,
        succ_again: impl FnOnce() -> I,
        majorities: &mut Vec<usize>,
        rand: &mut SmallRng,
    ) -> f64 {
        let mut map = HashMap::with_capacity_and_hasher(self.hash_map_init, mix64::Mix64Builder);
        let mut degree = 0_usize;

        // compute the frequency of successor labels
        for s in succ {
            degree += 1;
            map.entry(self.label_store.label(s))
                .and_modify(|counter| *counter += 1)
                .or_insert(1_usize);
        }
        if degree == 0 {
            return 0.0;
        }

        // add the current label to the map
        let curr_label = self.label_store.label(node);
        map.entry(curr_label).or_insert(0_usize);

        let mut max = f64::NEG_INFINITY;
        let mut old = 0.0;
        majorities.clear();
        // compute the most entropic label
        for (&label, &count) in map.iter() {
            // For replication of the results of the Java version, one needs to
            // decrement the volume of the current value the Java version does
            // (see the commented code below).
            //
            // Note that this is not exactly equivalent to the behavior of the
            // Java version, as during the execution of this loop if another
            // thread reads the volume of the current label it will get a value
            // larger by one WRT the Java version.
            let volume = self.label_store.volume(label); // - (label == curr_label) as usize;
            let val = (1.0 + self.gamma) * count as f64 - self.gamma * (volume + 1) as f64;

            if max == val {
                majorities.push(label);
            }

            if val > max {
                majorities.clear();
                max = val;
                majorities.push(label);
            }

            if label == curr_label {
                old = val;
            }
        }
        // randomly break ties
        let next_label = *majorities.choose(rand).unwrap();
        // if the label changed we need to update the label store
        // and signal that this could change the neighbor nodes
        if next_label != curr_label {
            self.modified.fetch_add(1, Ordering::Relaxed);
            for s in succ_again() {
                self.can_change[s].store(true, Ordering::Relaxed);
            }
            self.label_store.update(node, next_label);
        }
        max - old
    }
}

/// Returns whether at least a fraction `min_frac` of the nodes of a nonempty
/// chunk can change label, given the flags of the nodes of the chunk.
///
/// The scan stops as soon as enough nodes have been found.
fn enough_can_change(can_change: &[AtomicBool], min_frac: f64) -> bool {
    let threshold = (min_frac * can_change.len() as f64).ceil() as usize;
    !can_change.is_empty()
        && can_change
            .iter()
            .filter(|c| c.load(Ordering::Relaxed))
            .take(threshold)
            .count()
            == threshold
}

/// Returns whether a functional permutation of a set of nodes is the
/// identity.
///
/// The nodes are checked in parallel, stopping at the first node that is not
/// fixed.
fn is_identity(func_perm: &(impl Fn(u64) -> u64 + Sync), num_nodes: usize) -> bool {
    (0..num_nodes)
        .into_par_iter()
        .with_min_len(RAYON_MIN_LEN)
        .all(|x| func_perm(x as u64) == x as u64)
}

/// Combines the labels computed by LLP into a final labels array.
///
/// All labels in the folder (i.e., all files named `labels_*.bin`, with the
/// associated `labels_*.gap` files) are combined, including those stored by
/// previous calls to [`layered_label_propagation_labels_only`].
///
/// * `work_dir` - The folder where the labels to combine are.
pub fn combine_labels(work_dir: impl AsRef<Path>) -> Result<Box<[usize]>> {
    let mut gammas = vec![];
    let iter = std::fs::read_dir(work_dir.as_ref())?
        .filter_map(Result::ok)
        .filter(|path| {
            let path_name = path.file_name();
            let path_str = path_name.to_string_lossy();
            path_str.starts_with("labels_")
                && path_str.ends_with(".bin")
                && path.file_type().is_ok_and(|ft| ft.is_file())
        });

    let mut num_nodes = None;
    for path in iter {
        let path = work_dir.as_ref().join(path.file_name());
        // we only need the cost and gamma here, so we mmap it to ignore the
        // actual labels which will be needed only later
        let res = unsafe {
            <LabelsAndGamma<Vec<usize>>>::mmap(&path, Flags::default())
                .with_context(|| format!("Could not load labels from {}", path.to_string_lossy(),))
        }?;

        let gap_cost_path = path.with_extension(GAP_COST_EXTENSION);

        let gap_cost = unsafe {
            f64::load_full(&gap_cost_path).with_context(|| {
                format!(
                    "Could not load gap_cost from {}",
                    gap_cost_path.to_string_lossy(),
                )
            })
        }?;

        let res = res.uncase();

        info!(
            "Found labels from {:?} with gamma {} and num_nodes {}, and cost {} from {:?}",
            path.to_string_lossy(),
            res.gamma,
            res.labels.len(),
            gap_cost,
            gap_cost_path.to_string_lossy(),
        );

        match &mut num_nodes {
            num_nodes @ None => {
                *num_nodes = Some(res.labels.len());
            }
            Some(num_nodes) => {
                if res.labels.len() != *num_nodes {
                    anyhow::bail!(
                        "Labels '{}' have length {} while we expected {}.",
                        path.to_string_lossy(),
                        res.labels.len(),
                        num_nodes
                    );
                }
            }
        }
        gammas.push((gap_cost, res.gamma, path));
    }

    if gammas.is_empty() {
        anyhow::bail!("No labels were found in {}", work_dir.as_ref().display());
    }

    // temp_perm is only sorted unstably or scanned. It should work reasonably
    // even if it doesn't fit in memory.
    let temp_file =
        NamedTempFile::new().context("Could not create temporary file for combination")?;
    let mut temp_perm = MmapHelper::new(&temp_file, MmapFlags::SEQUENTIAL, num_nodes.unwrap())?;

    // compute the indices that sorts the gammas by cost
    // sort in descending order
    gammas.sort_by(|(a, _, _), (b, _, _)| b.total_cmp(a));

    // the best gamma is the last because it has the min cost
    let (best_gamma_cost, best_gamma, best_gamma_path) = gammas.last().unwrap();
    let (worst_gamma_cost, worst_gamma, _worst_gamma_path) = &gammas[0];
    info!(
        "Best gamma: {}\twith log-gap cost {}",
        best_gamma, best_gamma_cost
    );
    info!(
        "Worst gamma: {}\twith log-gap cost {}",
        worst_gamma, worst_gamma_cost
    );

    let mut result_labels = unsafe {
        <LabelsAndGamma<Vec<usize>>>::load_mem(best_gamma_path)
            .context("Could not load labels from best gamma")
    }?
    .uncase()
    .labels
    .to_vec();

    let mmap_flags = Flags::TRANSPARENT_HUGE_PAGES | Flags::RANDOM_ACCESS;
    for (i, (cost, gamma, gamma_path)) in gammas.iter().enumerate() {
        info!(
            "Starting step {} with gamma {} cost {} and labels {:?}...",
            i, gamma, cost, gamma_path
        );
        let labels = unsafe {
            <LabelsAndGamma<Vec<usize>>>::load_mmap(gamma_path, mmap_flags)
                .context("Could not load labels")
        }?;

        combine(
            &mut result_labels,
            labels.uncase().labels,
            temp_perm.as_mut(),
        )
        .context("Could not combine labels")?;
        drop(labels); // explicit drop so we free labels before loading best_labels

        // This recombination with the best labels does not appear in the paper, but
        // it is not harmful and fixes a few corner cases in which experimentally
        // LLP does not perform well. It was introduced by Marco Rosa in the Java
        // LAW code.
        info!(
            "Recombining with gamma {} cost {} and labels {:?}...",
            best_gamma, best_gamma_cost, best_gamma_path
        );
        let best_labels = unsafe {
            <LabelsAndGamma<Vec<usize>>>::load_mmap(best_gamma_path, mmap_flags)
                .context("Could not load labels from best gamma")
        }?;
        let number_of_labels = combine(
            &mut result_labels,
            best_labels.uncase().labels,
            temp_perm.as_mut(),
        )?;
        info!("Number of labels: {}", number_of_labels);
    }

    Ok(result_labels.into_boxed_slice())
}

/// Combines the labels from two permutations into a single one.
fn combine(result: &mut [usize], labels: &[usize], temp_perm: &mut [usize]) -> Result<usize> {
    // re-init the permutation
    temp_perm
        .par_iter_mut()
        .with_min_len(RAYON_MIN_LEN)
        .enumerate()
        .for_each(|(i, x)| *x = i);
    // permute by the devilish function
    temp_perm.par_sort_unstable_by(|&a, &b| {
        (result[labels[a]].cmp(&result[labels[b]]))
            .then_with(|| labels[a].cmp(&labels[b]))
            .then_with(|| result[a].cmp(&result[b]))
            .then_with(|| a.cmp(&b)) // to make it stable
    });
    let mut prev_labels = (result[temp_perm[0]], labels[temp_perm[0]]);
    let mut curr_label = 0;
    result[temp_perm[0]] = curr_label;

    for i in 1..temp_perm.len() {
        let curr_labels = (result[temp_perm[i]], labels[temp_perm[i]]);
        if prev_labels != curr_labels {
            curr_label += 1;
            prev_labels = curr_labels
        }
        result[temp_perm[i]] = curr_label;
    }

    Ok(curr_label + 1)
}

/// Inverts a permutation.
///
/// If `perm` is not a permutation, the content of `inv_perm` is unspecified.
///
/// # Panics
///
/// Panics if an element of `perm` is not smaller than the length of
/// `inv_perm`.
pub fn invert_permutation(perm: &[usize], inv_perm: &mut [usize]) {
    // SAFETY: AtomicUsize and usize have the same layout, and we have exclusive
    // access to the slice.
    let inv_perm = unsafe { &*(std::ptr::from_mut(inv_perm) as *const [AtomicUsize]) };
    perm.par_iter()
        .with_min_len(RAYON_MIN_LEN)
        .enumerate()
        // The stores are atomic because if perm is not a permutation more than
        // one thread might write the same element
        .for_each(|(i, &x)| inv_perm[x].store(i, Ordering::Relaxed));
}

/// Computes the ranks of a slice of labels by their natural order.
pub fn labels_to_ranks(labels: &[usize]) -> Box<[usize]> {
    let mut llp_perm = (0..labels.len()).collect::<Vec<_>>().into_boxed_slice();
    llp_perm.par_sort_by(|&a, &b| labels[a].cmp(&labels[b]));
    let mut llp_inv_perm = vec![0; llp_perm.len()].into_boxed_slice();
    invert_permutation(llp_perm.as_ref(), llp_inv_perm.as_mut());
    llp_inv_perm
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_enough_can_change() {
        const LEN: usize = 100;
        let flags = |num_true| -> Vec<AtomicBool> {
            // The nodes that can change are at the end of the chunk
            (0..LEN)
                .map(|i| AtomicBool::new(i >= LEN - num_true))
                .collect()
        };
        assert!(!enough_can_change(&flags(24), 0.25));
        assert!(enough_can_change(&flags(25), 0.25));
        assert!(enough_can_change(&flags(LEN), 0.25));
        assert!(enough_can_change(&flags(LEN), 1.0));
        assert!(!enough_can_change(&flags(LEN - 1), 1.0));
        // Always
        assert!(enough_can_change(&flags(0), 0.0));
        // Never
        assert!(!enough_can_change(&flags(LEN), 2.0));
        assert!(!enough_can_change(&[], 0.0));
    }

    #[test]
    fn test_is_identity() {
        for num_nodes in [1, 2, 3, 1000] {
            assert!(is_identity(&|x| x, num_nodes));
        }
        // Swaps the first two nodes
        assert!(!is_identity(&|x| if x < 2 { 1 - x } else { x }, 1000));
        // Swaps the two middle nodes
        assert!(!is_identity(
            &|x| match x {
                499 => 500,
                500 => 499,
                x => x,
            },
            1000
        ));
        // Swaps the last two nodes
        assert!(!is_identity(
            &|x| match x {
                998 => 999,
                999 => 998,
                x => x,
            },
            1000
        ));
        // Swaps two nodes that are not the first, the middle, or the last one
        assert!(!is_identity(
            &|x| match x {
                1 => 2,
                2 => 1,
                x => x,
            },
            1000
        ));
        let murmur = funcperm::murmur(1000, 0, 0);
        assert!(!is_identity(&|x| murmur.get(x), 1000));
    }
}
