/*
 * SPDX-FileCopyrightText: 2025 Sebastiano Vigna
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

//! Tests for KMergeIters and ParSorter.

#[cfg(not(miri))]
use anyhow::Result;
#[cfg(not(miri))]
use dsi_bitstream::prelude::*;
#[cfg(not(miri))]
use dsi_progress_logger::no_logs;
#[cfg(not(miri))]
use rayon::prelude::*;
#[cfg(not(miri))]
use webgraph::graphs::par_sorted_graph::ParSortedGraph;
use webgraph::traits::CountRepeats;
use webgraph::utils::kmerge_iters::KMergeIters;
use webgraph::utils::{Dedup, NoMerge, WithMerge};
#[cfg(not(miri))]
use webgraph::utils::{MemoryUsage, ParSorter};

/// The boundaries and the iterators of a sorted graph.
#[cfg(not(miri))]
type Parts<I> = (Box<[usize]>, Box<[I]>);

/// A [`KMergeIters`] on vectors of unlabeled pairs.
type KMerge = KMergeIters<std::vec::IntoIter<((usize, usize), ())>, (), NoMerge>;

/// A deduplicating [`KMergeIters`] on vectors of unlabeled pairs.
type KMergeDedup = KMergeIters<std::vec::IntoIter<((usize, usize), ())>, (), Dedup>;

/// Returns an iterator on unlabeled versions of the given pairs.
fn unlabeled(pairs: &[(usize, usize)]) -> std::vec::IntoIter<((usize, usize), ())> {
    pairs
        .iter()
        .map(|&pair| (pair, ()))
        .collect::<Vec<_>>()
        .into_iter()
}

/// Returns the pairs of a merge, without labels.
fn keys<L>(merged: impl Iterator<Item = ((usize, usize), L)>) -> Vec<(usize, usize)> {
    merged.map(|(pair, _)| pair).collect()
}

/// Checks that a sorted graph has `num_partitions` partitions, that its
/// boundaries start at zero and end at `num_nodes`, that each partition
/// contains only pairs whose source is within its boundaries, and that the
/// concatenation of the partitions is sorted; returns the concatenation,
/// without labels.
#[cfg(not(miri))]
fn collect_parts<L>(
    (boundaries, iters): Parts<impl Iterator<Item = ((usize, usize), L)>>,
    num_partitions: usize,
    num_nodes: usize,
) -> Vec<(usize, usize)> {
    assert_eq!(boundaries.len(), num_partitions + 1);
    assert_eq!(boundaries[0], 0);
    assert_eq!(*boundaries.last().unwrap(), num_nodes);
    assert!(boundaries.is_sorted());
    assert_eq!(iters.len(), boundaries.len() - 1);
    let mut all = vec![];
    for (i, iter) in iters.into_iter().enumerate() {
        for (pair, _) in iter {
            assert!(
                (boundaries[i]..boundaries[i + 1]).contains(&pair.0),
                "source {} out of partition {i}",
                pair.0
            );
            all.push(pair);
        }
    }
    assert!(all.is_sorted(), "partitions are not sorted");
    all
}

// ── KMergeIters ──

#[test]
fn test_kmerge_iters_sum_and_collect() {
    let a = KMerge::new(vec![unlabeled(&[(0, 1), (2, 3)])]);
    let b = KMerge::new(vec![unlabeled(&[(1, 2), (3, 4)])]);
    let merged: KMerge = vec![a, b].into_iter().sum();
    assert_eq!(keys(merged), [(0, 1), (1, 2), (2, 3), (3, 4)]);

    let a = KMerge::new(vec![unlabeled(&[(0, 0)])]);
    let b = KMerge::new(vec![unlabeled(&[(1, 0)])]);
    let merged: KMerge = vec![a, b].into_iter().collect();
    assert_eq!(keys(merged), [(0, 0), (1, 0)]);

    // Sum and collect of labeled into-iterators
    let iters = vec![
        vec![((0, 1), 10), ((2, 3), 30)],
        vec![((1, 2), 20), ((3, 4), 40)],
    ];
    let merged: KMergeIters<_, usize> = iters.clone().into_iter().sum();
    let expected = [((0, 1), 10), ((1, 2), 20), ((2, 3), 30), ((3, 4), 40)];
    assert_eq!(merged.collect::<Vec<_>>(), expected);
    let merged: KMergeIters<_, usize> = iters.into_iter().collect();
    assert_eq!(merged.collect::<Vec<_>>(), expected);
}

#[test]
fn test_kmerge_iters_default_extend_and_add_assign() {
    let merged = KMerge::default();
    assert_eq!(merged.count(), 0);

    let mut merged = KMerge::default();
    merged.extend(vec![unlabeled(&[(0, 1), (2, 3)]), unlabeled(&[(1, 0)])]);
    assert_eq!(keys(merged), [(0, 1), (1, 0), (2, 3)]);

    let mut merged = KMerge::new(vec![unlabeled(&[(0, 0)])]);
    merged.extend(vec![
        KMerge::new(vec![unlabeled(&[(1, 0)])]),
        KMerge::new(vec![unlabeled(&[(2, 0)])]),
    ]);
    assert_eq!(keys(merged), [(0, 0), (1, 0), (2, 0)]);

    let mut merged = KMerge::default();
    merged.extend(vec![vec![((0, 0), ()), ((2, 0), ())], vec![((1, 0), ())]]);
    assert_eq!(keys(merged), [(0, 0), (1, 0), (2, 0)]);

    let mut merged = KMerge::new(vec![unlabeled(&[(0, 0), (2, 2)])]);
    merged += KMerge::new(vec![unlabeled(&[(1, 1)])]);
    assert_eq!(keys(merged), [(0, 0), (1, 1), (2, 2)]);

    let mut merged = KMerge::default();
    merged += vec![((0, 1), ()), ((2, 3), ())];
    assert_eq!(keys(merged), [(0, 1), (2, 3)]);
}

#[test]
fn test_kmerge_iters_exact_size_iterator() {
    let merged = KMerge::new(vec![
        unlabeled(&[(0, 0), (1, 0)]),
        unlabeled(&[(2, 0), (3, 0), (4, 0)]),
    ]);
    assert_eq!(merged.len(), 5);
    assert_eq!(merged.size_hint(), (5, Some(5)));

    // All pairs might be equal
    let merged = KMergeDedup::new(vec![unlabeled(&[(0, 0), (1, 0)]), unlabeled(&[(0, 0)])]);
    assert_eq!(merged.size_hint(), (1, Some(3)));
}

/// An iterator on labeled pairs whose `next` panics once, at the given call.
struct PanicOnce {
    pairs: std::vec::IntoIter<((usize, usize), String)>,
    calls: usize,
    panic_at: usize,
}

impl Iterator for PanicOnce {
    type Item = ((usize, usize), String);

    fn next(&mut self) -> Option<Self::Item> {
        self.calls += 1;
        if self.calls == self.panic_at {
            panic!("PanicOnce");
        }
        self.pairs.next()
    }
}

/// Checks that a merge whose iterator panicked, if the panic is caught, goes
/// on returning all pairs with their labels.
#[test]
fn test_kmerge_iters_caught_panic() {
    let iter = |pairs: &[(usize, &str)], panic_at| PanicOnce {
        pairs: pairs
            .iter()
            .map(|&(src, label)| ((src, 0), label.to_owned()))
            .collect::<Vec<_>>()
            .into_iter(),
        calls: 0,
        panic_at,
    };
    // The first iterator panics when the merge asks for its second pair
    let mut merged = KMergeIters::<_, String>::new([
        iter(&[(0, "a0"), (2, "a2")], 2),
        iter(&[(1, "b1"), (3, "b3")], 0),
    ]);
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| merged.next()));
    assert!(result.is_err());
    assert_eq!(
        merged.collect::<Vec<_>>(),
        [
            ((0, 0), "a0".to_owned()),
            ((1, 0), "b1".to_owned()),
            ((2, 0), "a2".to_owned()),
            ((3, 0), "b3".to_owned())
        ]
    );
}

/// Checks the length and the count of merges whose iterators are partially
/// consumed or exhausted, also after appending a merge to another one.
#[test]
fn test_kmerge_iters_len_after_exhaustion() {
    let mut merged = KMerge::new(vec![
        unlabeled(&[(0, 0)]),
        unlabeled(&[(1, 0), (3, 0)]),
        unlabeled(&[(2, 0)]),
    ]);
    assert_eq!(merged.next().map(|(pair, _)| pair), Some((0, 0)));
    assert_eq!(merged.next().map(|(pair, _)| pair), Some((1, 0)));
    assert_eq!(merged.len(), 2);
    assert_eq!(merged.clone().count(), 2);

    let mut other = KMerge::new(vec![unlabeled(&[(5, 0)]), unlabeled(&[(4, 0)])]);
    assert_eq!(other.next().map(|(pair, _)| pair), Some((4, 0)));
    merged += other;
    assert_eq!(merged.len(), 3);
    assert_eq!(merged.clone().count(), 3);
    assert_eq!(keys(merged), [(2, 0), (3, 0), (5, 0)]);
}

#[test]
fn test_kmerge_iters_dedup() {
    let iters = || {
        vec![
            unlabeled(&[(0, 1), (0, 1), (2, 3)]),
            unlabeled(&[(0, 1), (1, 2), (2, 3)]),
        ]
    };
    assert_eq!(keys(KMergeDedup::new(iters())), [(0, 1), (1, 2), (2, 3)]);
    assert_eq!(KMergeDedup::new(iters()).count(), 3);

    let a = KMergeDedup::new(vec![unlabeled(&[(0, 1), (0, 1)])]);
    let b = KMergeDedup::new(vec![unlabeled(&[(0, 1), (1, 2)])]);
    let merged: KMergeDedup = vec![a, b].into_iter().sum();
    assert_eq!(keys(merged), [(0, 1), (1, 2)]);
}

#[test]
fn test_kmerge_iters_merge() {
    let iters = || {
        vec![
            vec![((0, 1), 1_u64), ((0, 2), 1), ((2, 0), 2)],
            vec![((0, 1), 2), ((1, 1), 1)],
            vec![((0, 1), 3), ((2, 0), 1), ((3, 3), 1)],
        ]
        .into_iter()
        .map(Vec::into_iter)
    };
    type Merge<I> = KMergeIters<I, u64, WithMerge<CountRepeats>>;
    assert_eq!(
        Merge::new(iters()).collect::<Vec<_>>(),
        [
            ((0, 1), 6),
            ((0, 2), 1),
            ((1, 1), 1),
            ((2, 0), 3),
            ((3, 3), 1)
        ]
    );
    assert_eq!(Merge::new(iters()).count(), 5);
    assert_eq!(KMergeIters::<_, u64, Dedup>::new(iters()).count(), 5);
    assert_eq!(KMergeIters::<_, u64>::new(iters()).len(), 8);
    assert_eq!(KMergeIters::<_, u64>::new(iters()).count(), 8);
}

// ── Parallel iterators ──

#[test]
#[cfg(not(miri))]
fn test_par_sort_pairs() -> Result<()> {
    let pairs = [(1, 3), (3, 2), (2, 1), (1, 0), (0, 4)];
    let expected = [(0, 4), (1, 0), (1, 3), (2, 1), (3, 2)];
    for num_partitions in [1, 2, 3] {
        // Exercises also the degenerate BatchSize(0) configuration, which is
        // clamped to one element per buffer instead of allocating
        // zero-capacity buffers (whose effective batch size would depend on
        // Vec's growth policy).
        for batch_size in [0, 2, 100] {
            let sorted = ParSortedGraph::config()
                .num_lenders(num_partitions)
                .memory_usage(MemoryUsage::BatchSize(batch_size))
                .par_sort_pairs(5, pairs.par_iter().copied())?;
            assert_eq!(
                collect_parts(sorted.into_parts(), num_partitions, 5),
                expected
            );
        }
    }

    // Many duplicates, without deduplication
    let pairs: Vec<_> = (0..100).map(|i| (i % 10, (i + 1) % 10)).collect();
    let mut expected = pairs.clone();
    expected.sort();
    let sorted = ParSortedGraph::config()
        .num_lenders(3)
        .memory_usage(MemoryUsage::BatchSize(20))
        .par_sort_pairs(10, pairs.par_iter().copied())?;
    assert_eq!(collect_parts(sorted.into_parts(), 3, 10), expected);
    Ok(())
}

/// Checks that a panic in the input is propagated to the caller, rather than
/// aborting the process.
#[test]
#[cfg(not(miri))]
fn test_par_sort_pairs_input_panic() {
    const N: usize = 1000;
    let result = std::panic::catch_unwind(|| {
        let pairs = (0..N).into_par_iter().map(|i| {
            assert!(i != N / 2, "input panicked");
            (i, i)
        });
        ParSortedGraph::config()
            .memory_usage(MemoryUsage::BatchSize(10))
            .par_sort_pairs(N, pairs)
            .is_ok()
    });
    assert_eq!(
        result.unwrap_err().downcast_ref::<&str>(),
        Some(&"input panicked")
    );
}

#[test]
#[cfg(not(miri))]
fn test_par_sorter_codecs() -> Result<()> {
    use std::convert::Infallible;
    use webgraph::utils::DefaultBatchCodec;
    use webgraph::utils::grouped_gaps::GroupedGapsCodec;

    let pairs = [
        ((3, 2), ()),
        ((1, 0), ()),
        ((0, 4), ()),
        ((2, 1), ()),
        ((1, 3), ()),
    ];
    let expected = [(0, 4), (1, 0), (1, 3), (2, 1), (3, 2)];
    let sorter = ParSorter::new(5)
        .num_partitions(2)
        .memory_usage(MemoryUsage::BatchSize(20));

    let sorted = sorter.par_sort_pairs(
        <DefaultBatchCodec>::default(),
        pairs.par_iter().copied().map(Ok::<_, Infallible>),
        no_logs![],
    )?;
    assert_eq!(collect_parts(sorted.into_parts(), 2, 5), expected);

    let sorted = sorter.par_sort_pairs(
        GroupedGapsCodec::<BE, ()>::default(),
        pairs.par_iter().copied().map(Ok::<_, Infallible>),
        no_logs![],
    )?;
    assert_eq!(collect_parts(sorted.into_parts(), 2, 5), expected);
    Ok(())
}

#[test]
#[cfg(not(miri))]
fn test_par_sort_pairs_dedup() -> Result<()> {
    let pairs = [(0, 1), (0, 1), (1, 2), (1, 2), (2, 3), (0, 1)];
    let sorted = ParSortedGraph::config()
        .dedup()
        .num_lenders(2)
        .par_sort_pairs(4, pairs.par_iter().copied())?;
    assert_eq!(
        collect_parts(sorted.into_parts(), 2, 4),
        [(0, 1), (1, 2), (2, 3)]
    );
    Ok(())
}

#[test]
#[should_panic(expected = "num_partitions must be positive")]
fn test_par_sorter_zero_partitions() {
    let _ = webgraph::utils::ParSorter::new(5).num_partitions(0);
}

#[test]
#[cfg(not(miri))]
fn test_partition_boundaries_huge_num_nodes() -> Result<()> {
    // Nodes close to usize::MAX need all the bytes of the radix keys, gaps
    // close to 2⁶⁴ in the batches, and partition boundaries close to
    // usize::MAX; the boundaries of the partitions were once computed as
    // (i * partition_size).min(num_nodes), which overflowed.
    const MAX: usize = usize::MAX;
    let pairs = [
        (MAX - 1, MAX - 2),
        (0, MAX - 1),
        (MAX - 1, 0),
        (MAX / 2, 3),
        (1, 1),
        (MAX - 2, MAX - 1),
        (MAX - 1, MAX - 2),
    ];
    let mut expected = pairs.to_vec();
    expected.sort_unstable();
    for num_partitions in [1, 2, 3] {
        let sorted = ParSortedGraph::config()
            .num_lenders(num_partitions)
            .par_sort_pairs(MAX, pairs.into_par_iter())?;
        assert_eq!(
            collect_parts(sorted.into_parts(), num_partitions, MAX),
            expected
        );
    }
    Ok(())
}

// ── Sequences of iterators ──

#[test]
#[cfg(not(miri))]
fn test_par_sort_iters() -> Result<()> {
    let iters = || [[(1, 3), (0, 2)], [(2, 0), (3, 1)]].map(IntoIterator::into_iter);
    let expected = [(0, 2), (1, 3), (2, 0), (3, 1)];
    for num_partitions in [1, 2] {
        let sorted = ParSortedGraph::config()
            .num_lenders(num_partitions)
            .memory_usage(MemoryUsage::BatchSize(10))
            .par_sort_pair_iters(4, iters())?;
        assert_eq!(
            collect_parts(sorted.into_parts(), num_partitions, 4),
            expected
        );
    }

    // Transposing the arcs of the iterators of a split graph
    use webgraph::prelude::*;
    let g =
        webgraph::graphs::vec_graph::VecGraph::from_arcs([(0, 4), (1, 0), (1, 3), (2, 1), (3, 2)]);
    let pairs = g
        .split_iter(2)
        .map(|lender| lender.into_pairs().map(|(src, dst)| (dst, src)));
    let sorted = ParSortedGraph::config()
        .num_lenders(2)
        .memory_usage(MemoryUsage::BatchSize(100))
        .par_sort_pair_iters(g.num_nodes(), pairs)?;
    assert_eq!(
        collect_parts(sorted.into_parts(), 2, g.num_nodes()),
        [(0, 1), (1, 2), (2, 3), (3, 1), (4, 0)]
    );
    Ok(())
}

#[test]
#[cfg(not(miri))]
fn test_par_sort_iters_dedup() -> Result<()> {
    use webgraph::utils::DefaultBatchCodec;
    // Two iterators with overlapping pairs
    let iter1 = vec![((0usize, 1usize), ()), ((1, 2), ()), ((0, 1), ())];
    let iter2 = vec![((1usize, 2usize), ()), ((2, 3), ()), ((2, 3), ())];
    let sorted = ParSorter::new(4).num_partitions(2).par_sort_pair_iters(
        DefaultBatchCodec::<Dedup>::default(),
        vec![iter1, iter2],
        no_logs![],
    )?;
    assert_eq!(
        collect_parts(sorted.into_parts(), 2, 4),
        [(0, 1), (1, 2), (2, 3)]
    );
    Ok(())
}

// ── Boundaries of the partitions ──

/// Returns `num_inputs` inputs of `len` pairs on `num_nodes` nodes in which
/// nine tenths of the pairs have their source among the first hundredth of
/// the nodes.
#[cfg(not(miri))]
fn skewed_inputs(num_inputs: usize, len: usize, num_nodes: usize) -> Vec<Vec<(usize, usize)>> {
    use rand::{RngExt, SeedableRng, rngs::SmallRng};
    let mut rng = SmallRng::seed_from_u64(0);
    (0..num_inputs)
        .map(|_| {
            (0..len)
                .map(|i| {
                    let src = if i % 10 == 0 {
                        rng.random_range(0..num_nodes)
                    } else {
                        rng.random_range(0..num_nodes / 100)
                    };
                    (src, rng.random_range(0..num_nodes))
                })
                .collect()
        })
        .collect()
}

/// Checks that the sorted graph contains exactly the given pairs, and that no
/// partition holds more than one and a half times its fair share of pairs.
#[cfg(not(miri))]
fn check_balanced(
    (boundaries, iters): Parts<impl Iterator<Item = ((usize, usize), ())>>,
    pairs: &[(usize, usize)],
    num_partitions: usize,
    num_nodes: usize,
) {
    let mut expected = pairs.to_vec();
    expected.sort();
    assert_eq!(
        collect_parts((boundaries.clone(), iters), num_partitions, num_nodes),
        expected
    );
    let fair = pairs.len() / num_partitions;
    let sizes: Vec<usize> = boundaries
        .windows(2)
        .map(|w| {
            expected
                .iter()
                .filter(|p| (w[0]..w[1]).contains(&p.0))
                .count()
        })
        .collect();
    assert!(
        sizes.iter().all(|&size| size <= fair * 3 / 2),
        "partition sizes {sizes:?} with a fair share of {fair}"
    );
}

/// Checks that the boundaries of the partitions of the sorters balance the
/// pairs when their sources are concentrated in a small range of nodes.
#[test]
#[cfg(not(miri))]
fn test_par_sort_balanced_partitions() -> Result<()> {
    const NUM_NODES: usize = 100_000;
    const NUM_PARTITIONS: usize = 8;
    let inputs = skewed_inputs(4, 250_000, NUM_NODES);
    let pairs: Vec<_> = inputs.iter().flatten().copied().collect();
    let pool = rayon::ThreadPoolBuilder::new().num_threads(4).build()?;
    pool.install(|| -> Result<()> {
        let sorted = ParSortedGraph::config()
            .num_lenders(NUM_PARTITIONS)
            .memory_usage(MemoryUsage::BatchSize(200_000))
            .par_sort_pair_iters(NUM_NODES, inputs.iter().map(|input| input.iter().copied()))?;
        check_balanced(sorted.into_parts(), &pairs, NUM_PARTITIONS, NUM_NODES);

        let sorted = ParSortedGraph::config()
            .num_lenders(NUM_PARTITIONS)
            .memory_usage(MemoryUsage::BatchSize(200_000))
            .par_sort_pairs(NUM_NODES, pairs.par_iter().copied())?;
        check_balanced(sorted.into_parts(), &pairs, NUM_PARTITIONS, NUM_NODES);

        let sorted = ParSortedGraph::config()
            .num_lenders(NUM_PARTITIONS)
            .memory_usage(MemoryUsage::BatchSize(200_000))
            .sort_pairs(NUM_NODES, pairs.iter().copied())?;
        check_balanced(sorted.into_parts(), &pairs, NUM_PARTITIONS, NUM_NODES);
        Ok(())
    })
}

/// Checks that by default the sorters split their output into sixteen
/// partitions per thread of the current pool.
#[test]
#[cfg(not(miri))]
fn test_default_num_partitions() -> Result<()> {
    let pool = rayon::ThreadPoolBuilder::new().num_threads(3).build()?;
    pool.install(|| -> Result<()> {
        let sorted = ParSortedGraph::config().sort_pairs(100, [(1, 2), (0, 3), (2, 2)])?;
        assert_eq!(sorted.into_parts().1.len(), 48);
        let sorted = ParSorter::new(100).sort_pairs(
            webgraph::utils::DefaultBatchCodec::<NoMerge>::default(),
            [((1, 2), ()), ((0, 3), ())].map(Ok::<_, std::convert::Infallible>),
            no_logs![],
        )?;
        assert_eq!(sorted.into_parts().1.len(), 48);
        Ok(())
    })
}

/// Checks that a clone of the iterator on a partition, made in the middle of
/// a piece of a run, returns the same pairs as the original.
#[test]
#[cfg(not(miri))]
fn test_clone_in_the_middle_of_a_piece() -> Result<()> {
    const NUM_NODES: usize = 1000;
    let pairs: Vec<(usize, usize)> = (0..15_000)
        .map(|i| ((i * 7919) % NUM_NODES, (i * 104_729) % NUM_NODES))
        .collect();
    // One thread and batches of 20 000 pairs: a single run, written in
    // pieces of 2048 pairs
    let sorted = rayon::ThreadPoolBuilder::new()
        .num_threads(1)
        .build()?
        .install(|| {
            ParSortedGraph::config()
                .num_lenders(1)
                .memory_usage(MemoryUsage::BatchSize(20_000))
                .par_sort_pairs(NUM_NODES, pairs.par_iter().copied())
        })?;
    let mut iter = sorted.into_parts().1.into_vec().pop().unwrap();
    // Pairs 3000 and 3001 are in the middle of the second piece
    for _ in 0..3001 {
        iter.next().unwrap();
    }
    let clone = iter.clone();
    let rest = keys(iter);
    assert_eq!(rest.len(), pairs.len() - 3001);
    assert_eq!(keys(clone), rest);
    let mut expected = pairs;
    expected.sort_unstable();
    assert_eq!(rest, expected[3001..]);
    Ok(())
}
