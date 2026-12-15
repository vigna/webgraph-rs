/*
 * SPDX-FileCopyrightText: 2025 Sebastiano Vigna
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

#![cfg(not(miri))]

mod common;

use anyhow::Result;
use common::symm_graph;
use epserde::deser::Deserialize;
use predicates::Predicate;
use predicates::prelude::PredicateBooleanExt;
use webgraph::graphs::vec_graph::VecGraph;
use webgraph::traits::{
    LenderIntoIter, NodeLabelsLender, RandomAccessGraph, RandomAccessLabeling, SequentialLabeling,
};
use webgraph::utils::Granularity;
use webgraph_algo::llp;
use webgraph_algo::llp::preds::*;

/// Runs LLP with the identity functional permutation and checks that the
/// result contains a valid label for each node.
fn run_llp(
    graph: &VecGraph,
    gammas: Vec<f64>,
    seed: u64,
    predicate: impl Predicate<PredParams>,
) -> Result<Box<[usize]>> {
    let dir = tempfile::tempdir()?;
    let labels = llp::layered_label_propagation(
        graph,
        &graph.build_dcf(),
        gammas,
        Granularity::Nodes(100),
        seed,
        predicate,
        |_: usize, _: u64, _: u64| |x: u64| x,
        llp::Decoding::RandomAccess,
        dir.path(),
    )?;
    check_labels(&labels, graph.num_nodes());
    Ok(labels)
}

/// Checks that there is a label smaller than the number of nodes for each node.
fn check_labels(labels: &[usize], num_nodes: usize) {
    assert_eq!(labels.len(), num_nodes);
    assert!(labels.iter().all(|&label| label < num_nodes), "{labels:?}");
}

#[test]
fn test_llp() -> Result<()> {
    // A square: 0 — 1, 0 — 2, 1 — 3, 2 — 3
    run_llp(
        &symm_graph(4, [(0, 1), (0, 2), (1, 3), (2, 3)]),
        vec![0.0, 1.0],
        42,
        MaxUpdates::from(1_usize),
    )?;
    // A star with center 0
    run_llp(
        &symm_graph(5, [(0, 1), (0, 2), (0, 3), (0, 4)]),
        vec![0.0, 0.5, 1.0, 2.0],
        7,
        MaxUpdates::from(2_usize),
    )?;
    // The empty graph
    run_llp(&VecGraph::new(), vec![0.0], 42, MaxUpdates::from(1_usize))?;
    Ok(())
}

#[test]
fn test_llp_labels_only_and_combine() -> Result<()> {
    // A path: 0 — 1 — 2 — 3 — 4
    let graph = symm_graph(5, [(0, 1), (1, 2), (2, 3), (3, 4)]);
    let dir = tempfile::tempdir()?;
    // The work directory is created if it does not exist
    let work_dir = dir.path().join("llp").join("labels");
    llp::layered_label_propagation_labels_only(
        &graph,
        &graph.build_dcf(),
        vec![0.0],
        Granularity::Nodes(100),
        123,
        MaxUpdates::from(1_usize),
        |_: usize, _: u64, _: u64| |x: u64| x,
        llp::Decoding::RandomAccess,
        &work_dir,
    )?;
    check_labels(&llp::combine_labels(&work_dir)?, graph.num_nodes());
    Ok(())
}

/// Checks that labels computed by different calls with the same work directory
/// are kept, and that only those for the same gamma are overwritten.
#[test]
fn test_llp_resume() -> Result<()> {
    // A path: 0 — 1 — 2 — 3 — 4
    let graph = symm_graph(5, [(0, 1), (1, 2), (2, 3), (3, 4)]);
    let dir = tempfile::tempdir()?;
    for gammas in [vec![0.25, 1.0], vec![0.0, 0.25]] {
        llp::layered_label_propagation_labels_only(
            &graph,
            &graph.build_dcf(),
            gammas,
            Granularity::Nodes(100),
            123,
            MaxUpdates::from(1_usize),
            |_: usize, _: u64, _: u64| |x: u64| x,
            llp::Decoding::RandomAccess,
            dir.path(),
        )?;
    }

    let mut names = std::fs::read_dir(dir.path())?
        .map(|entry| Ok(entry?.file_name().into_string().unwrap()))
        .collect::<Result<Vec<_>>>()?;
    names.sort();
    assert_eq!(
        names,
        [
            "labels_0.0.bin",
            "labels_0.0.gap",
            "labels_0.25.bin",
            "labels_0.25.gap",
            "labels_1.0.bin",
            "labels_1.0.gap",
        ]
    );
    for gamma in [0.0, 0.25, 1.0] {
        let path = dir.path().join(format!("labels_{gamma:?}.bin"));
        let labels = unsafe { <llp::LabelsAndGamma<Vec<usize>>>::load_full(path) }?;
        assert_eq!(labels.gamma, gamma);
    }
    check_labels(&llp::combine_labels(dir.path())?, graph.num_nodes());
    Ok(())
}

#[test]
fn test_llp_complete_graph_murmur() -> Result<()> {
    // K4
    let graph = symm_graph(4, [(0, 1), (0, 2), (0, 3), (1, 2), (1, 3), (2, 3)]);
    let dir = tempfile::tempdir()?;
    let labels = llp::layered_label_propagation(
        &graph,
        &graph.build_dcf(),
        vec![0.0],
        Granularity::Arcs(100),
        0,
        MinGain::try_from(0.001)?.or(MaxUpdates::from(3_usize)),
        |n: usize, s0: u64, s1: u64| {
            let funcperm = funcperm::murmur(n as u64, s0, s1);
            move |x| funcperm.get(x)
        },
        llp::Decoding::RandomAccess,
        dir.path(),
    )?;
    check_labels(&labels, 4);
    Ok(())
}

/// Runs one update of label propagation with the identity permutation on a
/// ring in a one-thread pool, so that the result depends only on the way
/// ties are broken.
fn run_ring(seed: u64) -> Result<Box<[usize]>> {
    const N: usize = 1000;
    let graph = symm_graph(N, (0..N).map(|x| (x, (x + 1) % N)));
    let pool = rayon::ThreadPoolBuilder::new().num_threads(1).build()?;
    let dir = tempfile::tempdir()?;
    pool.install(|| {
        llp::layered_label_propagation(
            &graph,
            &graph.build_dcf(),
            vec![0.0],
            Granularity::Nodes(100),
            seed,
            MaxUpdates::from(1_usize),
            |_: usize, _: u64, _: u64| |x: u64| x,
            llp::Decoding::RandomAccess,
            dir.path(),
        )
    })
}

/// Checks that ties are broken depending on the seed, even with the identity
/// permutation.
#[test]
fn test_llp_seed() -> Result<()> {
    let labels = run_ring(0)?;
    assert_eq!(run_ring(0)?, labels);
    assert_ne!(run_ring(1)?, labels);
    Ok(())
}

/// Runs LLP with the identity permutation in a pool with the given number of
/// threads.
fn run_decoding<'g, G: RandomAccessGraph + Sync>(
    graph: &'g G,
    gammas: Vec<f64>,
    num_threads: usize,
    decoding: llp::Decoding,
    granularity: Granularity,
) -> Result<Box<[usize]>>
where
    for<'b> LenderIntoIter<'b, G::Lender<'g>>: Clone,
{
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(num_threads)
        .build()?;
    let dir = tempfile::tempdir()?;
    pool.install(|| {
        llp::layered_label_propagation(
            graph,
            &graph.build_dcf(),
            gammas,
            granularity,
            0,
            MaxUpdates::from(3_usize),
            |_: usize, _: u64, _: u64| |x: u64| x,
            decoding,
            dir.path(),
        )
    })
}

/// Checks that, with the identity permutation, the way successors are decoded
/// does not change the result.
///
/// In a one-thread pool the chunks of an update are processed in order by a
/// single thread, so the result is deterministic for any number of chunks.
/// With more threads it depends on scheduling, so there we only check that the
/// result is a valid labeling.
#[test]
fn test_llp_decoding() -> Result<()> {
    use webgraph::graphs::random::ErdosRenyi;
    const N: usize = 2000;
    const GAMMAS: [f64; 2] = [0.0, 1.0];
    // A graph with nodes of different degrees, including isolated nodes
    let graph = symm_graph(
        N,
        ErdosRenyi::new(N, 0.002, 0)
            .iter()
            .into_pairs()
            .chain((1..N / 4).map(|x| (0, x))),
    );

    for granularity in [
        Granularity::Arcs(graph.num_arcs() + 1),
        Granularity::Nodes(100),
    ] {
        let random_access = run_decoding(
            &graph,
            GAMMAS.into(),
            1,
            llp::Decoding::RandomAccess,
            granularity,
        )?;
        check_labels(&random_access, N);
        assert_eq!(
            run_decoding(
                &graph,
                GAMMAS.into(),
                1,
                llp::Decoding::RandomAccess,
                granularity
            )?,
            random_access
        );
        // Always sequential, a mix that depends on the chunk, and never
        // sequential
        for min_frac in [0.0, llp::Decoding::DEFAULT_MIN_FRAC, 0.5, 2.0] {
            assert_eq!(
                run_decoding(
                    &graph,
                    GAMMAS.into(),
                    1,
                    llp::Decoding::Sequential { min_frac },
                    granularity
                )?,
                random_access,
                "min_frac = {min_frac}, granularity = {granularity:?}"
            );
        }
    }

    for min_frac in [0.0, llp::Decoding::DEFAULT_MIN_FRAC] {
        let labels = run_decoding(
            &graph,
            GAMMAS.into(),
            4,
            llp::Decoding::Sequential { min_frac },
            Granularity::Nodes(100),
        )?;
        check_labels(&labels, N);
    }
    Ok(())
}

/// Checks on a compressed graph that, with the identity permutation, the way
/// successors are decoded does not change the result.
#[test]
fn test_llp_decoding_bvgraph() -> Result<()> {
    use webgraph::graphs::bvgraph::BvGraph;
    const GAMMAS: [f64; 1] = [0.0];
    let graph = BvGraph::with_basename(common::cnr_2000_basename()).load()?;
    let granularity = Granularity::Nodes(1000);
    assert_eq!(
        run_decoding(
            &graph,
            GAMMAS.into(),
            1,
            llp::Decoding::Sequential {
                min_frac: llp::Decoding::DEFAULT_MIN_FRAC
            },
            granularity
        )?,
        run_decoding(
            &graph,
            GAMMAS.into(),
            1,
            llp::Decoding::RandomAccess,
            granularity
        )?,
    );
    Ok(())
}

/// Runs one update of LLP with sequential decoding on a path using the given
/// generator of functional permutations.
fn run_sequential<F: Fn(u64) -> u64 + Send + Sync>(
    func_perm_gen: impl Fn(usize, u64, u64) -> F,
) -> Result<Box<[usize]>> {
    const N: usize = 100;
    let graph = symm_graph(N, (0..N - 1).map(|x| (x, x + 1)));
    let dir = tempfile::tempdir()?;
    llp::layered_label_propagation(
        &graph,
        &graph.build_dcf(),
        vec![0.0],
        Granularity::Nodes(10),
        0,
        MaxUpdates::from(1_usize),
        func_perm_gen,
        llp::Decoding::Sequential { min_frac: 0.0 },
        dir.path(),
    )
}

/// Checks that sequential decoding is refused with a permutation that is not
/// the identity.
#[test]
fn test_llp_sequential_requires_identity() -> Result<()> {
    assert!(run_sequential(|_, _, _| |x| x).is_ok());
    assert!(
        run_sequential(|n: usize, s0: u64, s1: u64| {
            let funcperm = funcperm::murmur(n as u64, s0, s1);
            move |x| funcperm.get(x)
        })
        .is_err()
    );
    // A permutation fixing the first, the middle, and the last node
    assert!(
        run_sequential(|_, _, _| |x| match x {
            1 => 2,
            2 => 1,
            x => x,
        })
        .is_err()
    );
    Ok(())
}
