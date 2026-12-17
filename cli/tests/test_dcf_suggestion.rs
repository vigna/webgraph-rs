/*
 * SPDX-FileCopyrightText: 2026 Sebastiano Vigna
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

// The CLI loads graphs and Elias-Fano structures through mmap, which Miri
// does not support (same convention as the other CLI integration tests).
#![cfg(not(miri))]

mod common;

use anyhow::Result;
use common::{compress_with_ef, record_logs, recorded_logs, run, small_graph};
use dsi_bitstream::prelude::*;
use webgraph::graphs::vec_graph::VecGraph;

/// Compresses a graph in a new temporary directory, building its degree
/// cumulative function if `dcf` is true, and returns the directory and the
/// basename of the graph.
///
/// The tests of this file run in the same process and share the logger, so
/// each test looks for its own basename in the messages.
fn setup(graph: &VecGraph, dcf: bool) -> Result<(tempfile::TempDir, String)> {
    record_logs(log::LevelFilter::Warn);
    let tmp = tempfile::tempdir()?;
    let src = tmp.path().join("graph").display().to_string();
    compress_with_ef::<BE>(graph, &src)?;
    if dcf {
        run("build dcf", &[&src])?;
    }
    Ok((tmp, src))
}

/// Returns a symmetric graph, as `check symm` exits the process on a graph
/// that is not symmetric.
fn symmetric_graph() -> VecGraph {
    VecGraph::from_arcs([
        (0, 1),
        (1, 0),
        (0, 2),
        (2, 0),
        (1, 2),
        (2, 1),
        (2, 3),
        (3, 2),
        (3, 4),
        (4, 3),
    ])
}

/// Returns the number of suggestions to build the degree cumulative function
/// of the graph with the given basename, and the number of suggestions to
/// use it, among the warnings recorded so far.
fn suggestions(src: &str) -> (usize, usize) {
    let messages = recorded_logs();
    let count = |prefix: &str| {
        messages
            .iter()
            .filter(|message| message.starts_with(prefix) && message.contains(src))
            .count()
    };
    (count("No DCF"), count("A DCF"))
}

#[test]
fn test_recompression_suggests_building_dcf() -> Result<()> {
    // A parallel recompression without --dcf passed the graph to the
    // compressor without going through the function that chooses the parts,
    // which is the one emitting the suggestion.
    let (tmp, src) = setup(&small_graph(), false)?;
    let dst = tmp.path().join("copy").display().to_string();
    run("to bvgraph", &[&src, &dst, "--num-threads", "2"])?;
    assert_eq!(suggestions(&src), (1, 0));
    Ok(())
}

#[test]
fn test_recompression_suggests_using_dcf() -> Result<()> {
    let (tmp, src) = setup(&small_graph(), true)?;
    let dst = tmp.path().join("copy").display().to_string();
    run("to bvgraph", &[&src, &dst, "--num-threads", "2"])?;
    assert_eq!(suggestions(&src), (0, 1));
    Ok(())
}

#[test]
fn test_permutation_suggests_building_dcf() -> Result<()> {
    // A parallel permutation without --dcf passed the graph to the sorter
    // without going through the function that chooses the parts.
    let (tmp, src) = setup(&small_graph(), false)?;
    let dst = tmp.path().join("permuted").display().to_string();
    let perm = tmp.path().join("perm").display().to_string();
    std::fs::write(&perm, "2\n0\n4\n1\n3\n")?;
    run("transform perm", &[&src, &dst, &perm, "--num-threads", "2"])?;
    assert_eq!(suggestions(&src), (1, 0));
    Ok(())
}

#[test]
fn test_symmetrization_suggests_building_dcf() -> Result<()> {
    let (tmp, src) = setup(&small_graph(), false)?;
    let dst = tmp.path().join("symmetric").display().to_string();
    run("transform symmetrize", &[&src, &dst, "--num-threads", "2"])?;
    assert_eq!(suggestions(&src), (1, 0));
    Ok(())
}

#[test]
fn test_no_suggestion_with_dcf() -> Result<()> {
    let (tmp, src) = setup(&small_graph(), true)?;
    let dst = tmp.path().join("copy").display().to_string();
    run("to bvgraph", &["--dcf", &src, &dst, "--num-threads", "2"])?;
    assert_eq!(suggestions(&src), (0, 0));
    Ok(())
}

#[test]
fn test_no_suggestion_when_sequential() -> Result<()> {
    // A sequential compression splits the graph uniformly, and --dcf
    // conflicts with --sequential, so the suggestion would be of no use.
    let (tmp, src) = setup(&small_graph(), false)?;
    let dst = tmp.path().join("copy").display().to_string();
    run(
        "to bvgraph",
        &["--sequential", &src, &dst, "--num-threads", "2"],
    )?;
    assert_eq!(suggestions(&src), (0, 0));
    Ok(())
}

#[test]
fn test_no_suggestion_with_one_thread() -> Result<()> {
    // With one thread there is a single part, so a degree cumulative
    // function would be of no use.
    let (tmp, src) = setup(&small_graph(), false)?;
    let copy = tmp.path().join("copy").display().to_string();
    let symmetric = tmp.path().join("symmetric").display().to_string();
    run("to bvgraph", &[&src, &copy, "--num-threads", "1"])?;
    run(
        "transform symmetrize",
        &[&src, &symmetric, "--num-threads", "1"],
    )?;
    assert_eq!(suggestions(&src), (0, 0));
    Ok(())
}

#[test]
fn test_check_symm_suggests_building_dcf() -> Result<()> {
    // check symm split the graph uniformly without going through the
    // function that chooses the parts
    let (_tmp, src) = setup(&symmetric_graph(), false)?;
    run("check symm", &[&src, "--num-threads", "2"])?;
    assert_eq!(suggestions(&src), (1, 0));
    Ok(())
}

#[test]
fn test_check_symm_suggests_using_dcf() -> Result<()> {
    let (_tmp, src) = setup(&symmetric_graph(), true)?;
    run("check symm", &[&src, "--num-threads", "2"])?;
    assert_eq!(suggestions(&src), (0, 1));
    Ok(())
}

#[test]
fn test_check_symm_with_dcf() -> Result<()> {
    let (_tmp, src) = setup(&symmetric_graph(), true)?;
    run("check symm", &[&src, "--dcf", "--num-threads", "2"])?;
    assert_eq!(suggestions(&src), (0, 0));
    Ok(())
}

#[test]
fn test_check_symm_dcf_requires_ef() -> Result<()> {
    // Without the Elias-Fano file the check is sequential, and cannot use
    // the degree cumulative function
    let (_tmp, src) = setup(&symmetric_graph(), true)?;
    std::fs::remove_file(format!("{src}.ef"))?;
    assert!(run("check symm", &[&src, "--dcf", "--num-threads", "2"]).is_err());
    Ok(())
}
