/*
 * SPDX-FileCopyrightText: 2026 Sebastiano Vigna
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

// The CLI loads graphs and Elias-Fano structures through mmap, which Miri
// does not support (same convention as the other CLI integration tests).
#![cfg(not(miri))]

//! Checks that invalid inputs to the ranking commands are reported as
//! errors.
//!
//! Regression: the commands passed their inputs to library methods that
//! panic on invalid inputs, so, for example, a graph that is not bipartite
//! made `birank` panic.

mod common;

use anyhow::Result;
use common::compress_with_ef;
use dsi_bitstream::prelude::*;
use webgraph::graphs::vec_graph::VecGraph;

/// The arcs of a bipartite graph with sources 0 and 1 and targets 2, 3, and
/// 4.
const BIPARTITE: [(usize, usize); 4] = [(0, 2), (0, 3), (1, 3), (1, 4)];

/// Compresses the graph with the given arcs and its transpose in a temporary
/// directory, returning the directory and the two basenames.
fn setup(arcs: &[(usize, usize)]) -> Result<(tempfile::TempDir, String, String)> {
    let tmp = tempfile::tempdir()?;
    let graph = tmp.path().join("graph").display().to_string();
    let transpose = tmp.path().join("graph-t").display().to_string();
    compress_with_ef::<BE>(&VecGraph::from_arcs(arcs.iter().copied()), &graph)?;
    compress_with_ef::<BE>(
        &VecGraph::from_arcs(arcs.iter().map(|&(x, y)| (y, x))),
        &transpose,
    )?;
    Ok((tmp, graph, transpose))
}

/// Runs `birank` on the given graph and transpose with the given number of
/// sources and additional arguments.
fn birank(
    tmp: &tempfile::TempDir,
    graph: &str,
    transpose: &str,
    num_sources: &str,
    extra: &[&str],
) -> Result<()> {
    let out = tmp.path().join("rank").display().to_string();
    let mut args = vec![
        "webgraph-rank",
        "birank",
        "-o",
        &out,
        "--max-iter",
        "3",
        graph,
        transpose,
        num_sources,
    ];
    args.extend_from_slice(extra);
    webgraph_cli::rank::cli_main(args)
}

/// Writes a preference vector in ASCII format and returns its path.
fn preference(tmp: &tempfile::TempDir, values: &str) -> Result<String> {
    let path = tmp.path().join("pref").display().to_string();
    std::fs::write(&path, values)?;
    Ok(path)
}

#[test]
fn test_birank_valid() -> Result<()> {
    let (tmp, graph, transpose) = setup(&BIPARTITE)?;
    birank(&tmp, &graph, &transpose, "2", &[])?;
    let pref = preference(&tmp, "0.2\n0.2\n0.2\n0.2\n0.2\n")?;
    birank(&tmp, &graph, &transpose, "2", &["-p", &pref])
}

#[test]
fn test_birank_not_bipartite() -> Result<()> {
    // Node 3 is a target with an arc to a source
    let mut arcs = BIPARTITE.to_vec();
    arcs.push((3, 0));
    let (tmp, graph, transpose) = setup(&arcs)?;
    assert!(birank(&tmp, &graph, &transpose, "2", &[]).is_err());
    // Node 0 is a source with an arc to a source
    let mut arcs = BIPARTITE.to_vec();
    arcs.push((0, 1));
    let (tmp, graph, transpose) = setup(&arcs)?;
    assert!(birank(&tmp, &graph, &transpose, "2", &[]).is_err());
    Ok(())
}

#[test]
fn test_birank_too_many_sources() -> Result<()> {
    let (tmp, graph, transpose) = setup(&BIPARTITE)?;
    assert!(birank(&tmp, &graph, &transpose, "6", &[]).is_err());
    Ok(())
}

#[test]
fn test_birank_bad_preference() -> Result<()> {
    let (tmp, graph, transpose) = setup(&BIPARTITE)?;
    for values in ["0.5\n0.5\n", "0.2\n0.2\n-0.2\n0.2\n0.2\n"] {
        let pref = preference(&tmp, values)?;
        assert!(
            birank(&tmp, &graph, &transpose, "2", &["-p", &pref]).is_err(),
            "{values:?}"
        );
    }
    Ok(())
}

#[test]
fn test_pagerank_bad_preference() -> Result<()> {
    let (tmp, _, transpose) = setup(&BIPARTITE)?;
    let out = tmp.path().join("rank").display().to_string();
    let pagerank = |pref: &str| {
        webgraph_cli::rank::cli_main(vec![
            "webgraph-rank",
            "pagerank",
            "-o",
            &out,
            "--max-iter",
            "3",
            "-p",
            pref,
            &transpose,
        ])
    };
    pagerank(&preference(&tmp, "0.2\n0.2\n0.2\n0.2\n0.2\n")?)?;
    for values in [
        "0.5\n0.5\n",
        "0.2\n0.2\n0.2\n0.2\n0.3\n",
        "0.6\n0.2\n0.2\n0.2\n-0.2\n",
    ] {
        assert!(pagerank(&preference(&tmp, values)?).is_err(), "{values:?}");
    }
    Ok(())
}
