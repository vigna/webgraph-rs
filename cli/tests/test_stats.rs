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
use common::compress_with_ef;
use dsi_bitstream::prelude::*;
use webgraph::graphs::vec_graph::VecGraph;
use webgraph_cli::cli_main;

/// Checks the statistics on the logarithms of the gaps between a node and its
/// successors.
#[test]
fn test_log_delta() -> Result<()> {
    // Two arcs with gap 1 and two arcs with gap 3
    let graph = VecGraph::from_arcs([(0, 1), (0, 3), (1, 0), (3, 0)]);
    let tmp = tempfile::tempdir()?;
    let src = tmp.path().join("graph").display().to_string();
    let dst = tmp.path().join("results").display().to_string();
    compress_with_ef::<BE>(&graph, &src)?;
    cli_main(vec!["webgraph", "analyze", "stats", &src, &dst])?;

    let stats = std::fs::read_to_string(tmp.path().join("results.stats"))?;
    assert!(stats.contains("successorlogdeltastats=2,2\n"), "{stats}");
    // The sum of log₂(3 · 2ⁱ + 1) − 1 over the four arcs, where i is the
    // integer part of the logarithm of the gap, divided by twice the number of
    // arcs: (2 (log₂ 4 − 1) + 2 (log₂ 7 − 1)) / 8
    assert!(stats.contains("successoravglogdelta=0.702\n"), "{stats}");
    Ok(())
}
