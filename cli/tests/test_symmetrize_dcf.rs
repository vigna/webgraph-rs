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
use webgraph::graphs::bvgraph::BvGraphSeq;
use webgraph::graphs::vec_graph::VecGraph;
use webgraph::traits::graph;

#[test]
fn test_symmetrize_dcf_without_permutation() -> Result<()> {
    // The option --dcf was accepted only together with --permutation, so a
    // symmetrization without a permutation could split the graph by nodes
    // only.
    record_logs(log::LevelFilter::Info);

    let tmp = tempfile::tempdir()?;
    let src = tmp.path().join("graph").display().to_string();
    let dst = tmp.path().join("symmetric").display().to_string();
    compress_with_ef::<BE>(&small_graph(), &src)?;
    run("build dcf", &[&src])?;

    run(
        "transform symmetrize",
        &["--dcf", &src, &dst, "--num-threads", "2"],
    )?;

    // The graph was split using the degree cumulative function
    assert_eq!(
        recorded_logs()
            .iter()
            .filter(|message| message.starts_with("Using DCF-based splitting"))
            .count(),
        1
    );

    let expected = VecGraph::from_arcs([
        (0, 1),
        (0, 2),
        (0, 3),
        (1, 0),
        (1, 2),
        (1, 3),
        (2, 0),
        (2, 1),
        (2, 3),
        (2, 4),
        (3, 0),
        (3, 1),
        (3, 2),
        (4, 2),
    ]);
    let symmetric = BvGraphSeq::with_basename(&dst).endianness::<BE>().load()?;
    graph::eq(&expected, &symmetric)?;
    Ok(())
}
