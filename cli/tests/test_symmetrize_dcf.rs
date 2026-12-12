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
use std::sync::Mutex;
use webgraph::graphs::bvgraph::BvGraphSeq;
use webgraph::graphs::vec_graph::VecGraph;
use webgraph::traits::graph;
use webgraph_cli::cli_main;

/// A logger recording the messages it receives.
struct Recorder(Mutex<Vec<String>>);

impl log::Log for Recorder {
    fn enabled(&self, _metadata: &log::Metadata) -> bool {
        true
    }

    fn log(&self, record: &log::Record) {
        self.0.lock().unwrap().push(record.args().to_string());
    }

    fn flush(&self) {}
}

static RECORDER: Recorder = Recorder(Mutex::new(Vec::new()));

#[test]
fn test_symmetrize_dcf_without_permutation() -> Result<()> {
    // The option --dcf was accepted only together with --permutation, so a
    // symmetrization without a permutation could split the graph by nodes
    // only.
    log::set_logger(&RECORDER).expect("no other logger is set in this process");
    log::set_max_level(log::LevelFilter::Info);

    let graph = VecGraph::from_arcs([
        (0, 1),
        (0, 2),
        (0, 3),
        (1, 2),
        (1, 3),
        (2, 3),
        (2, 4),
        (3, 1),
    ]);
    let tmp = tempfile::tempdir()?;
    let src = tmp.path().join("graph").display().to_string();
    let dst = tmp.path().join("symmetric").display().to_string();
    compress_with_ef::<BE>(&graph, &src)?;
    cli_main(vec!["webgraph", "build", "dcf", &src])?;

    cli_main(vec![
        "webgraph",
        "transform",
        "symmetrize",
        "--dcf",
        &src,
        &dst,
        "--num-threads",
        "2",
    ])?;

    // The graph was split using the degree cumulative function
    assert_eq!(
        RECORDER
            .0
            .lock()
            .unwrap()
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
