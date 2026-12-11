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
use webgraph::graphs::vec_graph::VecGraph;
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
fn test_transpose_sorts_with_requested_threads() -> Result<()> {
    // Regression: the parallel transposition sorted the arcs outside the
    // thread pool built for the command, so the sort used as many threads
    // and partitions as the global pool, whatever the value of the option.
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
    let dst = tmp.path().join("transpose").display().to_string();
    compress_with_ef::<BE>(&graph, &src)?;

    // A number of threads that the global pool does not have
    let num_threads = rayon::current_num_threads() + 1;
    cli_main(vec![
        "webgraph",
        "transform",
        "transpose",
        &src,
        &dst,
        "--num-threads",
        &num_threads.to_string(),
    ])?;

    // The sort logs the number of threads it uses
    let sort_threads: Vec<usize> = RECORDER
        .0
        .lock()
        .unwrap()
        .iter()
        .filter_map(|message| message.strip_prefix("Threads: "))
        .map(|rest| rest.split(';').next().unwrap().parse().unwrap())
        .collect();
    assert_eq!(sort_threads, [num_threads]);
    Ok(())
}
