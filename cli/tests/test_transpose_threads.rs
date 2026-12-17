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

#[test]
fn test_transpose_sorts_with_requested_threads() -> Result<()> {
    // Regression: the parallel transposition sorted the arcs outside the
    // thread pool built for the command, so the sort used as many threads
    // and partitions as the global pool, whatever the value of the option.
    record_logs(log::LevelFilter::Info);

    let tmp = tempfile::tempdir()?;
    let src = tmp.path().join("graph").display().to_string();
    let dst = tmp.path().join("transpose").display().to_string();
    compress_with_ef::<BE>(&small_graph(), &src)?;

    // A number of threads that the global pool does not have
    let num_threads = rayon::current_num_threads() + 1;
    run(
        "transform transpose",
        &[&src, &dst, "--num-threads", &num_threads.to_string()],
    )?;

    // The sort logs the number of threads it uses
    let sort_threads: Vec<usize> = recorded_logs()
        .iter()
        .filter_map(|message| message.strip_prefix("Threads: "))
        .map(|rest| rest.split(';').next().unwrap().parse().unwrap())
        .collect();
    assert_eq!(sort_threads, [num_threads]);
    Ok(())
}
