/*
 * SPDX-FileCopyrightText: 2026 Sebastiano Vigna
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

// The CLI writes graphs through mmap, which Miri does not support (same
// convention as the other CLI integration tests).
#![cfg(not(miri))]

mod common;

use anyhow::Result;
use clap::Parser;
use common::{record_logs, recorded_logs};
use webgraph::utils::PARTITIONS_PER_THREAD;

#[test]
fn test_from_arcs_partitions_with_requested_threads() -> Result<()> {
    // Regression: the configuration of the sort was built outside the thread
    // pool built for the command, so the number of partitions depended on
    // the size of the global pool, whatever the value of the option.
    record_logs(log::LevelFilter::Info);

    let tmp = tempfile::tempdir()?;
    let dst = tmp.path().join("graph").display().to_string();
    // A number of threads that the global pool does not have
    let num_threads = rayon::current_num_threads() + 1;
    let args = webgraph_cli::from::arcs::CliArgs::try_parse_from([
        "arcs",
        "--num-nodes",
        "5",
        "--num-threads",
        &num_threads.to_string(),
        &dst,
    ])?;
    webgraph_cli::from::arcs::from_csv(
        args,
        std::io::Cursor::new("0\t1\n0\t2\n1\t2\n2\t3\n3\t1\n3\t4\n"),
    )?;

    // The sort logs the number of partitions it builds
    let partitions: Vec<usize> = recorded_logs()
        .iter()
        .filter_map(|message| message.strip_prefix("Boundaries of "))
        .map(|rest| rest.split(' ').next().unwrap().parse().unwrap())
        .collect();
    assert_eq!(partitions, [num_threads * PARTITIONS_PER_THREAD]);
    Ok(())
}
