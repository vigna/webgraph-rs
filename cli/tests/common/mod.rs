/*
 * SPDX-FileCopyrightText: 2026 Sebastiano Vigna
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

#![allow(dead_code)]

use anyhow::Result;
use dsi_bitstream::prelude::*;
use std::fs::File;
use std::io::BufWriter;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, Once};
use webgraph::graphs::vec_graph::VecGraph;
use webgraph::prelude::*;
use webgraph_cli::cli_main;

/// Returns the basename for the cnr-2000 test graph, selecting the
/// platform-appropriate data directory.
pub fn cnr_2000_basename() -> PathBuf {
    #[cfg(target_pointer_width = "64")]
    return PathBuf::from("../data/cnr-2000");
    #[cfg(not(target_pointer_width = "64"))]
    return PathBuf::from("../data/cnr-2000_32/cnr-2000");
}

/// Runs a command of `webgraph`, such as `build ef`, with the given arguments.
pub fn run(command: &str, args: &[&str]) -> Result<()> {
    cli_main(
        ["webgraph"]
            .into_iter()
            .chain(command.split(' '))
            .chain(args.iter().copied()),
    )
}

/// Returns a small graph with a cycle and with nodes of outdegree 0, 1, 2, and
/// 3.
pub fn small_graph() -> VecGraph {
    VecGraph::from_arcs([
        (0, 1),
        (0, 2),
        (0, 3),
        (1, 2),
        (1, 3),
        (2, 3),
        (2, 4),
        (3, 1),
    ])
}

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

/// Starts recording the messages logged by this process up to the given
/// level.
///
/// Only the first call has an effect.
pub fn record_logs(level: log::LevelFilter) {
    static INIT: Once = Once::new();
    INIT.call_once(|| {
        log::set_logger(&RECORDER).expect("no other logger is set in this process");
        log::set_max_level(level);
    });
}

/// Returns the messages recorded so far.
pub fn recorded_logs() -> Vec<String> {
    RECORDER.0.lock().unwrap().clone()
}

/// Compresses `graph` with endianness `E` and builds its Elias–Fano offsets
/// using the CLI.
pub fn compress_with_ef<E: Endianness>(graph: &VecGraph, basename: &str) -> Result<()>
where
    BufBitWriter<E, WordAdapter<usize, BufWriter<File>>>: CodesWrite<E>,
{
    BvComp::with_basename(basename).comp_graph::<E>(graph)?;
    run("build ef", &[basename])
}

/// Checks that the offsets of a graph are the same as those rebuilt by
/// `webgraph build offsets` from the graph itself.
pub fn check_rebuilt_offsets(basename: &str) -> Result<()> {
    let offsets = format!("{basename}.{OFFSETS_EXTENSION}");
    let original = std::fs::read(&offsets)?;
    std::fs::remove_file(&offsets)?;
    run("build offsets", &[basename])?;
    assert_eq!(
        original,
        std::fs::read(&offsets)?,
        "offsets of {basename} differ from rebuilt offsets"
    );
    Ok(())
}

/// Reads a file of ASCII floating-point values, one per line.
pub fn read_floats(path: &Path) -> Result<Vec<f64>> {
    Ok(std::fs::read_to_string(path)?
        .lines()
        .map(|l| l.parse::<f64>())
        .collect::<Result<_, _>>()?)
}
