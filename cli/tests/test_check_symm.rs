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
use dsi_bitstream::prelude::*;
use webgraph::graphs::vec_graph::VecGraph;

/// Checks that `check symm` exits with status 1 on a graph that is not
/// symmetric, after removing the temporary files of the transpose.
#[test]
fn test_check_symm_not_symmetric() -> Result<()> {
    // Regression: the command exited while the transpose was alive, so its
    // batch files were left in the temporary directory.
    let tmp = tempfile::tempdir()?;
    let tmp_dir = tempfile::tempdir()?;
    let basename = tmp.path().join("graph").display().to_string();
    common::compress_with_ef::<BE>(
        &VecGraph::from_arcs([(0, 1), (1, 0), (1, 2), (2, 1), (2, 3)]),
        &basename,
    )?;
    let status = std::process::Command::new(env!("CARGO_BIN_EXE_webgraph"))
        .args(["check", "symm", &basename])
        .env("TMPDIR", tmp_dir.path())
        .stderr(std::process::Stdio::null())
        .status()?;
    assert_eq!(status.code(), Some(1));
    assert_eq!(std::fs::read_dir(tmp_dir.path())?.count(), 0);
    Ok(())
}
