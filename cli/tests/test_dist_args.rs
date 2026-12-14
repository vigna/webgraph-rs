/*
 * SPDX-FileCopyrightText: 2026 Sebastiano Vigna
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

use clap::Parser;
use std::path::PathBuf;
use webgraph_cli::dist::{ess, hyperball};

// Regression: the transpose was a positional argument following the basename,
// but clap put the required group "transpose or --symm" first in the usage
// line, so following the usage line swapped the graph and its transpose,
// which HyperBall accepted silently, computing the centralities of the
// transpose. The transpose is now passed with --transpose.

#[test]
fn test_hyperball_transpose_is_named() {
    let args = hyperball::CliArgs::try_parse_from(["hyperball", "graph", "--transpose", "graph-t"])
        .unwrap();
    assert_eq!(args.basename, PathBuf::from("graph"));
    assert_eq!(args.transpose, Some(PathBuf::from("graph-t")));

    let args = hyperball::CliArgs::try_parse_from(["hyperball", "graph", "--symm"]).unwrap();
    assert!(args.symmetric);

    // Two graphs in a row are refused, as is no transpose at all
    assert!(hyperball::CliArgs::try_parse_from(["hyperball", "graph-t", "graph"]).is_err());
    assert!(hyperball::CliArgs::try_parse_from(["hyperball", "graph"]).is_err());
}

#[test]
fn test_ess_transpose_is_named() {
    let args = ess::CliArgs::try_parse_from([
        "exact-sum-sweep",
        "radius",
        "graph",
        "--transpose",
        "graph-t",
    ])
    .unwrap();
    assert_eq!(args.basename, PathBuf::from("graph"));
    assert_eq!(args.transpose, Some(PathBuf::from("graph-t")));

    let args =
        ess::CliArgs::try_parse_from(["exact-sum-sweep", "radius", "graph", "--symm"]).unwrap();
    assert!(args.symmetric);

    assert!(
        ess::CliArgs::try_parse_from(["exact-sum-sweep", "radius", "graph", "graph-t"]).is_err()
    );
    assert!(ess::CliArgs::try_parse_from(["exact-sum-sweep", "radius", "graph"]).is_err());
}
