/*
 * SPDX-FileCopyrightText: 2026 Sebastiano Vigna
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

use crate::*;
use anyhow::Result;
use std::path::PathBuf;

#[derive(Parser, Debug)]
#[command(name = "perm", about = "Permutes a graph in the BV format according to a given permutation.", long_about = None, next_line_help = true)]
pub struct CliArgs {
    #[arg(index = 3)]
    /// The path to the permutation to apply to the graph.​
    pub permutation: PathBuf,

    #[arg(long, value_enum, default_value_t)]
    /// The format of the permutation file.​
    pub fmt: IntSliceFormat,

    #[clap(flatten)]
    pub common: TransformArgs,
}

/// Delegates to [`to bvgraph`](crate::to::bvgraph), which can apply a
/// permutation while compressing a graph.
pub fn main(args: CliArgs) -> Result<()> {
    crate::to::bvgraph::main(crate::to::bvgraph::CliArgs {
        common: args.common,
        permutation: Some(args.permutation),
        fmt: args.fmt,
    })
}
