/*
 * SPDX-FileCopyrightText: 2026 Sebastiano Vigna
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

// This test must have a binary of its own: Rayon's global pool exists once
// per process, and any other test might build it.

use clap::CommandFactory;

#[test]
fn test_arguments_do_not_build_the_global_pool() {
    // Regression: the default of the number of threads was
    // rayon::current_num_threads(), which clap evaluates when building the
    // command line; outside a pool, it builds Rayon's global pool, with one
    // thread per core, whatever the number of threads requested
    webgraph_cli::Cli::command().build();
    webgraph_cli::sccs::Cli::command().build();
    assert!(
        rayon::ThreadPoolBuilder::new()
            .num_threads(1)
            .build_global()
            .is_ok(),
        "building the command line built Rayon's global pool"
    );
}
