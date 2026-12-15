/*
 * SPDX-FileCopyrightText: 2026 Sebastiano Vigna
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

//! Tests for data races, which are detected by Miri: graphs must be very small.

use anyhow::Result;
use webgraph::graphs::vec_graph::VecGraph;
use webgraph::utils::Granularity;
use webgraph_algo::rank::{pagerank::PageRank, preds::MaxIter};

#[test]
fn test_pagerank() -> Result<()> {
    // Regression: threads read without synchronization the ranks of nodes being
    // updated by other threads.
    const N: usize = 4;
    let clique = VecGraph::from_arcs(
        (0..N).flat_map(|x| (0..N).filter(move |&y| y != x).map(move |y| (x, y))),
    );
    let pool = rayon::ThreadPoolBuilder::new().num_threads(2).build()?;
    pool.install(|| {
        let mut pagerank = PageRank::new(&clique);
        pagerank.granularity(Granularity::Nodes(1));
        pagerank.run(MaxIter::from(5));
        for &rank in pagerank.rank() {
            assert!((rank - 1.0 / N as f64).abs() < 1E-9, "{rank}");
        }
    });
    Ok(())
}
