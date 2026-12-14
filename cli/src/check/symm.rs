/*
 * SPDX-FileCopyrightText: 2026 Sebastiano Vigna
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

use crate::*;
use anyhow::Result;
use dsi_bitstream::dispatch::factory::CodesReaderFactoryHelper;
use dsi_bitstream::prelude::*;
use dsi_progress_logger::prelude::*;
use lender::prelude::*;
use std::path::PathBuf;
use std::process::exit;
use webgraph::prelude::*;

#[derive(Parser, Debug)]
#[command(
    name = "symm",
    about = "Checks that a graph is symmetric (AKA undirected).",
    long_about = "Checks that a graph is symmetric (AKA undirected) by comparing it with its transpose, computed on the fly using parallel sorting. Optionally checks for the absence of loops.",
    next_line_help = true
)]
pub struct CliArgs {
    /// The basename of the graph.​
    pub basename: PathBuf,

    #[arg(long)]
    /// Also check that the graph has no loops (i.e., that the graph is simple).​
    pub simple: bool,

    #[clap(flatten)]
    pub num_threads: NumThreadsArg,

    #[arg(long)]
    /// Uses the degree cumulative function to balance work by arcs rather than
    /// by nodes; the DCF must have been pre-built with `webgraph build dcf`,
    /// and the check must be parallel (i.e., the Elias–Fano file must exist).​
    pub dcf: bool,

    #[clap(flatten)]
    pub memory_usage: MemoryUsageArg,

    #[clap(flatten)]
    pub log_interval: LogIntervalArg,
}

pub fn main(args: CliArgs) -> Result<()> {
    dispatch_endianness!(&args.basename, |E| check_symm::<E>(args))
}

pub fn check_symm<E: Endianness>(args: CliArgs) -> Result<()>
where
    MmapHelper<u32>: CodesReaderFactoryHelper<E>,
    for<'a> LoadModeCodesReader<'a, E, Mmap>: BitSeek + Clone + Send + Sync,
{
    let thread_pool = crate::get_thread_pool(args.num_threads.num_threads);

    let has_ef =
        std::fs::metadata(args.basename.with_extension(EF_EXTENSION)).is_ok_and(|x| x.is_file());

    if !has_ef {
        ensure!(
            !args.dcf,
            "--dcf needs a parallel check, which needs the Elias–Fano file of the graph; build it with `webgraph build ef {}`",
            args.basename.display()
        );
        log::warn!(SEQ_PROC_WARN![], args.basename.display());
    }

    let check_simple = args.simple;

    let symmetric = if has_ef {
        let graph =
            webgraph::graphs::bvgraph::random_access::BvGraph::with_basename(&args.basename)
                .endianness::<E>()
                .load()?;

        // The parts in which the arcs to sort are read; the parts of the
        // transpose are chosen by the sorter
        let graph = crate::par_graph(
            graph,
            &args.basename,
            args.dcf,
            thread_pool.current_num_threads(),
        )?;

        // Transpose the graph in parallel and compare
        thread_pool.install(|| {
            let mut pl = progress_logger![
                display_memory = true,
                log_interval = args.log_interval.log_interval
            ];
            let transposed = webgraph::transform::transpose_par(
                &graph,
                args.memory_usage.memory_usage,
                &mut pl,
            )?;
            compare(&graph, &transposed, check_simple)
        })?
    } else {
        let graph =
            webgraph::graphs::bvgraph::sequential::BvGraphSeq::with_basename(&args.basename)
                .endianness::<E>()
                .load()?;

        // Transpose sequentially
        let mut pl = progress_logger![
            display_memory = true,
            log_interval = args.log_interval.log_interval
        ];
        // The sort is sequential, but it sorts each batch in parallel;
        // dropping the transpose removes its batch files in parallel, so it
        // must be dropped in the pool, also when returning early
        thread_pool.install(|| {
            let transposed =
                webgraph::transform::transpose_seq(graph, args.memory_usage.memory_usage, &mut pl)?;

            // Reload the graph for comparison (transpose consumed it)
            let graph =
                webgraph::graphs::bvgraph::sequential::BvGraphSeq::with_basename(&args.basename)
                    .endianness::<E>()
                    .load()?;

            compare(&graph, &transposed, check_simple)
        })?
    };
    // The process exits only after the transpose has been dropped, which
    // removes its temporary files
    if !symmetric {
        exit(1);
    }
    Ok(())
}

/// Compares a graph with its transpose, checking for symmetry and optionally
/// for the absence of self-loops, and returns whether the check passed,
/// printing the reason on standard error if it did not.
fn compare<G0, G1>(graph: &G0, transpose: &G1, check_simple: bool) -> Result<bool>
where
    G0: SequentialGraph,
    G1: SequentialGraph,
    for<'a> G0::Lender<'a>: SortedLender,
    for<'a> G1::Lender<'a>: SortedLender,
{
    if check_simple {
        log::info!("Checking symmetry and absence of self-loops...");
    } else {
        log::info!("Checking symmetry...");
    }

    if graph.num_nodes() != transpose.num_nodes() {
        eprintln!(
            "Number of nodes differ: {} vs {}",
            graph.num_nodes(),
            transpose.num_nodes()
        );
        return Ok(false);
    }

    let mut g_iter = graph.iter();
    let mut t_iter = transpose.iter();

    while let Some((node, succ)) = g_iter.next() {
        let (_t_node, t_succ) = t_iter.next().expect("transposed graph has fewer nodes");

        let mut s_iter = succ.into_iter();
        let mut t_s_iter = t_succ.into_iter();

        loop {
            match (s_iter.next(), t_s_iter.next()) {
                (Some(s), Some(t)) => {
                    if check_simple && s == node {
                        eprintln!("Node {} has a self-loop", node);
                        return Ok(false);
                    }
                    if s != t {
                        eprintln!(
                            "Graph is not symmetric: node {} has successor {} but transpose has {}",
                            node, s, t
                        );
                        return Ok(false);
                    }
                }
                (None, None) => break,
                (Some(_), None) => {
                    eprintln!(
                        "Graph is not symmetric: node {} has more successors than its transpose",
                        node
                    );
                    return Ok(false);
                }
                (None, Some(_)) => {
                    eprintln!(
                        "Graph is not symmetric: node {} has fewer successors than its transpose",
                        node
                    );
                    return Ok(false);
                }
            }
        }
    }

    log::info!("Graph is symmetric.");
    if check_simple {
        log::info!("Graph has no self-loops.");
    }
    Ok(true)
}
