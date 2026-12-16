/*
 * SPDX-FileCopyrightText: 2026 Sebastiano Vigna
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

use crate::*;
use anyhow::Result;
use dsi_bitstream::{dispatch::factory::CodesReaderFactoryHelper, prelude::*};
use dsi_progress_logger::prelude::*;
use std::path::PathBuf;
use value_traits::slices::SliceByValue;
use webgraph::prelude::*;

#[derive(Parser, Debug)]
#[command(name = "map", about = "Maps a graph in the BV format through an arbitrary function on nodes, deduplicating arcs.", long_about = None, next_line_help = true)]
pub struct CliArgs {
    #[arg(index = 3)]
    /// The path to the map to apply to the graph.​
    pub map: PathBuf,

    #[arg(long, value_enum, default_value_t)]
    /// The format of the map file.​
    pub fmt: IntSliceFormat,

    #[arg(long)]
    /// The number of nodes of the resulting graph; if not specified, it is
    /// computed as one plus the maximum value in the map; if specified, it must
    /// be strictly greater than the maximum value in the map.​
    pub num_nodes: Option<usize>,

    #[clap(flatten)]
    pub common: TransformArgs,
}

pub fn main(args: CliArgs) -> Result<()> {
    ensure_distinct_graphs(&args.common.src, &args.common.dst)?;
    create_parent_dir(&args.common.dst)?;

    dispatch_endianness!(&args.common.src, |E| map::<E>(args))
}

/// Computes the number of nodes of the mapped graph.
fn mapped_num_nodes<P: SliceByValue<Value = usize>>(
    node_map: &P,
    cli_num_nodes: Option<usize>,
) -> Result<usize> {
    let min_num_nodes = (0..node_map.len())
        .map(|i| node_map.index_value(i) + 1)
        .max()
        .unwrap_or(0);
    match cli_num_nodes {
        Some(n) => {
            anyhow::ensure!(
                n >= min_num_nodes,
                "The specified number of nodes ({}) is not strictly greater than the maximum mapped node ({})",
                n,
                min_num_nodes - 1,
            );
            Ok(n)
        }
        None => Ok(min_num_nodes),
    }
}

pub fn map<E: Endianness>(args: CliArgs) -> Result<()>
where
    MmapHelper<u32>: CodesReaderFactoryHelper<E>,
    for<'a> LoadModeCodesReader<'a, E, Mmap>: BitSeek + Clone + Send + Sync,
{
    let loaded = args.fmt.load(&args.map)?;
    let cli_num_nodes = args.num_nodes;
    let args = args.common;

    let thread_pool = crate::get_thread_pool(args.num_threads.num_threads);
    let memory_usage = args.memory_usage.memory_usage;
    let mut pl = progress_logger![
        display_memory = true,
        log_interval = args.log_interval.log_interval
    ];

    let sorted = dispatch_int_slice!(loaded, |node_map| {
        let num_nodes = mapped_num_nodes(node_map, cli_num_nodes)?;

        log::info!("Mapping graph with memory usage {}", memory_usage);
        let start = std::time::Instant::now();
        let sorted = if args.sequential {
            let graph = BvGraphSeq::with_basename(&args.src)
                .endianness::<E>()
                .load()?;
            // The sort is sequential, but it sorts each batch in parallel
            thread_pool.install(|| {
                webgraph::transform::map_seq(&graph, node_map, num_nodes, memory_usage, &mut pl)
            })?
        } else {
            let graph = BvGraph::with_basename(&args.src).endianness::<E>().load()?;
            let graph = crate::par_graph(
                graph,
                &args.src,
                args.dcf,
                thread_pool.current_num_threads(),
            )?;
            thread_pool.install(|| {
                webgraph::transform::map_par(&graph, node_map, num_nodes, memory_usage, &mut pl)
            })?
        };
        log::info!(
            "Mapped the graph. It took {:.3} seconds",
            start.elapsed().as_secs_f64()
        );
        sorted
    });

    thread_pool.install(|| args.ca.compress::<E>(&args.dst, sorted, &mut pl))?;
    Ok(())
}
