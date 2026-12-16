/*
 * SPDX-FileCopyrightText: 2023 Inria
 * SPDX-FileCopyrightText: 2023 Tommaso Fontana
 * SPDX-FileCopyrightText: 2026 Sebastiano Vigna
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

use crate::create_parent_dir;
use crate::*;
use anyhow::Result;
use dsi_bitstream::dispatch::factory::CodesReaderFactoryHelper;
use dsi_bitstream::prelude::*;
use dsi_progress_logger::prelude::*;

use std::path::PathBuf;
use webgraph::prelude::*;

#[derive(Parser, Debug)]
#[command(name = "bvgraph", about = "Writes a graph in the BV format, possibly applying a permutation to its node identifiers.", long_about = None, next_line_help = true)]
pub struct CliArgs {
    #[arg(long)]
    /// The path to an optional permutation to be applied to the graph.​
    pub permutation: Option<PathBuf>,

    #[arg(long, value_enum, default_value_t)]
    /// The format of the permutation file.​
    pub fmt: IntSliceFormat,

    #[clap(flatten)]
    pub common: TransformArgs,
}

pub fn main(args: CliArgs) -> Result<()> {
    ensure_distinct_graphs(&args.common.src, &args.common.dst)?;
    create_parent_dir(&args.common.dst)?;
    dispatch_endianness!(&args.common.src, |E| compress::<E>(args))
}

pub fn compress<E: Endianness>(args: CliArgs) -> Result<()>
where
    MmapHelper<u32>: CodesReaderFactoryHelper<E>,
    for<'a> LoadModeCodesReader<'a, E, Mmap>: BitSeek + Clone + Send + Sync,
{
    let CliArgs {
        common: args,
        permutation,
        fmt,
    } = args;
    let thread_pool = crate::get_thread_pool(args.num_threads.num_threads);
    let memory_usage = args.memory_usage.memory_usage;
    let mut pl = progress_logger![
        display_memory = true,
        log_interval = args.log_interval.log_interval
    ];

    let load_seq = || {
        BvGraphSeq::with_basename(&args.src)
            .endianness::<E>()
            .load()
    };
    // Without --dcf the parts are those in which the graph would split
    // itself, but this call suggests the DCF to the user
    let load_par = || {
        crate::par_graph(
            BvGraph::with_basename(&args.src).endianness::<E>().load()?,
            &args.src,
            args.dcf,
            thread_pool.current_num_threads(),
        )
    };

    let Some(perm_path) = permutation else {
        if args.sequential {
            let graph = load_seq()?;
            thread_pool.install(|| args.ca.compress::<E>(&args.dst, &graph, &mut pl))?;
        } else {
            let graph = load_par()?;
            thread_pool.install(|| args.ca.compress::<E>(&args.dst, &graph, &mut pl))?;
        }
        return Ok(());
    };

    let loaded = fmt.load(&perm_path)?;
    let sorted = dispatch_int_slice!(loaded, |perm| {
        log::info!("Permuting graph with memory usage {}", memory_usage);
        let start = std::time::Instant::now();
        let sorted = if args.sequential {
            let graph = load_seq()?;
            check_perm(perm, graph.num_nodes(), &perm_path)?;
            // The sort is sequential, but it sorts each batch in parallel
            thread_pool
                .install(|| webgraph::transform::permute_seq(&graph, perm, memory_usage, &mut pl))?
        } else {
            let graph = load_par()?;
            check_perm(perm, graph.num_nodes(), &perm_path)?;
            thread_pool
                .install(|| webgraph::transform::permute_par(&graph, perm, memory_usage, &mut pl))?
        };
        log::info!(
            "Permuted the graph. It took {:.3} seconds",
            start.elapsed().as_secs_f64()
        );
        sorted
    });

    thread_pool.install(|| args.ca.compress::<E>(&args.dst, sorted, &mut pl))?;
    Ok(())
}
