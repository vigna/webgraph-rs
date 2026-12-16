/*
 * SPDX-FileCopyrightText: 2023 Inria
 * SPDX-FileCopyrightText: 2023 Tommaso Fontana
 * SPDX-FileCopyrightText: 2026 Sebastiano Vigna
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

use crate::*;
use anyhow::Result;
use dsi_bitstream::{dispatch::factory::CodesReaderFactoryHelper, prelude::*};
use dsi_progress_logger::prelude::*;
use webgraph::prelude::*;

#[derive(Parser, Debug)]
#[command(name = "transpose", about = "Transposes a graph in the BV format.", long_about = None, next_line_help = true)]
pub struct CliArgs {
    #[clap(flatten)]
    pub common: TransformArgs,
}

pub fn main(args: CliArgs) -> Result<()> {
    let args = args.common;
    ensure_distinct_graphs(&args.src, &args.dst)?;
    create_parent_dir(&args.dst)?;

    dispatch_endianness!(&args.src, |E| transpose::<E>(args))
}

pub fn transpose<E: Endianness>(args: TransformArgs) -> Result<()>
where
    MmapHelper<u32>: CodesReaderFactoryHelper<E>,
    for<'a> LoadModeCodesReader<'a, E, Mmap>: BitSeek + Clone + Send + Sync,
{
    let thread_pool = crate::get_thread_pool(args.num_threads.num_threads);
    let memory_usage = args.memory_usage.memory_usage;
    let mut pl = progress_logger![
        display_memory = true,
        log_interval = args.log_interval.log_interval
    ];

    // The sort takes its number of threads from the current pool
    let sorted = if args.sequential {
        let graph = BvGraphSeq::with_basename(&args.src)
            .endianness::<E>()
            .load()?;
        // The sort is sequential, but it sorts each batch in parallel
        thread_pool.install(|| webgraph::transform::transpose_seq(&graph, memory_usage, &mut pl))?
    } else {
        let graph = BvGraph::with_basename(&args.src).endianness::<E>().load()?;
        let graph = crate::par_graph(
            graph,
            &args.src,
            args.dcf,
            thread_pool.current_num_threads(),
        )?;
        thread_pool.install(|| webgraph::transform::transpose_par(&graph, memory_usage, &mut pl))?
    };

    // The transposed graph is compressed in the parts chosen by the sorter,
    // each containing about the same number of arcs (the DCF of the source
    // does not describe the transpose)
    thread_pool.install(|| args.ca.compress::<E>(&args.dst, sorted, &mut pl))?;
    Ok(())
}
