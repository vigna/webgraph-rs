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
use std::path::PathBuf;
use webgraph::prelude::*;

#[derive(Parser, Debug)]
#[command(name = "symmetrize", about = "Symmetrizes a graph in the BV format by adding missing reverse arcs, optionally removing self-loops and applying a permutation.", long_about = None, next_line_help = true)]
pub struct CliArgs {
    #[arg(long)]
    /// Remove self-loops from the result.​
    pub no_loops: bool,

    #[arg(long)]
    /// The basename of a pre-computed transposed version of the source graph,
    /// which will be used to speed up the symmetrization. Unless a permutation
    /// is specified, no arc is sorted, and --dcf has no effect.​
    pub transpose: Option<PathBuf>,

    #[arg(long)]
    /// The path to an optional permutation to apply to the graph.​
    pub permutation: Option<PathBuf>,

    #[arg(long, value_enum, default_value_t)]
    /// The format of the permutation file.​
    pub fmt: IntSliceFormat,

    #[clap(flatten)]
    pub common: TransformArgs,
}

/// Compresses the union of a graph and its transpose, possibly removing
/// self-loops.
macro_rules! compress_union {
    ($E:ty, $args:expr, $no_loops:expr, $thread_pool:expr, $graph:expr, $graph_t:expr) => {{
        let (graph, graph_t) = ($graph, $graph_t);
        anyhow::ensure!(
            graph_t.num_nodes() == graph.num_nodes(),
            "The number of nodes in the graph and its transpose do not match! {} != {}",
            graph.num_nodes(),
            graph_t.num_nodes()
        );
        let mut pl = progress_logger![
            display_memory = true,
            log_interval = $args.log_interval.log_interval
        ];
        let union = UnionGraph(graph, graph_t);
        if $no_loops {
            let union = NoSelfLoopsGraph(union);
            $thread_pool.install(|| $args.ca.compress::<$E>(&$args.dst, &union, &mut pl))?;
        } else {
            $thread_pool.install(|| $args.ca.compress::<$E>(&$args.dst, &union, &mut pl))?;
        }
    }};
}

pub fn main(args: CliArgs) -> Result<()> {
    ensure_distinct_graphs(&args.common.src, &args.common.dst)?;
    if let Some(transpose) = &args.transpose {
        ensure_distinct_graphs(transpose, &args.common.dst)?;
    }
    create_parent_dir(&args.common.dst)?;

    dispatch_endianness!(&args.common.src, |E| {
        if args.common.sequential {
            symmetrize_seq::<E>(args)
        } else {
            symmetrize_par::<E>(args)
        }
    })
}

/// Parallel version of [`symmetrize_seq`].
pub fn symmetrize_par<E: Endianness>(args: CliArgs) -> Result<()>
where
    MmapHelper<u32>: CodesReaderFactoryHelper<E>,
    for<'a> LoadModeCodesReader<'a, E, Mmap>: BitSeek + Clone + Send + Sync,
{
    let CliArgs {
        common: args,
        no_loops,
        transpose,
        permutation,
        fmt,
    } = args;
    let thread_pool = crate::get_thread_pool(args.num_threads.num_threads);
    let log_interval = args.log_interval.log_interval;
    let memory_usage = args.memory_usage.memory_usage;

    match (permutation, transpose) {
        // Load the transposed graph and use it to directly compress the graph
        // without doing any sorting
        (None, Some(t_path)) => {
            log::info!("Transposed graph provided, using it to symmetrize the graph");
            if args.dcf {
                log::warn!(
                    "No arc is sorted when a transposed graph is provided: --dcf is ignored"
                );
            }
            compress_union!(
                E,
                args,
                no_loops,
                thread_pool,
                BvGraph::with_basename(&args.src).endianness::<E>().load()?,
                BvGraph::with_basename(&t_path).endianness::<E>().load()?
            );
        }
        // apply the permutation, don't care if the transposed graph is already computed
        // as we cannot really exploit it
        (Some(perm_path), None | Some(_)) => {
            log::info!("Permutation provided, applying it to the graph");

            let loaded = fmt.load(&perm_path)?;

            dispatch_int_slice!(loaded, |perm| {
                // We split the BvGraph directly and apply the permutation
                // inline rather than wrapping it in a PermutedGraph and
                // calling symmetrize_par. PermutedGraph's SplitLabeling
                // uses split::seq::Iter, which advances sequentially to
                // each cutpoint; it cannot use split::ra::Iter because
                // PermutedGraph does not implement RandomAccessLabeling
                // (that would require the inverse permutation).
                let graph =
                    webgraph::graphs::bvgraph::random_access::BvGraph::with_basename(&args.src)
                        .endianness::<E>()
                        .load()?;
                let num_nodes = graph.num_nodes();
                check_perm(perm, num_nodes, &perm_path)?;

                let cp = crate::cutpoints(
                    &args.src,
                    num_nodes,
                    graph.get_num_arcs(),
                    args.dcf,
                    thread_pool.current_num_threads(),
                )?;

                thread_pool.install(|| {
                    let mut pl =
                        progress_logger![display_memory = true, log_interval = log_interval];
                    let conf = ParSortedGraph::config()
                        .dedup()
                        .memory_usage(memory_usage)
                        .progress_logger(&mut pl);

                    let pairs: Vec<_> = graph
                        .split_iter_at(cp)
                        .map(|iter| {
                            iter.into_pairs().flat_map(move |(src, dst)| {
                                let ps = perm.index_value(src);
                                let pd = perm.index_value(dst);
                                if ps != pd {
                                    Some((ps, pd)).into_iter().chain(Some((pd, ps)))
                                } else if !no_loops {
                                    Some((ps, pd)).into_iter().chain(None)
                                } else {
                                    None.into_iter().chain(None)
                                }
                            })
                        })
                        .collect();

                    let sorted = conf.par_sort_pair_iters(num_nodes, pairs)?;
                    args.ca.compress::<E>(&args.dst, sorted, &mut pl)
                })
            })?;
        }
        // Compute the transpose on the fly
        (None, None) => {
            log::info!(
                "No permutation or transposed graph provided, computing the transpose on the fly"
            );

            let graph = webgraph::graphs::bvgraph::random_access::BvGraph::with_basename(&args.src)
                .endianness::<E>()
                .load()?;
            // The parts in which the arcs to sort are read; the parts of the
            // result are chosen by the sorter, so that each contains about
            // the same number of arcs
            let graph = crate::par_graph(
                graph,
                &args.src,
                args.dcf,
                thread_pool.current_num_threads(),
            )?;

            macro_rules! symmetrize_and_compress {
                ($no_loops:expr) => {
                    thread_pool.install(|| {
                        let mut pl =
                            progress_logger![display_memory = true, log_interval = log_interval];
                        let sorted = webgraph::transform::symmetrize_sorted_par::<$no_loops, _>(
                            &graph,
                            memory_usage,
                            &mut pl,
                        )?;
                        args.ca.compress::<E>(&args.dst, sorted, &mut pl)
                    })?
                };
            }
            if no_loops {
                symmetrize_and_compress!(true);
            } else {
                symmetrize_and_compress!(false);
            }
        }
    }

    Ok(())
}

/// Sequential version of [`symmetrize_par`].
pub fn symmetrize_seq<E: Endianness>(args: CliArgs) -> Result<()>
where
    MmapHelper<u32>: CodesReaderFactoryHelper<E>,
    for<'a> LoadModeCodesReader<'a, E, Mmap>: Clone + Send + Sync,
{
    let CliArgs {
        common: args,
        no_loops,
        transpose,
        permutation,
        fmt,
    } = args;
    let thread_pool = crate::get_thread_pool(args.num_threads.num_threads);
    let log_interval = args.log_interval.log_interval;
    let memory_usage = args.memory_usage.memory_usage;

    // Symmetrizes sequentially a graph and compresses the result.
    macro_rules! symmetrize_and_compress {
        ($graph:expr) => {{
            let mut pl = progress_logger![display_memory = true, log_interval = log_interval];
            // The sort is sequential, but it sorts each batch in parallel
            if no_loops {
                let sorted = thread_pool.install(|| {
                    webgraph::transform::symmetrize_seq::<true>($graph, memory_usage, &mut pl)
                })?;
                thread_pool.install(|| args.ca.compress::<E>(&args.dst, sorted, &mut pl))
            } else {
                let sorted = thread_pool.install(|| {
                    webgraph::transform::symmetrize_seq::<false>($graph, memory_usage, &mut pl)
                })?;
                thread_pool.install(|| args.ca.compress::<E>(&args.dst, sorted, &mut pl))
            }
        }};
    }

    match (permutation, transpose) {
        (None, Some(t_path)) => {
            log::info!("Transposed graph provided, using it to symmetrize the graph");
            compress_union!(
                E,
                args,
                no_loops,
                thread_pool,
                BvGraphSeq::with_basename(&args.src)
                    .endianness::<E>()
                    .load()?,
                BvGraphSeq::with_basename(&t_path)
                    .endianness::<E>()
                    .load()?
            );
        }
        (Some(perm_path), None | Some(_)) => {
            log::info!("Permutation provided, applying it to the graph");

            let loaded = fmt.load(&perm_path)?;

            dispatch_int_slice!(loaded, |perm| {
                let seq_graph = BvGraphSeq::with_basename(&args.src)
                    .endianness::<E>()
                    .load()?;
                check_perm(perm, seq_graph.num_nodes(), &perm_path)?;
                symmetrize_and_compress!(&PermutedGraph::new(&seq_graph, perm))
            })?;
        }
        (None, None) => {
            log::info!(
                "No permutation or transposed graph provided, computing the transpose on the fly"
            );

            let seq_graph = BvGraphSeq::with_basename(&args.src)
                .endianness::<E>()
                .load()?;
            symmetrize_and_compress!(&seq_graph)?;
        }
    }

    Ok(())
}
