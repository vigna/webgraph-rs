/*
 * SPDX-FileCopyrightText: 2025 Tommaso Fontana
 * SPDX-FileCopyrightText: 2025 Sebastiano Vigna
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */
use crate::{IntSliceFormat, LogIntervalArg, NumThreadsArg};
use anyhow::{Result, ensure};
use clap::{ArgGroup, Parser, ValueEnum};
use dsi_bitstream::dispatch::factory::CodesReaderFactoryHelper;
use dsi_bitstream::prelude::*;
use dsi_progress_logger::progress_logger;
use std::path::PathBuf;
use webgraph::prelude::{
    BvGraph, LoadModeCodesReader, Mmap, RandomAccessLabeling, SequentialLabeling,
};
use webgraph::utils::MmapHelper;
use webgraph_algo::distances::exact_sum_sweep::{
    All, AllForward, Diameter, Level, Radius, RadiusDiameter,
};

#[derive(Parser, Debug)]
#[command(group(
        ArgGroup::new("symmetric or transpose")
        .required(true)
        .multiple(false)
        .args(["transpose", "symmetric"]),
))]
#[command(name = "exact-sum-sweep", about = "Computes radius, diameter, and possibly eccentricities using the ExactSumSweep algorithm (scalar values are printed on stdout).", long_about = None, next_line_help = true)]
pub struct CliArgs {
    /// The items to be computed ("all-forward" computes forward eccentricities,
    /// "all" computes both forward and backward eccentricities).​
    #[arg(value_enum)]
    pub level: LevelArg,

    /// The basename of the graph.​
    pub basename: PathBuf,

    #[arg(long)]
    /// The basename of the transpose of the graph. If the graph is symmetric,
    /// use the --symm option instead.​
    pub transpose: Option<PathBuf>,

    #[arg(short, long = "symm")]
    /// The graph is symmetric.​
    pub symmetric: bool,

    /// Output path for the forward eccentricities.​
    #[arg(short, long)]
    pub forward: Option<PathBuf>,

    /// Output path for the backward eccentricities.​
    #[arg(short, long)]
    pub backward: Option<PathBuf>,

    #[arg(long, value_enum, default_value_t = IntSliceFormat::Ascii)]
    /// The storage format for eccentricities.​
    pub fmt: IntSliceFormat,

    #[arg(long)]
    /// Disables total-distance tie-breaking to save memory (16 bytes per node).​
    pub no_tot: bool,

    #[clap(flatten)]
    pub num_threads: NumThreadsArg,

    #[clap(flatten)]
    pub log_interval: LogIntervalArg,
}

/// The level of exact sum sweep to compute.​
#[derive(Debug, Copy, Clone, PartialEq, Eq, PartialOrd, Ord, ValueEnum)]
pub enum LevelArg {
    Radius,
    Diameter,
    #[clap(name = "radius-diameter")]
    RadiusDiameter,
    #[clap(name = "all-forward")]
    AllForward,
    All,
}

pub fn main(args: CliArgs) -> Result<()> {
    // The ArgGroup guarantees that exactly one of --symm and the transpose
    // basename is present.
    ensure!(
        args.forward.is_none() || matches!(args.level, LevelArg::All | LevelArg::AllForward),
        "You can only pass --forward with --level=all or --level=all-forward, as the forward eccentricities won't be computed otherwise."
    );
    ensure!(
        !(args.forward.is_none() && matches!(args.level, LevelArg::All | LevelArg::AllForward)),
        "If --level=all or --level=all-forward, you should pass --forward to store the computed eccentricities."
    );
    ensure!(
        !(args.backward.is_some() && args.level != LevelArg::All),
        "You can only pass --backward with --level=all as the backward eccentricities won't be computed otherwise."
    );
    ensure!(
        !(args.level == LevelArg::All && args.symmetric && args.backward.is_some()),
        "You cannot pass --backward with --symm and --level=all as the eccentricities of a symmetric graph are the same in both directions."
    );

    dispatch_endianness!(&args.basename, |E| exact_sum_sweep::<E>(args))
}

pub fn exact_sum_sweep<E: Endianness>(args: CliArgs) -> Result<()>
where
    MmapHelper<u32>: CodesReaderFactoryHelper<E>,
    for<'a> LoadModeCodesReader<'a, E, Mmap>: BitSeek + Clone + Send + Sync,
{
    let graph = BvGraph::with_basename(&args.basename)
        .endianness::<E>()
        .load()?;
    ensure!(graph.num_nodes() > 0, "The graph has no nodes");

    let thread_pool = crate::get_thread_pool(args.num_threads.num_threads);
    let mut pl = progress_logger![
        display_memory = true,
        log_interval = args.log_interval.log_interval,
    ];

    let use_tot = !args.no_tot;

    // Prints radius, diameter, the related vertices, and iterations.
    macro_rules! print_radius_diameter {
        ($out:expr) => {{
            println!("Radius: {}", $out.radius);
            println!("Diameter: {}", $out.diameter);
            println!("Radial vertex: {}", $out.radial_vertex);
            println!("Diametral vertex: {}", $out.diametral_vertex);
            println!("Radius iterations: {}", $out.radius_iterations);
            println!("Diameter iterations: {}", $out.diameter_iterations);
        }};
    }

    macro_rules! ess {
        (symm $Level:ident) => {
            $Level::run_symm(graph, use_tot, &mut pl)
        };
        ($Level:ident, $transpose:expr) => {
            $Level::run(graph, $transpose, None, use_tot, &mut pl)
        };
    }

    if args.symmetric {
        match args.level {
            LevelArg::Radius => {
                let out = thread_pool.install(|| ess!(symm Radius));
                println!("Radius: {}", out.radius);
                println!("Radial vertex: {}", out.radial_vertex);
                println!("Radius iterations: {}", out.radius_iterations);
            }
            LevelArg::Diameter => {
                let out = thread_pool.install(|| ess!(symm Diameter));
                println!("Diameter: {}", out.diameter);
                println!("Diametral vertex: {}", out.diametral_vertex);
                println!("Diameter iterations: {}", out.diameter_iterations);
            }
            LevelArg::RadiusDiameter => {
                let out = thread_pool.install(|| ess!(symm RadiusDiameter));
                print_radius_diameter!(out);
            }
            LevelArg::AllForward | LevelArg::All => {
                let out = thread_pool.install(|| ess!(symm All));
                print_radius_diameter!(out);
                println!("Iterations: {}", out.iterations);
                args.fmt
                    .store(args.forward.as_ref().unwrap(), &out.eccentricities, None)?;
            }
        }
    } else {
        let transpose_path = args
            .transpose
            .as_ref()
            .expect("You have to pass the transposed graph if the graph is not symmetric.");
        let transpose = BvGraph::with_basename(transpose_path)
            .endianness::<E>()
            .load()?;
        ensure!(
            transpose.num_nodes() == graph.num_nodes() && transpose.num_arcs() == graph.num_arcs(),
            "The transpose has {} nodes and {} arcs, but the graph has {} nodes and {} arcs",
            transpose.num_nodes(),
            transpose.num_arcs(),
            graph.num_nodes(),
            graph.num_arcs()
        );

        match args.level {
            LevelArg::Radius => {
                let out = thread_pool.install(|| ess!(Radius, transpose));
                println!("Radius: {}", out.radius);
                println!("Radial vertex: {}", out.radial_vertex);
                println!("Radius iterations: {}", out.radius_iterations);
            }
            LevelArg::Diameter => {
                let out = thread_pool.install(|| ess!(Diameter, transpose));
                println!("Diameter: {}", out.diameter);
                println!("Diametral vertex: {}", out.diametral_vertex);
                println!("Diameter iterations: {}", out.diameter_iterations);
            }
            LevelArg::RadiusDiameter => {
                let out = thread_pool.install(|| ess!(RadiusDiameter, transpose));
                print_radius_diameter!(out);
            }
            LevelArg::AllForward => {
                let out = thread_pool.install(|| ess!(AllForward, transpose));
                print_radius_diameter!(out);
                println!("Forward iterations: {}", out.forward_iterations);
                args.fmt.store(
                    args.forward.as_ref().unwrap(),
                    &out.forward_eccentricities,
                    None,
                )?;
            }
            LevelArg::All => {
                let out = thread_pool.install(|| ess!(All, transpose));
                print_radius_diameter!(out);
                println!("Forward iterations: {}", out.forward_iterations);
                println!("All iterations: {}", out.all_iterations);
                args.fmt.store(
                    args.forward.as_ref().unwrap(),
                    &out.forward_eccentricities,
                    None,
                )?;
                if let Some(backward) = args.backward.as_ref() {
                    args.fmt
                        .store(backward, &out.backward_eccentricities, None)?;
                }
            }
        }
    }

    Ok(())
}
