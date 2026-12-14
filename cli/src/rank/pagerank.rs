/*
 * SPDX-FileCopyrightText: 2026 Sebastiano Vigna
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

use crate::{FloatSliceFormat, GranularityArgs, LogIntervalArg, NumThreadsArg, get_thread_pool};
use anyhow::{Result, bail, ensure};
use clap::Parser;
use dsi_bitstream::dispatch::factory::CodesReaderFactoryHelper;
use dsi_bitstream::prelude::*;
use dsi_progress_logger::progress_logger;
use predicates::prelude::*;
use std::path::PathBuf;
use value_traits::slices::SliceByValue;
use webgraph::prelude::{BvGraph, LoadModeCodesReader, Mmap};
use webgraph::traits::{RandomAccessGraph, SequentialLabeling};
use webgraph::utils::MmapHelper;
use webgraph_algo::rank::pagerank::PredParams;
use webgraph_algo::rank::preds::{L1Norm, MaxIter};
use webgraph_algo::rank::{Mode, PageRank};

/// The PageRank mode.​
#[derive(clap::ValueEnum, Debug, Clone, Copy, Default)]
pub enum CliMode {
    /// Uses the preference vector as dangling-node distribution.​
    #[default]
    StronglyPreferential,
    /// Uses a uniform dangling-node distribution regardless of the preference
    /// vector.​
    WeaklyPreferential,
    /// Zero out the dangling-node contribution (pseudorank).​
    PseudoRank,
}

impl From<CliMode> for Mode {
    fn from(m: CliMode) -> Self {
        match m {
            CliMode::StronglyPreferential => Mode::StronglyPreferential,
            CliMode::WeaklyPreferential => Mode::WeaklyPreferential,
            CliMode::PseudoRank => Mode::PseudoRank,
        }
    }
}

#[derive(Parser, Debug)]
#[command(
    name = "pagerank",
    about = "Computes PageRank using parallel Gauss–Seidel iteration.",
    long_about = None, next_line_help = true)]
pub struct CliArgs {
    /// The basename of the transpose of the graph.​
    pub transpose: PathBuf,

    #[arg(short, long)]
    /// Where to store the rank vector.​
    pub output: PathBuf,

    #[arg(short, long, default_value_t = 0.85)]
    /// The damping factor α (must be in the interval [0 . . 1).​
    pub alpha: f64,

    #[arg(long)]
    /// Maximum number of iterations.​
    pub max_iter: Option<usize>,

    #[arg(long, default_value_t = 1e-6)]
    /// The ℓ₁ norm threshold to stop.​
    pub threshold: f64,

    #[arg(short, long)]
    /// Path to a preference (personalization) vector.​
    pub preference: Option<PathBuf>,

    #[arg(long, value_enum, default_value_t = FloatSliceFormat::Ascii)]
    /// The input format for the preference vector.​
    pub preference_fmt: FloatSliceFormat,

    #[arg(short, long, value_enum, default_value_t = CliMode::StronglyPreferential)]
    /// The PageRank mode.​
    pub mode: CliMode,

    #[arg(long, value_enum, default_value_t = FloatSliceFormat::Ascii)]
    /// The output format for the rank vector.​
    pub fmt: FloatSliceFormat,

    #[arg(long)]
    /// Decimal digits for text output formats.​
    pub precision: Option<usize>,

    #[clap(flatten)]
    pub num_threads: NumThreadsArg,

    #[clap(flatten)]
    pub granularity: GranularityArgs,

    #[clap(flatten)]
    pub log_interval: LogIntervalArg,
}

pub fn main(args: CliArgs) -> Result<()> {
    ensure!(
        // Note that 0.0..1.0 is [0.0..1.0) in mathematical notation
        (0.0..1.0).contains(&args.alpha),
        "The damping factor must be in [0 . . 1), got {}",
        args.alpha
    );

    dispatch_endianness!(&args.transpose, |E| pagerank::<E>(args))
}

fn run_and_store<G: RandomAccessGraph + Sync + Send, V: SliceByValue<Value = f64> + Sync + Send>(
    pr: &mut PageRank<G, V>,
    predicate: impl predicates::Predicate<PredParams> + Send,
    pl: &mut (impl dsi_progress_logger::ProgressLog + Send),
    thread_pool: &rayon::ThreadPool,
    args: &CliArgs,
) -> Result<()> {
    thread_pool.install(|| pr.run_with_logging(predicate, pl));

    log::info!(
        "Completed after {} iteration(s), norm delta = {}",
        pr.iterations(),
        pr.norm_delta()
    );

    args.fmt.store(&args.output, pr.rank(), args.precision)?;
    Ok(())
}

pub fn pagerank<E: Endianness>(args: CliArgs) -> Result<()>
where
    MmapHelper<u32>: CodesReaderFactoryHelper<E>,
    for<'a> LoadModeCodesReader<'a, E, Mmap>: BitSeek + Clone + Send + Sync,
{
    let mut pl = progress_logger![
        display_memory = true,
        log_interval = args.log_interval.log_interval,
    ];

    let thread_pool = get_thread_pool(args.num_threads.num_threads);

    log::info!(
        "Loading the transpose graph from {}",
        args.transpose.display()
    );
    let transpose = BvGraph::with_basename(&args.transpose)
        .endianness::<E>()
        .load()?;

    let preference: Option<Vec<f64>> = args
        .preference
        .as_ref()
        .map(|path| args.preference_fmt.load(path))
        .transpose()?;

    // PageRank panics on invalid preference vectors, which are reported
    // here as errors
    if let Some(pref) = &preference {
        let num_nodes = transpose.num_nodes();
        ensure!(
            pref.len() == num_nodes,
            "The preference vector has length {} but the graph has {num_nodes} nodes",
            pref.len()
        );
        if let Some(i) = pref.iter().position(|x| x.is_nan() || *x < 0.0) {
            bail!(
                "The preference vector has a negative or NaN entry at index {i}: {}",
                pref[i]
            );
        }
        let sum: f64 = pref.iter().sum();
        ensure!(
            (sum - 1.0).abs() < 1E-6,
            "The preference vector is not stochastic (sum = {sum})"
        );
    }

    // Build stopping predicate
    let mut predicate: predicates::BoxPredicate<PredParams> =
        L1Norm::try_from(args.threshold)?.boxed();
    if let Some(max_iter) = args.max_iter {
        predicate = predicate.or(MaxIter::from(max_iter)).boxed();
    }

    // Configures and runs PageRank
    macro_rules! configure_and_run {
        ($pr:expr) => {{
            let mut pr = $pr;
            pr.alpha(args.alpha)
                .mode(args.mode.into())
                .granularity(args.granularity.into_granularity());
            run_and_store(&mut pr, predicate, &mut pl, &thread_pool, &args)
        }};
    }

    match &preference {
        Some(pref) => configure_and_run!(PageRank::new(&transpose).preference(pref.as_slice())),
        None => configure_and_run!(PageRank::new(&transpose)),
    }
}
