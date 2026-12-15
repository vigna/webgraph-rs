/*
 * SPDX-FileCopyrightText: 2023-2026 Inria
 * SPDX-FileCopyrightText: 2023 Sebastiano Vigna
 * SPDX-FileCopyrightText: 2023 Tommaso Fontana
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

use crate::GranularityArgs;
use crate::IntSliceFormat;
use crate::NumThreadsArg;
use crate::create_parent_dir;
use crate::get_thread_pool;
use anyhow::{Context, Result, bail, ensure};
use clap::Parser;
use dsi_bitstream::dispatch::factory::CodesReaderFactoryHelper;
use dsi_bitstream::prelude::*;
use epserde::prelude::*;
use webgraph::prelude::*;
use webgraph_algo::llp::Decoding;
use webgraph_algo::llp::preds::{MaxUpdates, MinAvgImprov, MinGain, MinModified, PercModified};
use webgraph_algo::{combine_labels, labels_to_ranks};

use predicates::prelude::*;
use std::path::PathBuf;
use tempfile::tempdir;

/// Parses a fraction, that is, a number in [0 . . 1].
fn fraction_parser(arg: &str) -> Result<f64> {
    let fraction = arg.parse::<f64>()?;
    ensure!(
        (0.0..=1.0).contains(&fraction),
        "{arg} is not a fraction in [0 . . 1]"
    );
    Ok(fraction)
}

#[derive(Parser, Debug)]
#[command(name = "llp", about = "Computes a permutation of a graph using Layered Label Propagation.", long_about = None, next_line_help = true)]
pub struct CliArgs {
    /// The basename of the graph.​
    pub basename: PathBuf,

    /// Output filename for the LLP permutation. If not provided, only labels
    /// are computed without combining them into a permutation. In that case,
    /// --work-dir should be set to preserve the labels.​
    pub perm: Option<PathBuf>,

    /// The folder where the LLP labels are stored as ε-serde files
    /// (labels_*.bin plus a labels_*.gap objective value per gamma); it is
    /// created if it does not exist. If not specified, a temporary directory is
    /// used and deleted at the end; the parent folder for temporary directories
    /// can be set with the TMPDIR environment variable. A work directory serves
    /// to save the labels and to resume the computation of gammas, whose
    /// computation on large graphs might take days. To resume computation,
    /// compute the remaining gammas without passing "perm", and then run
    /// "llp-combine" to combine all labels in the folder into a final
    /// permutation. Files are named by gamma, so a run overwrites only the
    /// labels of previous runs for the same gammas. As all labels in the folder
    /// are combined, use a different folder for each graph.​
    #[arg(short, long)]
    pub work_dir: Option<PathBuf>,

    #[arg(long, value_enum, default_value_t)]
    /// The format of the permutation file.​
    pub fmt: IntSliceFormat,

    #[arg(short, long, allow_hyphen_values = true, use_value_delimiter = true, value_delimiter = ',', default_values_t = vec!["-0".to_string(), "-1".to_string(), "-2".to_string(), "-3".to_string(), "-4".to_string(), "-5".to_string(), "-6".to_string(), "-7".to_string(), "-8".to_string(), "-9".to_string(), "-10".to_string()])]
    /// The ɣ's to use in LLP, separated by commas. The format is given by an
    /// integer numerator (if missing, assumed to be one), a dash, and then a
    /// power-of-two exponent for the denominator. For example, -2 is 1/4, and
    /// 0-0 is 0.​
    pub gammas: Vec<String>,

    #[clap(flatten)]
    pub num_threads: NumThreadsArg,

    #[arg(long)]
    /// Whether to use the identity instead of a random permutation
    pub no_perm: bool,

    #[arg(long, requires = "no_perm")]
    /// With --no-perm, decode the successors of each node by random access,
    /// instead of scanning sequentially the chunks of nodes in which enough
    /// nodes can change label.​
    pub random_access: bool,

    #[arg(long, requires = "no_perm", conflicts_with = "random_access", default_value_t = Decoding::DEFAULT_MIN_FRAC, value_parser = fraction_parser)]
    /// With --no-perm, scan sequentially a chunk of nodes only if at least
    /// this fraction of its nodes can change label; otherwise, decode the
    /// nodes that can change by random access.​
    pub seq_min_frac: f64,

    #[arg(short = 'u', long, default_value_t = 100)]
    /// Maximum number of updates for a given ɣ.​
    pub max_updates: usize,

    #[arg(short = 'M', long)]
    /// Stop updates when the number of modified nodes falls below the square
    /// root of the number of nodes.​
    pub modified: bool,

    #[arg(short = 'p', long)]
    /// Stop updates when the fraction of modified nodes falls below this
    /// percentage.​
    pub perc_modified: Option<f64>,

    #[arg(short = 'G', long, default_value_t = MinGain::DEFAULT_THRESHOLD)]
    /// The gain threshold used to stop the computation (0 to disable).​
    pub gain_threshold: f64,

    #[arg(short = 'i', long, allow_hyphen_values = true, default_value_t = MinAvgImprov::DEFAULT_THRESHOLD)]
    /// The threshold on the average (over the last ten updates) gain
    /// improvement used to stop the computation (-Inf to disable).​
    pub improv_threshold: f64,

    #[arg(short, long, default_value_t = 0)]
    /// The seed to use for the PRNG.​
    pub seed: u64,

    #[clap(flatten)]
    pub granularity: GranularityArgs,
}

/// Stores a permutation using the given format.
pub fn store_perm(
    data: &[usize],
    perm: impl AsRef<std::path::Path>,
    fmt: IntSliceFormat,
) -> Result<()> {
    fmt.store(perm, data, None)
}

pub fn main(args: CliArgs) -> Result<()> {
    if args.perm.is_none() && args.work_dir.is_none() {
        log::warn!(concat!(
            "If `perm` is not set the llp will just compute the labels and not produce the final permutation. ",
            "But you didn't set `work_dir` so the labels will be stored in a temp dir that will be deleted at the end of computation. ",
            "Either set `perm` if you want to compute the permutation, or `work_dir` if you want the labels and combine them later."
        ));
        return Ok(());
    }

    if let Some(perm) = &args.perm {
        create_parent_dir(perm)?;
    }

    dispatch_endianness!(&args.basename, |E| llp::<E>(args))
}

pub fn llp<E: Endianness + 'static + Send + Sync>(args: CliArgs) -> Result<()>
where
    MemoryFactory<E, MmapHelper<u32>>: CodesReaderFactoryHelper<E>,
    for<'a> LoadModeCodesReader<'a, E, LoadMmap>: BitSeek,
{
    let start = std::time::Instant::now();
    // due to ownership problems, we always create the temp dir, but only use it
    // if the user didn't provide a work_dir
    let temp_dir = tempdir()?;
    let work_dir = args.work_dir.as_deref().unwrap_or(temp_dir.path());
    log::info!("Using workdir: {}", work_dir.display());

    // Load the graph in THP memory
    log::info!(
        "Loading graph {} in THP memory...",
        args.basename.to_string_lossy()
    );
    let graph = BvGraph::with_basename(&args.basename)
        .mode::<LoadMmap>()
        .flags(MemoryFlags::TRANSPARENT_HUGE_PAGES | MemoryFlags::RANDOM_ACCESS)
        .endianness::<E>()
        .load()?;
    let num_nodes = graph.num_nodes();

    // Load degree cumulative function in THP memory
    log::info!("Loading DCF in THP memory...");
    let deg_cumul = unsafe {
        DCF::load_mmap(
            args.basename.with_extension(DEG_CUMUL_EXTENSION),
            Flags::TRANSPARENT_HUGE_PAGES | Flags::RANDOM_ACCESS,
        )
        .with_context(|| {
            format!(
                "Could not load degree cumulative function for basename {}",
                args.basename.display()
            )
        })
    }?;
    crate::check_dcf(deg_cumul.uncase(), num_nodes, graph.num_arcs())?;

    // parse the gamma format
    let mut gammas = vec![];
    for gamma in args.gammas {
        let t: Vec<_> = gamma.split('-').collect();
        if t.len() != 2 {
            bail!("Invalid gamma: {}", gamma);
        }
        gammas.push(
            if t[0].is_empty() {
                1.0
            } else {
                t[0].parse::<usize>()? as f64
            } * (0.5_f64).powf(t[1].parse::<usize>()? as f64),
        );
    }

    gammas.sort_by(|a, b| a.total_cmp(b));

    let mut predicate = MinGain::try_from(args.gain_threshold)?.boxed();
    predicate = predicate
        .or(MinAvgImprov::try_from(args.improv_threshold)?)
        .boxed();
    predicate = predicate.or(MaxUpdates::from(args.max_updates)).boxed();

    if args.modified {
        predicate = predicate.or(MinModified::default()).boxed();
    }

    if let Some(perc_modified) = args.perc_modified {
        predicate = predicate.or(PercModified::try_from(perc_modified)?).boxed();
    }

    let granularity = args.granularity.into_granularity();

    let func_perm_gen = |n: usize, s0: u64, s1: u64| {
        let funcperm = if args.no_perm {
            None
        } else {
            Some(funcperm::murmur(n as u64, s0, s1))
        };
        move |x| match funcperm {
            None => x,
            Some(funcperm) => funcperm.get(x),
        }
    };

    let decoding = if args.no_perm && !args.random_access {
        Decoding::Sequential {
            min_frac: args.seq_min_frac,
        }
    } else {
        Decoding::RandomAccess
    };
    log::info!("Decoding: {decoding:?}");

    let thread_pool = get_thread_pool(args.num_threads.num_threads);
    thread_pool.install(|| -> Result<()> {
        // compute the LLP
        webgraph_algo::llp::layered_label_propagation_labels_only(
            &graph,
            deg_cumul.uncase(),
            gammas,
            granularity,
            args.seed,
            predicate,
            func_perm_gen,
            decoding,
            work_dir,
        )
        .context("Could not compute LLP")?;

        log::info!("Elapsed: {}", start.elapsed().as_secs_f64());

        if let Some(perm_path) = args.perm {
            // An empty graph stores no label files, and its permutation is
            // empty.
            let rank_perm = if num_nodes == 0 {
                Vec::new().into_boxed_slice()
            } else {
                let labels = combine_labels(work_dir)?;
                log::info!("Combined labels...");
                labels_to_ranks(&labels)
            };
            log::info!("Saving permutation...");
            store_perm(&rank_perm, perm_path, args.fmt)?;
        }

        Ok(())
    })
}
