/*
 * SPDX-FileCopyrightText: 2026 Sebastiano Vigna
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

//! Tests for a [`BatchCodec`] implemented outside the crate.
//!
//! Integration tests are compiled as a separate crate, so the codec of this
//! file can use only the public interface of the crate.

#![cfg(not(miri))]

use anyhow::{Context, Result};
use dsi_bitstream::prelude::*;
use rayon::prelude::*;
use std::convert::Infallible;
use std::fmt;
use webgraph::utils::{
    BatchCodec, BatchFile, BatchFileWriter, BatchIter, BatchStats, BitReader, MemoryUsage, NoMerge,
    ParSorter,
};

/// A codec writing unlabeled pairs with γ codes, without gaps.
#[derive(Clone, Copy, Debug, Default)]
struct PlainCodec;

/// The statistics of a batch encoded by [`PlainCodec`].
struct PlainStats(usize);

impl fmt::Display for PlainStats {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} pairs", self.0)
    }
}

impl BatchStats for PlainStats {
    fn total_triples(&self) -> usize {
        self.0
    }
}

/// An iterator on a batch encoded by [`PlainCodec`].
#[derive(Clone, Debug)]
struct PlainIter {
    stream: BitReader<BE>,
    remaining: usize,
}

impl PlainIter {
    fn new(batches: &BatchFile, pos: u64) -> Result<Self> {
        let mut stream = batches.read_at::<BE>(pos)?;
        let remaining = stream.read_delta().context("Could not read length")? as usize;
        Ok(Self { stream, remaining })
    }
}

impl Iterator for PlainIter {
    type Item = ((usize, usize), ());

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }
        self.remaining -= 1;
        let src = self.stream.read_gamma().expect("Could not read source") as usize;
        let dst = self.stream.read_gamma().expect("Could not read target") as usize;
        Some(((src, dst), ()))
    }
}

impl BatchIter for PlainIter {
    fn decode_at(&self, batches: &BatchFile, pos: u64) -> Result<Self> {
        Self::new(batches, pos)
    }
}

impl BatchCodec for PlainCodec {
    type Label = ();
    type State = ();
    type Policy = NoMerge;
    type DecodedBatch = PlainIter;
    type EncodedBatchStats = PlainStats;

    fn merge_policy(&self) -> NoMerge {
        NoMerge
    }

    fn encode_sorted_batch(
        &self,
        file: &mut BatchFileWriter,
        batch: &[((usize, usize), ())],
    ) -> Result<(u64, usize, PlainStats)> {
        let (mut stream, pos) = file.append::<BE>()?;
        let mut bits = stream.write_delta(batch.len() as u64)?;
        for &((src, dst), ()) in batch {
            bits += stream.write_gamma(src as u64)?;
            bits += stream.write_gamma(dst as u64)?;
        }
        stream.flush()?;
        Ok((pos, bits, PlainStats(batch.len())))
    }

    fn decode_batch(&self, batches: &BatchFile, pos: u64) -> Result<PlainIter> {
        PlainIter::new(batches, pos)
    }
}

/// Checks that the parallel sorter works with a codec implemented outside the
/// crate, with runs made of several pieces and several partitions.
#[test]
fn test_external_batch_codec() -> Result<()> {
    const NUM_NODES: usize = 1000;
    const NUM_PAIRS: usize = 50_000;
    const NUM_PARTITIONS: usize = 4;
    let pairs: Vec<(usize, usize)> = (0..NUM_PAIRS)
        // Reduced first, so that the products fit in a 32-bit usize
        .map(|i| i % NUM_NODES)
        .map(|i| ((i * 7919) % NUM_NODES, (i * 104_729 + 17) % NUM_NODES))
        .collect();
    let mut expected = pairs.clone();
    expected.sort_unstable();

    let pool = rayon::ThreadPoolBuilder::new().num_threads(2).build()?;
    let sorted = pool.install(|| {
        ParSorter::new(NUM_NODES)
            .num_partitions(NUM_PARTITIONS)
            .memory_usage(MemoryUsage::BatchSize(20_000))
            .par_sort_pairs(
                PlainCodec,
                pairs
                    .par_iter()
                    .map(|&pair| Ok::<_, Infallible>((pair, ()))),
                &mut dsi_progress_logger::no_logs![],
            )
    })?;

    let (boundaries, iters) = sorted.into_parts();
    assert_eq!(boundaries.len(), NUM_PARTITIONS + 1);
    let mut found = vec![];
    for (i, iter) in iters.into_iter().enumerate() {
        for ((src, dst), ()) in iter {
            assert!(
                (boundaries[i]..boundaries[i + 1]).contains(&src),
                "source {src} out of partition {i}"
            );
            found.push((src, dst));
        }
    }
    assert_eq!(found, expected);
    Ok(())
}
