/*
 * SPDX-FileCopyrightText: 2026 Sebastiano Vigna
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

//! Copying of bit streams stored in files.

use std::path::Path;

use anyhow::{Context, Result, ensure};
use dsi_bitstream::prelude::*;

const WORD_BITS: usize = usize::BITS as usize;

/// Appends to a bit stream the first `bits` bits of a file written by a
/// [`BufBitWriter`] with words of type `usize`.
///
/// The file is memory-mapped and copied a `usize` at a time with
/// [`BitWrite::write_bits`], so the cost of the copy is that of shifting each
/// word into the destination.
fn append_bit_file<E: Endianness, W: BitWrite<E>>(
    writer: &mut W,
    path: &Path,
    bits: u64,
) -> Result<()> {
    if bits == 0 {
        return Ok(());
    }
    #[cfg(not(miri))]
    let mmap = super::MmapHelper::<usize>::mmap(path, mmap_rs::MmapFlags::SEQUENTIAL)
        .with_context(|| format!("Could not map {}", path.display()))?;
    // Miri supports only anonymous memory mappings
    #[cfg(miri)]
    let mmap = std::fs::read(path)
        .with_context(|| format!("Could not read {}", path.display()))?
        .chunks_exact(size_of::<usize>())
        .map(|bytes| usize::from_ne_bytes(bytes.try_into().unwrap()))
        .collect::<Vec<_>>();
    let words: &[usize] = mmap.as_ref();
    ensure!(
        bits.div_ceil(WORD_BITS as u64) <= words.len() as u64,
        "{} contains {} bits, not {}",
        path.display(),
        words.len() as u64 * WORD_BITS as u64,
        bits
    );
    append_words(writer, words, bits)
        .with_context(|| format!("Could not copy the bits of {}", path.display()))
}

/// Appends to a bit stream the first `bits` bits of a slice of words written
/// by a [`BufBitWriter`].
///
/// # Panics
///
/// Panics if the slice contains fewer than `bits` bits.
pub(crate) fn append_words<E: Endianness, W: BitWrite<E>>(
    writer: &mut W,
    words: &[usize],
    bits: u64,
) -> core::result::Result<(), W::Error> {
    let full = (bits / WORD_BITS as u64) as usize;
    let rem = (bits % WORD_BITS as u64) as usize;
    // The stream bit by bit, as a value for write_bits: the first bit is the
    // highest bit of a big-endian word and the lowest of a little-endian one
    let value = |word: usize| {
        if E::IS_BIG {
            usize::from_be(word)
        } else {
            usize::from_le(word)
        }
    };
    for &word in &words[..full] {
        writer.write_bits(value(word) as u64, WORD_BITS)?;
    }
    if rem != 0 {
        let last = value(words[full]);
        let last = if E::IS_BIG {
            last >> (WORD_BITS - rem)
        } else {
            last & (usize::MAX >> (WORD_BITS - rem))
        };
        writer.write_bits(last as u64, rem)?;
    }
    Ok(())
}

/// Appends to a bit stream the first `bits` bits of a temporary file using
/// [`append_bit_file`], and then deletes the file.
pub(crate) fn append_part<E: Endianness, W: BitWrite<E>>(
    writer: &mut W,
    path: &Path,
    bits: u64,
) -> Result<()> {
    log::debug!("Appending {bits} bits from {}", path.display());
    append_bit_file(writer, path, bits)?;
    std::fs::remove_file(path).with_context(|| format!("Could not remove {}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::{RngExt, SeedableRng, rngs::SmallRng};

    /// Writes `n` random bits, in chunks of random length, returning the
    /// chunks as (value, length) pairs.
    fn write_random<E: Endianness, W: BitWrite<E>>(
        writer: &mut W,
        mut n: u64,
        rng: &mut SmallRng,
    ) -> Result<Vec<(u64, usize)>>
    where
        W::Error: Send + Sync + 'static,
    {
        let mut chunks = vec![];
        while n > 0 {
            let len = rng.random_range(1..=64.min(n as usize));
            let value = if len == 64 {
                rng.random::<u64>()
            } else {
                rng.random::<u64>() & ((1 << len) - 1)
            };
            writer.write_bits(value, len)?;
            chunks.push((value, len));
            n -= len as u64;
        }
        Ok(chunks)
    }

    fn check_append<E: Endianness>(prefix: u64, part: u64, rng: &mut SmallRng) -> Result<()>
    where
        BufBitWriter<E, WordAdapter<usize, std::io::BufWriter<std::fs::File>>>: BitWrite<E>,
        for<'a> BufBitWriter<E, MemWordWriterVec<u64, &'a mut Vec<u64>>>: BitWrite<E>,
        for<'a> BufBitReader<E, MemWordReader<u64, &'a [u64]>>: BitRead<E>,
    {
        // The part, written as the compressors write their parts
        let dir = tempfile::tempdir()?;
        let part_path = dir.path().join("part");
        let mut part_writer = buf_bit_writer::from_path::<E, usize>(&part_path)?;
        let part_chunks = write_random::<E, _>(&mut part_writer, part, rng)?;
        BitWrite::<E>::flush(&mut part_writer)?;
        drop(part_writer);

        let mut data = Vec::<u64>::new();
        let mut writer = BufBitWriter::<E, _>::new(MemWordWriterVec::new(&mut data));
        let prefix_chunks = write_random::<E, _>(&mut writer, prefix, rng)?;
        append_bit_file::<E, _>(&mut writer, &part_path, part)?;
        let suffix_chunks = write_random::<E, _>(&mut writer, 67, rng)?;
        BitWrite::<E>::flush(&mut writer)?;
        drop(writer);

        let mut reader = BufBitReader::<E, _>::new(MemWordReader::new(data.as_slice()));
        for (what, chunks) in [
            ("prefix", &prefix_chunks),
            ("part", &part_chunks),
            ("suffix", &suffix_chunks),
        ] {
            for (i, &(value, len)) in chunks.iter().enumerate() {
                assert_eq!(
                    reader.read_bits(len)?,
                    value,
                    "{} bits of prefix, {} bits of part: chunk {} of the {} differs",
                    prefix,
                    part,
                    i,
                    what
                );
            }
        }
        Ok(())
    }

    /// Checks that the bits of a file are appended exactly, whatever the
    /// position of the destination within its word and whatever the length of
    /// the part, for both endiannesses.
    #[test]
    #[cfg_attr(miri, ignore)]
    fn test_append_bit_file() -> Result<()> {
        let mut rng = SmallRng::seed_from_u64(0);
        for prefix in [0, 1, 31, 32, 33, 63, 64, 65, 127, 128, 200] {
            for part in [0, 1, 7, 31, 32, 33, 63, 64, 65, 127, 128, 129, 1000, 54321] {
                check_append::<BE>(prefix, part, &mut rng)?;
                check_append::<LE>(prefix, part, &mut rng)?;
            }
        }
        Ok(())
    }
}
