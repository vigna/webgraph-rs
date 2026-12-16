/*
 * SPDX-FileCopyrightText: 2026 Sebastiano Vigna
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

//! [`StoreLabelsConf`] implementations for bitstream-based label
//! compression.
//!
//! Compression of labeled graphs or pairs via [`par_comp_labeled`] requires
//! providing a [`StoreLabelsConf`] that can create [`StoreLabels`] instances.
//! This module provides a concrete implementation
//! [`BitStreamStoreLabelsConf`] of [`StoreLabelsConf`] that stores
//! labels in a bitstream format, with support for both uncompressed and
//! [`Zstd`]-compressed part files. The format can be loaded using
//! [`BitStreamLabelingSeq`]/[`BitStreamLabeling`].
//!
//! Sequential compression writes labels directly to the final output files,
//! so it can only use configurations with uncompressed part files (see
//! [`SeqStoreLabelsConf`]).
//!
//! [`par_comp_labeled`]: crate::graphs::bvgraph::BvCompConf::par_comp_labeled
//! [`Zstd`]: zstd

use crate::prelude::*;
use anyhow::{Context, Result};
use dsi_bitstream::prelude::*;
use sealed::sealed;
use std::fs::File;
use std::io::{BufWriter, Read, Write};
use std::marker::PhantomData;
use std::path::Path;

/// Compression mode for label part files.
#[doc(hidden)]
#[sealed]
pub trait PartComp: 'static {
    /// The writer of a part file.
    type Writer: Write;

    /// Creates a part file.
    fn create(path: &Path) -> Result<Self::Writer>;

    /// Appends to a bit stream the first `bits` bits of the content of a part
    /// file, and then deletes the file.
    fn append_part<E: Endianness, W: BitWrite<E>>(
        writer: &mut W,
        path: &Path,
        bits: u64,
    ) -> Result<()>;
}

/// Label part files are written uncompressed.
pub struct Uncompressed;

#[sealed]
impl PartComp for Uncompressed {
    type Writer = File;

    fn create(path: &Path) -> Result<File> {
        File::create(path).with_context(|| format!("Could not create {}", path.display()))
    }

    fn append_part<E: Endianness, W: BitWrite<E>>(
        writer: &mut W,
        path: &Path,
        bits: u64,
    ) -> Result<()> {
        append_part(writer, path, bits)
    }
}

/// Label part files are zstd-compressed.
///
/// Since the final output files are always uncompressed, configurations
/// using this compression mode do not implement [`SeqStoreLabelsConf`], and
/// can be used only for parallel compression.
pub struct Zstd;

#[sealed]
impl PartComp for Zstd {
    type Writer = ZstdPartWriter;

    fn create(path: &Path) -> Result<ZstdPartWriter> {
        let file =
            File::create(path).with_context(|| format!("Could not create {}", path.display()))?;
        Ok(ZstdPartWriter(zstd::Encoder::new(BufWriter::new(file), 0)?))
    }

    fn append_part<E: Endianness, W: BitWrite<E>>(
        writer: &mut W,
        path: &Path,
        bits: u64,
    ) -> Result<()> {
        let file =
            File::open(path).with_context(|| format!("Could not open {}", path.display()))?;
        let mut decoder = zstd::Decoder::new(file)?;
        let mut buffer = vec![0_usize; 1 << 13];
        let mut left = bits;
        while left > 0 {
            let num_words = left.div_ceil(usize::BITS as u64).min(buffer.len() as u64) as usize;
            let words = &mut buffer[..num_words];
            // SAFETY: every bit pattern is valid for both u8 and usize
            let (_, bytes, _) = unsafe { words.align_to_mut::<u8>() };
            decoder
                .read_exact(bytes)
                .with_context(|| format!("Could not read {}", path.display()))?;
            let num_bits = left.min(num_words as u64 * usize::BITS as u64);
            append_words(writer, words, num_bits)
                .with_context(|| format!("Could not copy the labels of {}", path.display()))?;
            left -= num_bits;
        }
        std::fs::remove_file(path).with_context(|| format!("Could not remove {}", path.display()))
    }
}

/// The writer of a [`Zstd`]-compressed label part file.
///
/// Flushing finishes the zstd frame, and then flushes the file: the
/// [`flush`] of a [`BitStreamStoreLabels`] completes a part, and any later
/// write fails.
///
/// [`flush`]: StoreLabels::flush
pub struct ZstdPartWriter(zstd::Encoder<'static, BufWriter<File>>);

impl Write for ZstdPartWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.write(buf)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.0.do_finish()?;
        // The encoder is finished, so this only flushes the file
        self.0.flush()
    }
}

/// Configures and spawns [`BitStreamStoreLabels`] instances.
///
/// # Examples
///
/// ```rust
/// # use webgraph::labels::bitstream::store::BitStreamStoreLabelsConf;
/// # use webgraph::traits::bit_serde::FixedWidth;
/// # use dsi_bitstream::prelude::BE;
/// // Uncompressed (default)
/// let config = BitStreamStoreLabelsConf::<BE, _>::new(FixedWidth::<u32>::new());
///
/// // Zstd-compressed temp files
/// let config = BitStreamStoreLabelsConf::<BE, _>::new(FixedWidth::<u32>::new())
///     .zstd();
/// ```
pub struct BitStreamStoreLabelsConf<E: Endianness, S, C = Uncompressed> {
    serializer: S,
    _marker: PhantomData<(E, C)>,
}

impl<E: Endianness, S: Clone> BitStreamStoreLabelsConf<E, S, Uncompressed> {
    /// Creates a new configuration with the given serializer.
    ///
    /// If your labels are highly compressible, consider using [`zstd`].
    ///
    /// [`zstd`]: Self::zstd
    pub fn new(serializer: S) -> Self {
        Self {
            serializer,
            _marker: PhantomData,
        }
    }

    /// Enables [`Zstd`] compression for label part files.
    ///
    /// The resulting configuration can be used only for parallel
    /// compression, as sequential compression writes labels directly to the
    /// final output files, which are always uncompressed (see
    /// [`SeqStoreLabelsConf`]).
    ///
    /// [`Zstd`]: zstd
    pub fn zstd(self) -> BitStreamStoreLabelsConf<E, S, Zstd> {
        BitStreamStoreLabelsConf {
            serializer: self.serializer,
            _marker: PhantomData,
        }
    }
}

// --- Concatenation ---

/// Concatenates the part files written by the [`BitStreamStoreLabels`]
/// instances of a [`BitStreamStoreLabelsConf`] into the final output files.
///
/// Instances are returned by [`StoreLabelsConf::init_concat`].
pub struct BitStreamConcatLabels<E: Endianness, C> {
    labels_writer: BufBitWriter<E, WordAdapter<usize, BufWriter<File>>>,
    offsets_writer: OffsetsWriter<File>,
    _marker: PhantomData<C>,
}

impl<E: Endianness, C: PartComp> ConcatLabels for BitStreamConcatLabels<E, C>
where
    BufBitWriter<E, WordAdapter<usize, BufWriter<File>>>: BitWrite<E>,
{
    fn concat_part(
        &mut self,
        part_labels_path: &Path,
        labels_written_bits: u64,
        part_offsets_path: &Path,
        offsets_written_bits: u64,
    ) -> Result<()> {
        C::append_part(
            &mut self.labels_writer,
            part_labels_path,
            labels_written_bits,
        )?;
        self.offsets_writer
            .append_part(part_offsets_path, offsets_written_bits)
    }

    fn flush(mut self) -> Result<()> {
        BitWrite::<E>::flush(&mut self.labels_writer)?;
        self.offsets_writer.flush()
    }
}

impl<E, S, C> StoreLabelsConf for BitStreamStoreLabelsConf<E, S, C>
where
    E: Endianness,
    C: PartComp,
    S: Clone
        + BitSerializer<
            E,
            BufBitWriter<E, WordAdapter<usize, BufWriter<C::Writer>>>,
            Error: Into<anyhow::Error>,
        >,
    BufBitWriter<E, WordAdapter<usize, BufWriter<C::Writer>>>: BitWrite<E>,
    BufBitWriter<E, WordAdapter<usize, BufWriter<File>>>: BitWrite<E>,
{
    type StoreLabels = BitStreamStoreLabels<E, S, C::Writer>;
    type ConcatLabels = BitStreamConcatLabels<E, C>;

    fn new_storage(&self, labels_path: &Path, offsets_path: &Path) -> Result<Self::StoreLabels> {
        Ok(BitStreamStoreLabels::from_writer(
            self.serializer.clone(),
            C::create(labels_path)?,
            OffsetsWriter::from_path(offsets_path, false)?,
        ))
    }

    fn init_concat(&self, labels_path: &Path, offsets_path: &Path) -> Result<Self::ConcatLabels> {
        Ok(BitStreamConcatLabels {
            labels_writer: buf_bit_writer::from_path::<E, usize>(labels_path)
                .with_context(|| format!("Could not create {}", labels_path.display()))?,
            offsets_writer: OffsetsWriter::from_path(offsets_path, true)?,
            _marker: PhantomData,
        })
    }

    fn label_serializer_name(&self) -> String {
        self.serializer.name()
    }
}

// With uncompressed part files, new_storage writes the final format.
impl<E: Endianness, S> SeqStoreLabelsConf for BitStreamStoreLabelsConf<E, S, Uncompressed> where
    Self: StoreLabelsConf
{
}

/// Compresses arc labels into a bitstream with a companion
/// delta-encoded offsets file.
///
/// The label file contains only serialized label values. The number of labels
/// per node equals the graph's outdegree.
///
/// The offsets file stores γ-coded deltas of bit positions, one per
/// node, using the same [`OffsetsWriter`] as graph offsets. Together
/// with the initial zero written by [`init`], this gives _n_ + 1
/// cumulative offsets for _n_ nodes — exactly the format that
/// [`BitStreamLabeling`] expects.
///
/// The type parameter `W` controls the underlying writer for the label
/// bitstream (e.g., [`File`] for uncompressed, or [`ZstdPartWriter`] for
/// compressed temp files). The offsets writer is always file-backed.
///
/// [`init`]: StoreLabels::init
pub struct BitStreamStoreLabels<E: Endianness, S, W: Write> {
    serializer: S,
    bitstream: BufBitWriter<E, WordAdapter<usize, BufWriter<W>>>,
    offsets_writer: OffsetsWriter<File>,
    bits_for_curr_node: u64,
    total_label_bits: u64,
    total_offsets_bits: u64,
    started: bool,
}

impl<E: Endianness, S, W: Write> BitStreamStoreLabels<E, S, W> {
    /// Creates a new label compressor from an existing writer and
    /// offsets writer.
    pub fn from_writer(serializer: S, writer: W, offsets_writer: OffsetsWriter<File>) -> Self {
        let bitstream = BufBitWriter::new(WordAdapter::new(BufWriter::new(writer)));
        Self {
            serializer,
            bitstream,
            offsets_writer,
            bits_for_curr_node: 0,
            total_label_bits: 0,
            total_offsets_bits: 0,
            started: false,
        }
    }
}

impl<E: Endianness, S, W: Write> StoreLabels for BitStreamStoreLabels<E, S, W>
where
    BufBitWriter<E, WordAdapter<usize, BufWriter<W>>>: BitWrite<E>,
    S: BitSerializer<
            E,
            BufBitWriter<E, WordAdapter<usize, BufWriter<W>>>,
            Error: Into<anyhow::Error>,
        >,
{
    type Label = S::SerType;

    fn init(&mut self) -> Result<()> {
        self.total_offsets_bits += self.offsets_writer.push(0)? as u64;
        Ok(())
    }

    fn push_node(&mut self) -> Result<()> {
        if self.started {
            self.total_offsets_bits += self.offsets_writer.push(self.bits_for_curr_node)? as u64;
        }
        self.started = true;
        self.bits_for_curr_node = 0;
        Ok(())
    }

    fn push_label(&mut self, label: &Self::Label) -> Result<()> {
        let bits = self
            .serializer
            .serialize(label, &mut self.bitstream)
            .map_err(Into::<anyhow::Error>::into)?;
        self.bits_for_curr_node += bits as u64;
        self.total_label_bits += bits as u64;
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        if self.started {
            self.total_offsets_bits += self.offsets_writer.push(self.bits_for_curr_node)? as u64;
        }
        self.bitstream.flush()?;
        self.offsets_writer.flush()?;
        Ok(())
    }

    fn label_written_bits(&self) -> u64 {
        self.total_label_bits
    }

    fn offsets_written_bits(&self) -> u64 {
        self.total_offsets_bits
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Checks that zstd-compressed parts shorter and longer than the
    /// decompression buffer are appended exactly.
    fn check_zstd_append<E: Endianness>() -> Result<()>
    where
        BufBitWriter<E, WordAdapter<usize, BufWriter<ZstdPartWriter>>>: BitWrite<E>,
        for<'a> BufBitWriter<E, MemWordWriterVec<u64, &'a mut Vec<u64>>>: BitWrite<E>,
        for<'a> BufBitReader<E, MemWordReader<u64, &'a [u64]>>: BitRead<E>,
    {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("part");
        // With 32-bit values, 1 << 14 values fill a buffer of 1 << 13 words
        for n in [0, 1, (1 << 14) - 1, 1 << 14, (1 << 14) + 1, 50_000] {
            let mut part =
                BufBitWriter::<E, _>::new(WordAdapter::new(BufWriter::new(Zstd::create(&path)?)));
            for i in 0..n {
                part.write_bits(i * 37, 32)?;
            }
            BitWrite::<E>::flush(&mut part)?;
            drop(part);

            let mut data = Vec::<u64>::new();
            let mut writer = BufBitWriter::<E, _>::new(MemWordWriterVec::new(&mut data));
            writer.write_bits(5, 3)?;
            Zstd::append_part::<E, _>(&mut writer, &path, n * 32)?;
            writer.write_bits(6, 3)?;
            BitWrite::<E>::flush(&mut writer)?;
            drop(writer);
            assert!(!path.exists());

            let mut reader = BufBitReader::<E, _>::new(MemWordReader::new(data.as_slice()));
            assert_eq!(reader.read_bits(3)?, 5);
            for i in 0..n {
                assert_eq!(reader.read_bits(32)?, i * 37);
            }
            assert_eq!(reader.read_bits(3)?, 6);
        }
        Ok(())
    }

    #[test]
    #[cfg_attr(miri, ignore)]
    fn test_zstd_append() -> Result<()> {
        check_zstd_append::<BE>()?;
        check_zstd_append::<LE>()
    }
}
