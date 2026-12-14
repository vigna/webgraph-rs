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
use std::io::{BufReader, BufWriter};
use std::marker::PhantomData;
use std::path::Path;

/// Compression mode for label part files.
#[doc(hidden)]
#[sealed]
pub trait PartComp: 'static {}

/// Label part files are written uncompressed.
pub struct Uncompressed;
#[sealed]
impl PartComp for Uncompressed {}

/// Label part files are zstd-compressed.
///
/// Since the final output files are always uncompressed, configurations
/// using this compression mode do not implement [`SeqStoreLabelsConf`], and
/// can be used only for parallel compression.
pub struct Zstd;
#[sealed]
impl PartComp for Zstd {}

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
pub struct BitStreamStoreLabelsConf<E: Endianness, S, C: PartComp = Uncompressed> {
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
pub struct BitStreamConcatLabels<E: Endianness, C: PartComp> {
    labels_writer: BufBitWriter<E, WordAdapter<usize, BufWriter<File>>>,
    offsets_writer: BufBitWriter<BigEndian, WordAdapter<usize, BufWriter<File>>>,
    _marker: PhantomData<C>,
}

impl<E: Endianness, C: PartComp> BitStreamConcatLabels<E, C>
where
    BufBitWriter<E, WordAdapter<usize, BufWriter<File>>>: BitWrite<E>,
{
    fn new(labels_path: &Path, offsets_path: &Path) -> Result<Self> {
        let labels_writer = buf_bit_writer::from_path::<E, usize>(labels_path)
            .with_context(|| format!("Could not create {}", labels_path.display()))?;
        let mut offsets_writer = buf_bit_writer::from_path::<BE, usize>(offsets_path)
            .with_context(|| format!("Could not create {}", offsets_path.display()))?;
        offsets_writer.write_gamma(0)?;
        Ok(Self {
            labels_writer,
            offsets_writer,
            _marker: PhantomData,
        })
    }

    fn concat_offsets_part(
        &mut self,
        part_offsets_path: &Path,
        offsets_written_bits: u64,
    ) -> Result<()> {
        append_bit_file(
            &mut self.offsets_writer,
            part_offsets_path,
            offsets_written_bits,
        )?;
        std::fs::remove_file(part_offsets_path)
            .with_context(|| format!("Could not remove {}", part_offsets_path.display()))?;
        Ok(())
    }

    fn flush_inner(mut self) -> Result<()> {
        BitWrite::<E>::flush(&mut self.labels_writer)?;
        self.offsets_writer.flush()?;
        Ok(())
    }
}

impl<E: Endianness> ConcatLabels for BitStreamConcatLabels<E, Uncompressed>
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
        append_bit_file(
            &mut self.labels_writer,
            part_labels_path,
            labels_written_bits,
        )?;
        std::fs::remove_file(part_labels_path)
            .with_context(|| format!("Could not remove {}", part_labels_path.display()))?;
        self.concat_offsets_part(part_offsets_path, offsets_written_bits)
    }

    fn flush(self) -> Result<()> {
        self.flush_inner()
    }
}

impl<E: Endianness> ConcatLabels for BitStreamConcatLabels<E, Zstd>
where
    BufBitWriter<E, WordAdapter<usize, BufWriter<File>>>: BitWrite<E>,
    BufBitReader<E, WordAdapter<u32, BufReader<zstd::Decoder<'static, BufReader<File>>>>>:
        BitRead<E>,
{
    fn concat_part(
        &mut self,
        part_labels_path: &Path,
        labels_written_bits: u64,
        part_offsets_path: &Path,
        offsets_written_bits: u64,
    ) -> Result<()> {
        let file = File::open(part_labels_path)
            .with_context(|| format!("Could not open {}", part_labels_path.display()))?;
        // The decoder is buffered, as the reader asks for one word at a time
        let decoder = BufReader::new(zstd::Decoder::new(file)?);
        let mut reader = BufBitReader::<E, _>::new(WordAdapter::<u32, _>::new(decoder));
        reader
            .copy_to(&mut self.labels_writer, labels_written_bits)
            .with_context(|| {
                format!(
                    "Could not copy the labels of {}",
                    part_labels_path.display()
                )
            })?;
        std::fs::remove_file(part_labels_path)
            .with_context(|| format!("Could not remove {}", part_labels_path.display()))?;
        self.concat_offsets_part(part_offsets_path, offsets_written_bits)
    }

    fn flush(self) -> Result<()> {
        self.flush_inner()
    }
}

// --- Uncompressed StoreLabelsConf impl ---

impl<E, S> StoreLabelsConf for BitStreamStoreLabelsConf<E, S, Uncompressed>
where
    E: Endianness,
    S: Clone,
    BufBitWriter<E, WordAdapter<usize, BufWriter<File>>>: BitWrite<E>,
    S: BitSerializer<
            E,
            BufBitWriter<E, WordAdapter<usize, BufWriter<File>>>,
            Error: Into<anyhow::Error>,
        >,
{
    type StoreLabels = BitStreamStoreLabels<E, S, File>;
    type ConcatLabels = BitStreamConcatLabels<E, Uncompressed>;

    fn new_storage(&self, labels_path: &Path, offsets_path: &Path) -> Result<Self::StoreLabels> {
        BitStreamStoreLabels::new(self.serializer.clone(), labels_path, offsets_path)
    }

    fn init_concat(&self, labels_path: &Path, offsets_path: &Path) -> Result<Self::ConcatLabels> {
        BitStreamConcatLabels::new(labels_path, offsets_path)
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

// --- Zstd StoreLabelsConf impl ---

/// The writer of a [`Zstd`]-compressed label part file.
///
/// Flushing finishes the zstd frame, and then flushes the file: the
/// [`flush`] of a [`BitStreamStoreLabels`] completes a part, and any later
/// write fails.
///
/// [`flush`]: StoreLabels::flush
pub struct ZstdPartWriter(zstd::Encoder<'static, BufWriter<File>>);

impl std::io::Write for ZstdPartWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.write(buf)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.0.do_finish()?;
        // The encoder is finished, so this only flushes the file
        self.0.flush()
    }
}

impl<E, S> StoreLabelsConf for BitStreamStoreLabelsConf<E, S, Zstd>
where
    E: Endianness,
    S: Clone,
    BufBitWriter<E, WordAdapter<usize, BufWriter<ZstdPartWriter>>>: BitWrite<E>,
    S: BitSerializer<
            E,
            BufBitWriter<E, WordAdapter<usize, BufWriter<ZstdPartWriter>>>,
            Error: Into<anyhow::Error>,
        >,
    BufBitWriter<E, WordAdapter<usize, BufWriter<File>>>: BitWrite<E>,
    BufBitReader<E, WordAdapter<u32, BufReader<zstd::Decoder<'static, BufReader<File>>>>>:
        BitRead<E>,
{
    type StoreLabels = BitStreamStoreLabels<E, S, ZstdPartWriter>;
    type ConcatLabels = BitStreamConcatLabels<E, Zstd>;

    fn new_storage(&self, labels_path: &Path, offsets_path: &Path) -> Result<Self::StoreLabels> {
        let file = File::create(labels_path)
            .with_context(|| format!("Could not create {}", labels_path.display()))?;
        let encoder = zstd::Encoder::new(BufWriter::new(file), 0)?;
        let offsets_writer = OffsetsWriter::from_path(offsets_path, false)?;
        Ok(BitStreamStoreLabels::from_writer(
            self.serializer.clone(),
            ZstdPartWriter(encoder),
            offsets_writer,
        ))
    }

    fn init_concat(&self, labels_path: &Path, offsets_path: &Path) -> Result<Self::ConcatLabels> {
        BitStreamConcatLabels::new(labels_path, offsets_path)
    }

    fn label_serializer_name(&self) -> String {
        self.serializer.name()
    }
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
pub struct BitStreamStoreLabels<E: Endianness, S, W: std::io::Write> {
    serializer: S,
    bitstream: BufBitWriter<E, WordAdapter<usize, BufWriter<W>>>,
    offsets_writer: OffsetsWriter<File>,
    bits_for_curr_node: u64,
    total_label_bits: u64,
    total_offsets_bits: u64,
    started: bool,
}

impl<E: Endianness, S> BitStreamStoreLabels<E, S, File> {
    /// Creates a new label compressor writing to the given paths.
    ///
    /// The `labels_path` receives the serialized label bitstream,
    /// and `offsets_path` receives the γ-coded delta offsets.
    pub fn new(
        serializer: S,
        labels_path: impl AsRef<Path>,
        offsets_path: impl AsRef<Path>,
    ) -> Result<Self> {
        let labels_path = labels_path.as_ref();
        let file = File::create(labels_path)
            .with_context(|| format!("Could not create label file {}", labels_path.display()))?;
        Ok(Self::from_writer(
            serializer,
            file,
            OffsetsWriter::from_path(offsets_path, false)?,
        ))
    }
}

impl<E: Endianness, S, W: std::io::Write> BitStreamStoreLabels<E, S, W> {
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

impl<E: Endianness, S, W: std::io::Write> StoreLabels for BitStreamStoreLabels<E, S, W>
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
