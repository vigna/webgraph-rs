/*
 * SPDX-FileCopyrightText: 2025 Tommaso Fontana
 * SPDX-FileCopyrightText: 2025 Sebastiano Vigna
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

//! Traits and implementations to encode and decode batches of sorted triples
//! to/from disk.
//!
//! The traits and implementations in this module are used to customize the
//! encoding of batches of sorted triples to/from disk. They are used by
//! [`ParSortPairs`], [`ParSortIters`], and the transform functions.
//!
//! Batches are appended to [open files], each of which can contain any number
//! of batches; a file is then [memory-mapped once] to decode its batches.
//!
//! They usually do not need to be accessed or modified by the end users, albeit
//! in some specific cases where performance or on-disk occupation is critical
//! they can be customized: a [`BatchCodec`] writes a batch to the bit stream
//! returned by [`BatchFileWriter::append`], and reads it from the bit stream
//! returned by [`BatchFile::read_at`].
//!
//! [`ParSortPairs`]: crate::utils::par_sort_pairs::ParSortPairs
//! [`ParSortIters`]: crate::utils::par_sort_iters::ParSortIters
//! [open files]: BatchFileWriter
//! [memory-mapped once]: BatchFile

use anyhow::{Context, Result, ensure};

use super::{ArcMmapHelper, MergePolicy, MmapHelper, NoMerge};
use core::fmt::Display;
use dsi_bitstream::prelude::*;
use mmap_rs::MmapFlags;
use rdst::*;
use std::fs::{File, OpenOptions};
use std::io::BufWriter;
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub mod gaps;
pub mod grouped_gaps;

/// The recommended default batch codec for unlabeled batches.
///
/// With the [`Dedup`] [merge policy], duplicates are eliminated during batch
/// serialization, reducing I/O and disk usage.
///
/// [`Dedup`]: crate::utils::Dedup
/// [merge policy]: crate::utils::merge_policy
pub type DefaultBatchCodec<P = NoMerge> = grouped_gaps::GroupedGapsCodec<
    NE,
    (),
    { dsi_bitstream::dispatch::code_consts::GAMMA },
    { dsi_bitstream::dispatch::code_consts::GAMMA },
    { dsi_bitstream::dispatch::code_consts::DELTA },
    P,
>;

/// The bit stream on which a [`BatchCodec`] writes a batch, returned by
/// [`BatchFileWriter::append`].
pub type BitWriter<E> = BufBitWriter<E, WordAdapter<usize, BufWriter<Arc<File>>>>;
/// The bit stream from which a [`BatchCodec`] reads a batch, returned by
/// [`BatchFile::read_at`].
pub type BitReader<E> = BufBitReader<E, MemWordReader<u32, ArcMmapHelper<u32>>>;

/// A file of batches open for appending.
///
/// Batches are appended with [`encode_batch`] or [`encode_sorted_batch`].
/// The file stays open as long as this structure exists, so appending a
/// batch does not open the file again: the sorters of this crate append all
/// the batches of a thread to the same file, and opening a file for each
/// batch would make the threads contend for the table of the open files of
/// the process.
///
/// [`encode_batch`]: BatchCodec::encode_batch
/// [`encode_sorted_batch`]: BatchCodec::encode_sorted_batch
#[derive(Debug)]
pub struct BatchFileWriter {
    /// The open file; each batch writes to it through its own buffered
    /// stream, which `Arc<File>` makes possible without duplicating the
    /// descriptor.
    file: Arc<File>,
    path: PathBuf,
}

impl BatchFileWriter {
    /// Creates a new file of batches.
    ///
    /// # Errors
    ///
    /// Returns an error if the file exists or cannot be created.
    pub fn create(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let file = OpenOptions::new()
            .create_new(true)
            .append(true)
            .open(path)
            .with_context(|| format!("Could not create file of batches {}", path.display()))?;
        Ok(Self {
            file: Arc::new(file),
            path: path.to_owned(),
        })
    }

    /// Returns the path of the file.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Returns a bit stream appending to the file, and the position, in
    /// bytes, at which the stream starts.
    ///
    /// This is the method a [`BatchCodec`] uses to append a batch: the
    /// position must be returned by [`encode_sorted_batch`], and it will be
    /// passed to [`BatchFile::read_at`] to read the batch.
    ///
    /// The stream must be flushed before calling this method again, as the
    /// position is the current length of the file. Flushing pads the stream
    /// to a word, so every position is a multiple of the size of a word.
    ///
    /// [`encode_sorted_batch`]: BatchCodec::encode_sorted_batch
    pub fn append<E: Endianness>(&mut self) -> Result<(BitWriter<E>, u64)> {
        let pos = self
            .file
            .metadata()
            .with_context(|| format!("Could not stat file of batches {}", self.path.display()))?
            .len();
        let stream = BufBitWriter::<E, _>::new(WordAdapter::<usize, _>::new(BufWriter::new(
            Arc::clone(&self.file),
        )));
        Ok((stream, pos))
    }
}

/// A memory-mapped file of batches.
///
/// A file of batches is created by appending batches with
/// [`encode_batch`] or [`encode_sorted_batch`]; once the file is mapped, each
/// batch can be decoded with [`decode_batch`] from the position returned by
/// the method that encoded it.
///
/// Clones share the same mapping, so decoding all the batches of a file
/// requires a single mapping.
///
/// [`encode_batch`]: BatchCodec::encode_batch
/// [`encode_sorted_batch`]: BatchCodec::encode_sorted_batch
/// [`decode_batch`]: BatchCodec::decode_batch
#[derive(Debug, Clone)]
pub struct BatchFile(ArcMmapHelper<u32>);

impl BatchFile {
    /// Memory-maps a file of batches.
    ///
    /// # Errors
    ///
    /// Returns an error if the file cannot be opened or memory-mapped.
    pub fn mmap(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        Ok(Self(ArcMmapHelper(Arc::new(
            MmapHelper::mmap(
                path,
                MmapFlags::TRANSPARENT_HUGE_PAGES | MmapFlags::SEQUENTIAL,
            )
            .with_context(|| format!("Could not mmap {}", path.display()))?,
        ))))
    }

    /// Returns a bit stream reading from the given position, in bytes.
    ///
    /// This is the method a [`BatchCodec`] uses to decode a batch: the
    /// position must have been returned by [`BatchFileWriter::append`].
    ///
    /// # Errors
    ///
    /// Returns an error if the position is not a multiple of the size of a
    /// `u32`, or if it is past the end of the file.
    pub fn read_at<E: Endianness>(&self, pos: u64) -> Result<BitReader<E>> {
        ensure!(
            pos % size_of::<u32>() as u64 == 0,
            "Position {pos} is not a multiple of the size of a u32"
        );
        let mut words = MemWordReader::new(self.0.clone());
        words
            .set_word_pos(pos / size_of::<u32>() as u64)
            .with_context(|| format!("Could not move to position {pos}"))?;
        Ok(BufBitReader::new(words))
    }
}

/// Statistics about a batch encoded by a [`BatchCodec`].
///
/// Implementations also implement [`Display`] so they can be logged.
pub trait BatchStats: Display {
    /// The number of triples actually written to disk.
    ///
    /// When the codec is deduplicating, this is the number of unique triples
    /// that were encoded; it may be smaller than the number of arcs originally
    /// pushed into the batch.
    fn total_triples(&self) -> usize;
}

/// A trait for encoding and decoding batches of sorted triples.
///
/// A codec has a [merge policy], which it uses to collapse the repeated pairs
/// of each batch, and which it passes, through [`merge_policy`], to the
/// [`KMergeIters`] merging its batches. With merging, the labels written to
/// batches (states) may have a type different from that of the labels of the
/// triples to encode.
///
/// [merge policy]: crate::utils::merge_policy
/// [`merge_policy`]: Self::merge_policy
/// [`KMergeIters`]: crate::utils::kmerge_iters::KMergeIters
pub trait BatchCodec: Send + Sync {
    /// The label type of the triples to encode.
    ///
    /// The bounds are needed to sort batches in memory.
    type Label: Copy + Send + Sync + 'static;

    /// The label type written to and decoded from batches.
    ///
    /// It is equal to [`Label`] unless labels are merged, in which case it
    /// is the type of the states of the merger.
    ///
    /// [`Label`]: Self::Label
    type State: Send + Sync + 'static;

    /// The [merge policy] of the codec.
    ///
    /// [merge policy]: crate::utils::merge_policy
    type Policy: MergePolicy<Self::State>;
    /// The type returned by `decode_batch`, the iterator of which yields the
    /// decoded triples in sorted order.
    ///
    /// The type `IntoIter` has to be `Send + Sync + Clone` because they are
    /// used in [`ParSortedGraph`]/[`SortedLabeledGraph`] which require them.
    ///
    /// [`ParSortedGraph`]: crate::graphs::par_sorted_graph::ParSortedGraph
    /// [`SortedLabeledGraph`]: crate::graphs::par_sorted_graph::ParSortedLabeledGraph
    type DecodedBatch: IntoIterator<
            Item = ((usize, usize), Self::State),
            IntoIter: Send + Sync + Clone + BatchIter,
        >;

    /// A type representing statistics about the encoded batch.
    ///
    /// It has to implement [`Display`] so that we can log it, and
    /// [`BatchStats`] so that we can query the number of triples actually
    /// encoded (which may differ from the number of arcs pushed when
    /// repeated pairs are collapsed).
    type EncodedBatchStats: BatchStats;

    /// Returns the merge policy, which must be used to merge the decoded
    /// batches.
    fn merge_policy(&self) -> Self::Policy;

    /// Given a batch of sorted triples, appends their encoding to a file of
    /// batches, and returns the position of the batch in the file, the number
    /// of bits written, and statistics about the batch.
    ///
    /// The position must be passed to [`decode_batch`] to decode the batch.
    ///
    /// Note that the input batch must be already sorted. Use
    /// [`encode_batch`] otherwise.
    ///
    /// [`encode_batch`]: Self::encode_batch
    /// [`decode_batch`]: Self::decode_batch
    fn encode_sorted_batch(
        &self,
        file: &mut BatchFileWriter,
        batch: &[((usize, usize), Self::Label)],
    ) -> Result<(u64, usize, Self::EncodedBatchStats)>;

    /// Given a batch of triples, sorts them, appends their encoding to a file
    /// of batches, and returns the position of the batch in the file, the
    /// number of bits written, and statistics about the batch.
    ///
    /// The position must be passed to [`decode_batch`] to decode the batch.
    ///
    /// The sort is parallel, and uses the current Rayon thread pool. Note
    /// that the sorters of this crate do not call this method: they sort
    /// each batch, choosing whether to do it in parallel, and then call
    /// [`encode_sorted_batch`].
    ///
    /// [`decode_batch`]: Self::decode_batch
    /// [`encode_sorted_batch`]: Self::encode_sorted_batch
    fn encode_batch(
        &self,
        file: &mut BatchFileWriter,
        batch: &mut [((usize, usize), Self::Label)],
    ) -> Result<(u64, usize, Self::EncodedBatchStats)> {
        let start = std::time::Instant::now();
        par_sort_batch(batch);
        log::debug!("Sorted {} arcs in {:?}", batch.len(), start.elapsed());
        self.encode_sorted_batch(file, batch)
    }

    /// Decodes the batch of triples at the given position of a file of
    /// batches.
    ///
    /// The position must have been returned by [`encode_batch`] or
    /// [`encode_sorted_batch`] when appending the batch to the file.
    ///
    /// The returned type's iterator yields the serialized triples in sorted order.
    ///
    /// [`encode_batch`]: Self::encode_batch
    /// [`encode_sorted_batch`]: Self::encode_sorted_batch
    fn decode_batch(&self, batches: &BatchFile, pos: u64) -> Result<Self::DecodedBatch>;
}

/// An iterator on a decoded batch that can decode the other batches of the
/// same file.
///
/// Decoding a batch requires only the deserializer of the labels, which the
/// iterator returned by [`decode_batch`] contains: thus, an iterator on a
/// batch can decode the following batches of a file without access to the
/// codec, whose type depends also on its merge policy and on the type of the
/// labels it encodes.
///
/// [`decode_batch`]: BatchCodec::decode_batch
pub trait BatchIter: Iterator + Sized {
    /// Returns an iterator, using the same deserializer as this one, on the
    /// batch at the given position of a file of batches.
    ///
    /// The position must have been returned by [`encode_batch`] or
    /// [`encode_sorted_batch`] when appending the batch to the file.
    ///
    /// [`encode_batch`]: BatchCodec::encode_batch
    /// [`encode_sorted_batch`]: BatchCodec::encode_sorted_batch
    fn decode_at(&self, batches: &BatchFile, pos: u64) -> Result<Self>;
}

/// Convenience alias to extract the iterator type of the decoded batch from a
/// [`BatchCodec`].
pub type CodecIter<C> = <<C as BatchCodec>::DecodedBatch as IntoIterator>::IntoIter;

/// Returns the number of distinct pairs in a sorted batch.
fn num_distinct_pairs<L>(batch: &[((usize, usize), L)]) -> usize {
    batch.len() - batch.windows(2).filter(|w| w[0].0 == w[1].0).count()
}

/// Starts appending a batch to a file of batches, writing the length of the
/// batch as a prefix.
///
/// Returns a stream to write the batch, which must be flushed at the end, the
/// position of the batch in the file, and its length. The length is the
/// number of triples in `batch`, or the number of distinct pairs in `batch`
/// if `collapse` is true.
///
/// Since flushing pads the stream to a word, every batch starts at a
/// position, in bytes, that is a multiple of the size of a word.
fn create_batch<E: Endianness, L>(
    file: &mut BatchFileWriter,
    batch: &[((usize, usize), L)],
    collapse: bool,
) -> Result<(BitWriter<E>, u64, usize)>
where
    BitWriter<E>: CodesWrite<E>,
{
    let (mut stream, pos) = file.append()?;
    let len = if collapse {
        num_distinct_pairs(batch)
    } else {
        batch.len()
    };
    // We use a delta code since it'll be a big number most of the time
    stream
        .write_delta(len as u64)
        .context("Could not write length")?;
    Ok((stream, pos, len))
}

/// Opens the batch at the given position of a file of batches, returning a
/// reader positioned after the length prefix and the length of the batch.
fn open_batch<E: Endianness>(batches: &BatchFile, pos: u64) -> Result<(BitReader<E>, usize)>
where
    BitReader<E>: CodesRead<E>,
{
    let mut stream = batches.read_at(pos)?;
    let len = stream.read_delta().context("Could not read length")? as usize;
    Ok((stream, len))
}

/// Implements [`SortedIterator`], [`ExactSizeIterator`], and
/// [`FusedIterator`] for an iterator over a batch with fields `len` and
/// `current`, and with the parameters and the bounds of [`GapsIter`].
///
/// [`SortedIterator`]: crate::traits::SortedIterator
/// [`FusedIterator`]: core::iter::FusedIterator
/// [`GapsIter`]: gaps::GapsIter
macro_rules! impl_batch_iter {
    ($ty:ident<$($code:ident),*>) => {
        // SAFETY: batches are decoded in non-decreasing (src, dst) order.
        unsafe impl<E: Endianness, D: BitDeserializer<E, BitReader<E>, Error: core::fmt::Display>, $(const $code: usize),*>
            $crate::traits::SortedIterator for $ty<E, D, $($code),*>
        where
            BitReader<E>: BitRead<E> + CodesRead<E>,
            BitWriter<E>: BitWrite<E> + CodesWrite<E>,
        {
        }

        impl<E: Endianness, D: BitDeserializer<E, BitReader<E>, Error: core::fmt::Display>, $(const $code: usize),*>
            ExactSizeIterator for $ty<E, D, $($code),*>
        where
            BitReader<E>: BitRead<E> + CodesRead<E>,
            BitWriter<E>: BitWrite<E> + CodesWrite<E>,
        {
            fn len(&self) -> usize {
                self.len - self.current
            }
        }

        impl<E: Endianness, D: BitDeserializer<E, BitReader<E>, Error: core::fmt::Display>, $(const $code: usize),*>
            core::iter::FusedIterator for $ty<E, D, $($code),*>
        where
            BitReader<E>: BitRead<E> + CodesRead<E>,
            BitWriter<E>: BitWrite<E> + CodesWrite<E>,
        {
        }
    };
}

use impl_batch_iter;

/// An arc expressed as a pair of nodes and the associated label.
///
/// Equality and order are defined only (lexicographically) on the pair of
/// nodes.
///
/// Since we use this to sort a batch of `(usize, usize, L)` triples, in order
/// to safely transmute between the two types, Triple has to be
/// `repr(transparent)` of the same tuple type.
///
/// We use this to implement `RadixKey` for sorting batches of triples
/// using the [`rdst`] crate.
///
/// [`rdst`]: https://crates.io/crates/rdst
#[derive(Clone, Copy, Debug)]
#[repr(transparent)]
pub struct Triple<L>(((usize, usize), L));

impl<L> Triple<L> {
    /// Converts a slice of `((usize, usize), L)` triples into a slice of
    /// `Triple<L>`.
    ///
    /// The conversion is safe because `Triple` is `repr(transparent)` of the
    /// same tuple type.
    pub const fn cast_batch(batch: &[((usize, usize), L)]) -> &[Triple<L>] {
        // SAFETY: `Triple` is `repr(transparent)` of the same tuple type.
        unsafe { std::mem::transmute(batch) }
    }

    /// Converts a mutable reference to a slice of `((usize, usize), L)` triples
    /// into a mutable reference to a slice of `Triple<L>`.
    ///
    /// The conversion is safe because `Triple` is `repr(transparent)` of the
    /// same tuple type.
    pub const fn cast_batch_mut(batch: &mut [((usize, usize), L)]) -> &mut [Triple<L>] {
        // SAFETY: `Triple` is `repr(transparent)` of the same tuple type.
        unsafe { std::mem::transmute(batch) }
    }
}

/// A tuner for the radix sort of a batch with a single thread.
///
/// The standard tuner of [`rdst`] does not take into account whether the
/// sort is parallel: it sorts large inputs with multithreaded algorithms,
/// most of which need a scratch area as large as the input. In a sorter,
/// where each thread sorts its own batches, this makes each thread use the
/// threads of the pool, which are busy with their own batches, and obtain
/// from the allocator, at each batch, as much memory as the batch itself;
/// with large batches, the allocator maps and unmaps that memory at each
/// sort. This tuner chooses only algorithms that run on the current thread,
/// and sorts in place the inputs with more than [`MAX_OUT_OF_PLACE`]
/// elements, so the scratch area never exceeds that number of elements,
/// whatever the size of the batch.
///
/// [`MAX_OUT_OF_PLACE`]: Self::MAX_OUT_OF_PLACE
struct BatchTuner;

impl BatchTuner {
    /// The maximum number of elements sorted by a comparison sort.
    const MAX_COMPARISON: usize = 128;
    /// The maximum number of elements sorted out of place.
    const MAX_OUT_OF_PLACE: usize = 200_000;
}

impl tuner::Tuner for BatchTuner {
    fn pick_algorithm(&self, p: &tuner::TuningParams, _counts: &[usize]) -> tuner::Algorithm {
        if p.input_len <= Self::MAX_COMPARISON {
            tuner::Algorithm::Comparative
        } else if p.input_len <= Self::MAX_OUT_OF_PLACE {
            tuner::Algorithm::Lsb
        } else {
            tuner::Algorithm::Ska
        }
    }
}

/// A triple whose radix key contains only the `B` least significant bytes of
/// each node.
///
/// The radix sort examines all the elements once for each byte of the key,
/// even when the byte has the same value in all of them: the key of a
/// [`Triple`] contains all the bytes of the two nodes, most of which are zero
/// in all the triples of a batch. With this type the sort skips the most
/// significant bytes of each node, which are zero in all the triples of the
/// batch, provided that `B` is at least the [number of bytes needed by the
/// nodes of the batch].
///
/// Like [`Triple`], this type is `repr(transparent)` of the tuple type.
///
/// [number of bytes needed by the nodes of the batch]: node_bytes
#[derive(Clone, Copy)]
#[repr(transparent)]
struct ShortKey<L, const B: usize>(((usize, usize), L));

impl<L, const B: usize> ShortKey<L, B> {
    /// Converts a mutable reference to a slice of `((usize, usize), L)`
    /// triples into a mutable reference to a slice of `ShortKey<L, B>`.
    const fn cast_batch_mut(batch: &mut [((usize, usize), L)]) -> &mut [Self] {
        // SAFETY: `ShortKey` is `repr(transparent)` of the same tuple type.
        unsafe { std::mem::transmute(batch) }
    }
}

impl<L, const B: usize> RadixKey for ShortKey<L, B> {
    const LEVELS: usize = 2 * B;

    #[inline(always)]
    fn get_level(&self, level: usize) -> u8 {
        (if level < B {
            self.0.0.1 >> (level * 8)
        } else {
            self.0.0.0 >> ((level - B) * 8)
        }) as u8
    }
}

/// Returns the number of bytes needed to represent every node of a batch,
/// which is at least one.
fn node_bytes<L>(batch: &[((usize, usize), L)]) -> usize {
    let bits = batch
        .iter()
        .fold(0, |bits, &((src, dst), _)| bits | src | dst);
    ((usize::BITS - bits.leading_zeros()).div_ceil(8) as usize).max(1)
}

/// Sorts a batch of triples by their pairs of nodes using the current thread
/// only.
///
/// The sort needs a scratch area whose size is bounded by a constant, and
/// thus independent of the size of the batch, and it skips the most
/// significant bytes of the nodes that are zero in the whole batch.
///
/// Use [`par_sort_batch`] when the other threads of the pool are idle.
pub fn sort_batch<L: Copy + Send + Sync>(batch: &mut [((usize, usize), L)]) {
    /// Sorts a batch whose nodes need at most `B` bytes.
    fn sort<L: Copy + Send + Sync, const B: usize>(batch: &mut [((usize, usize), L)]) {
        ShortKey::<L, B>::cast_batch_mut(batch)
            .radix_sort_builder()
            .with_tuner(&BatchTuner)
            .with_parallel(false)
            .sort();
    }

    match node_bytes(batch) {
        1 => sort::<L, 1>(batch),
        2 => sort::<L, 2>(batch),
        3 => sort::<L, 3>(batch),
        4 => sort::<L, 4>(batch),
        5 => sort::<L, 5>(batch),
        6 => sort::<L, 6>(batch),
        7 => sort::<L, 7>(batch),
        _ => sort::<L, USIZE_BYTES>(batch),
    }
}

/// Sorts a batch of triples by their pairs of nodes in parallel, using the
/// current Rayon thread pool.
///
/// The sort is (mostly) in place: the batch might be as large as the memory
/// available for sorting, and an out-of-place sort would need as much memory
/// again.
///
/// Use [`sort_batch`] when the other threads of the pool are busy, as when
/// each of them is sorting its own batch: the threads of a parallel sort
/// would just contend with them.
pub fn par_sort_batch<L: Copy + Send + Sync>(batch: &mut [((usize, usize), L)]) {
    Triple::cast_batch_mut(batch)
        .radix_sort_builder()
        .with_low_mem_tuner()
        .sort();
}

const USIZE_BYTES: usize = usize::BITS as usize / 8;

impl<L> RadixKey for Triple<L> {
    const LEVELS: usize = USIZE_BYTES * 2;

    fn get_level(&self, level: usize) -> u8 {
        (if level < USIZE_BYTES {
            self.0.0.1 >> ((level % USIZE_BYTES) * 8)
        } else {
            self.0.0.0 >> ((level % USIZE_BYTES) * 8)
        }) as u8
    }
}

impl<L> PartialEq for Triple<L> {
    fn eq(&self, other: &Self) -> bool {
        self.0.0 == other.0.0
    }
}

impl<L> Eq for Triple<L> {}

impl<L> PartialOrd for Triple<L> {
    fn partial_cmp(&self, other: &Self) -> Option<core::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl<L> Ord for Triple<L> {
    fn cmp(&self, other: &Self) -> core::cmp::Ordering {
        self.0.0.cmp(&other.0.0)
    }
}
