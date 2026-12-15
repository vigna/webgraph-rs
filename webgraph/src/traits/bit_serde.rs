/*
 * SPDX-FileCopyrightText: 2023 Inria
 * SPDX-FileCopyrightText: 2023 Sebastiano Vigna
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

//! Traits for bit serialization and deserialization of graph labels.
//!
//! The main implementation is [`FixedWidth`], which serializes primitive
//! integers using a fixed number of bits. [`VecOf`] serializes vectors of
//! values using an inner serializer. Serializers and deserializers are
//! used by [`BitStreamStoreLabelsConf`] to compress labels alongside a
//! graph, and by [`BitStreamLabeling`] / [`BitStreamLabelingSeq`] to read
//! them back.
//!
//! [`BitStreamStoreLabelsConf`]: crate::labels::BitStreamStoreLabelsConf
//! [`BitStreamLabeling`]: crate::labels::BitStreamLabeling
//! [`BitStreamLabelingSeq`]: crate::labels::BitStreamLabelingSeq

use crate::utils::{BitReader, BitWriter};
use core::fmt::Display;
use dsi_bitstream::prelude::*;
use num_primitive::PrimitiveInteger;
use std::marker::PhantomData;

/// A trait for types implementing logic for serializing another type to a
/// bitstream with code-writing capabilities.
///
/// The [error type] must be convertible from the error type of the bitstream.
/// Usually, it is either the error type of the bitstream or
/// [`anyhow::Error`]: the latter makes it possible to report errors that are
/// not errors of the bitstream (e.g., invalid values), even when the bitstream
/// cannot fail. Code using serializers might require additional bounds on the
/// error type (see, e.g., [`LabelSerDeser`]).
///
/// [error type]: Self::Error
pub trait BitSerializer<E: Endianness, BW: BitWrite<E>> {
    /// The type that implementations of this trait can serialize.
    type SerType;
    /// The type of the errors returned by [`serialize`].
    ///
    /// [`serialize`]: Self::serialize
    type Error: From<BW::Error>;
    /// Serializes the given value to a [`BitWrite`].
    fn serialize(&self, value: &Self::SerType, bitstream: &mut BW) -> Result<usize, Self::Error>;
    /// Returns a stable, human-readable name for this codec.
    ///
    /// The name is written to the `.properties` file during compression
    /// and checked against the deserializer's name at load time to prevent
    /// mismatches.
    ///
    /// The format mirrors Rust constructor syntax: e.g.,
    /// `"FixedWidth<u32>"` for the default width, or
    /// `"FixedWidth<u32>(20)"` for a custom width.
    fn name(&self) -> String;
}

/// A trait for types implementing logic for deserializing another type from a
/// bitstream with code-reading capabilities.
///
/// See [`BitSerializer`] for the requirements on the [error type].
///
/// [error type]: Self::Error
pub trait BitDeserializer<E: Endianness, BR: BitRead<E>> {
    /// The type that implementations of this trait can deserialize.
    type DeserType;
    /// The type of the errors returned by [`deserialize`].
    ///
    /// [`deserialize`]: Self::deserialize
    type Error: From<BR::Error>;
    /// Deserializes the given value from a [`BitRead`].
    fn deserialize(&self, bitstream: &mut BR) -> Result<Self::DeserType, Self::Error>;
    /// Returns a stable, human-readable name for this codec.
    ///
    /// See [`BitSerializer::name`] for the naming convention.
    fn name(&self) -> String;
}

/// Combines a [`BitSerializer`] and a [`BitDeserializer`] into a single type
/// implementing both traits.
///
/// This is useful when an API requires a single type parameter bounded by both
/// [`BitSerializer`] and [`BitDeserializer`], but you have separate
/// implementations for each.
#[derive(Clone, Copy, Debug, Default)]
pub struct BitSerDeser<S, D>(pub S, pub D);

impl<E: Endianness, BW: BitWrite<E>, S: BitSerializer<E, BW>, D> BitSerializer<E, BW>
    for BitSerDeser<S, D>
{
    type SerType = S::SerType;
    type Error = S::Error;
    #[inline(always)]
    fn serialize(&self, value: &Self::SerType, bitstream: &mut BW) -> Result<usize, Self::Error> {
        self.0.serialize(value, bitstream)
    }
    fn name(&self) -> String {
        self.0.name()
    }
}

impl<E: Endianness, BR: BitRead<E>, S, D: BitDeserializer<E, BR>> BitDeserializer<E, BR>
    for BitSerDeser<S, D>
{
    type DeserType = D::DeserType;
    type Error = D::Error;
    #[inline(always)]
    fn deserialize(&self, bitstream: &mut BR) -> Result<Self::DeserType, Self::Error> {
        self.1.deserialize(bitstream)
    }
    fn name(&self) -> String {
        self.1.name()
    }
}

/// Compound trait expressing the bounds on the serializers/deserializers of
/// labels used when sorting labeled arcs (e.g., by
/// [`ParSortedLabeledGraph`] and [`transpose_labeled_par`]).
///
/// The type serialized and the type deserialized must be the same. The trait
/// is implemented by every type satisfying the bounds.
///
/// The type serialized need not be [`Copy`]: when [merging labels], it is
/// the type of the states of the merger, which can be, for example, a
/// vector (see [`VecOf`]). It need not even be [`Clone`], but then the
/// sorted graph can only be consumed by value (see [merging labels]).
///
/// Errors of the serializer are returned as an [`anyhow::Error`], so they
/// must be convertible into one; errors of the deserializer happen while
/// iterating, so they cause a panic, and must implement [`Display`].
///
/// [merging labels]: crate::graphs::par_sorted_graph::ParSortedLabeledGraphConf::merge_labels
/// [`ParSortedLabeledGraph`]: crate::graphs::par_sorted_graph::ParSortedLabeledGraph
/// [`transpose_labeled_par`]: crate::transform::transpose_labeled_par
pub trait LabelSerDeser:
    BitSerializer<NE, BitWriter<NE>, SerType: Send + Sync + 'static, Error: Into<anyhow::Error>>
    + BitDeserializer<
        NE,
        BitReader<NE>,
        DeserType = <Self as BitSerializer<NE, BitWriter<NE>>>::SerType,
        Error: Display,
    > + Send
    + Sync
    + Clone
{
}

impl<T> LabelSerDeser for T where
    T: BitSerializer<NE, BitWriter<NE>, SerType: Send + Sync + 'static, Error: Into<anyhow::Error>>
        + BitDeserializer<
            NE,
            BitReader<NE>,
            DeserType = <T as BitSerializer<NE, BitWriter<NE>>>::SerType,
            Error: Display,
        > + Send
        + Sync
        + Clone
{
}

/// No-op implementation of [`BitSerializer`] for `()`.
impl<E: Endianness, BW: BitWrite<E>> BitSerializer<E, BW> for () {
    type SerType = ();
    type Error = BW::Error;
    #[inline(always)]
    fn serialize(&self, _value: &Self::SerType, _bitstream: &mut BW) -> Result<usize, Self::Error> {
        Ok(0)
    }
    fn name(&self) -> String {
        "()".to_string()
    }
}

/// No-op implementation of [`BitDeserializer`] for `()`.
impl<E: Endianness, BR: BitRead<E>> BitDeserializer<E, BR> for () {
    type DeserType = ();
    type Error = BR::Error;
    #[inline(always)]
    fn deserialize(&self, _bitstream: &mut BR) -> Result<Self::DeserType, Self::Error> {
        Ok(())
    }
    fn name(&self) -> String {
        "()".to_string()
    }
}

/// Serializes and deserializes a [`PrimitiveInteger`] type `T` using a
/// fixed number of bits.
///
/// By default ([`new`]), the full width of the type is used
/// ([`T::BITS`]) bits. With [`with_bits`], you can specify a smaller number
/// of bits to save space when values are known to fit in a narrower range.
///
/// Signed types are handled correctly: the low `bits` bits of the two's
/// complement representation are stored, and sign extension is applied on
/// deserialization. Only types with at most 64 bits are supported.
///
/// # Examples
///
/// ```rust
/// # use webgraph::traits::FixedWidth;
/// // Full width (32 bits)
/// let sd = <FixedWidth<u32>>::new();
///
/// // Only 10 bits; values must be in [0 . . 1024)
/// let sd = <FixedWidth<u32>>::with_bits(10);
///
/// // Signed with 5 bits; values must be in [−16 . . 16)
/// let sd = <FixedWidth<i8>>::with_bits(5);
/// ```
///
/// [`new`]: FixedWidth::new
/// [`with_bits`]: FixedWidth::with_bits
/// [`T::BITS`]: PrimitiveInteger::BITS
#[derive(Clone, Copy, Debug)]
pub struct FixedWidth<T: PrimitiveInteger> {
    bits: usize,
    _phantom: PhantomData<T>,
}

impl<T: PrimitiveInteger> FixedWidth<T> {
    /// Creates a new [`FixedWidth`] serializer/deserializer using
    /// [`T::BITS`] bits.
    ///
    /// # Panics
    ///
    /// Panics if `T` has more than 64 bits.
    ///
    /// [`T::BITS`]: PrimitiveInteger::BITS
    pub fn new() -> Self {
        Self::with_bits(T::BITS as usize)
    }

    /// Creates a new [`FixedWidth`] serializer/deserializer using the
    /// specified number of bits.
    ///
    /// For unsigned types, values must be in [0 . . 2^`bits`). For signed
    /// types, values must be in [−2^(`bits` − 1) . . 2^(`bits` − 1)).
    ///
    /// # Panics
    ///
    /// Panics if `T` has more than 64 bits, if `bits` is zero, as labels of zero
    /// bits cannot be read back, or if `bits` is greater than `T::BITS`.
    pub fn with_bits(bits: usize) -> Self {
        assert!(
            T::BITS <= 64,
            "FixedWidth only supports types with at most 64 bits, but {} has {} bits",
            std::any::type_name::<T>(),
            T::BITS,
        );
        assert!(bits > 0, "FixedWidth: the number of bits must be positive");
        assert!(
            // u32 -> usize is lossless on all supported targets
            bits <= T::BITS as usize,
            "FixedWidth: bits ({}) exceeds T::BITS ({})",
            bits,
            T::BITS,
        );
        FixedWidth {
            bits,
            _phantom: PhantomData,
        }
    }
}

impl<T: PrimitiveInteger> Default for FixedWidth<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: PrimitiveInteger> FixedWidth<T> {
    fn codec_name(&self) -> String {
        if self.bits == T::BITS as usize {
            format!("FixedWidth<{}>", std::any::type_name::<T>())
        } else {
            format!("FixedWidth<{}>({})", std::any::type_name::<T>(), self.bits)
        }
    }
}

impl<E: Endianness, BW: BitWrite<E>, T: PrimitiveInteger> BitSerializer<E, BW> for FixedWidth<T> {
    type SerType = T;
    type Error = BW::Error;
    #[inline(always)]
    fn serialize(&self, value: &T, bitstream: &mut BW) -> Result<usize, Self::Error> {
        bitstream.write_bits(value.as_to::<u64>(), self.bits)
    }
    fn name(&self) -> String {
        self.codec_name()
    }
}

impl<E: Endianness, BR: BitRead<E>, T: PrimitiveInteger> BitDeserializer<E, BR> for FixedWidth<T> {
    type DeserType = T;
    type Error = BR::Error;
    #[inline(always)]
    fn deserialize(&self, bitstream: &mut BR) -> Result<T, Self::Error> {
        let raw = bitstream.read_bits(self.bits)?;
        if T::MIN < T::default() && self.bits > 0 && self.bits < 64 {
            // Sign-extend from self.bits to 64 bits
            let shift = 64 - self.bits;
            Ok(T::as_from(((raw as i64) << shift >> shift) as u64))
        } else {
            Ok(T::as_from(raw))
        }
    }
    fn name(&self) -> String {
        self.codec_name()
    }
}

/// A [`BitSerializer`] and [`BitDeserializer`] for vectors, writing the
/// length of the vector in [γ code] followed by its elements, which are
/// serialized and deserialized by the inner serializer and deserializer.
///
/// This type is useful for labels made of a variable number of values: for
/// example, it can serialize the states of a [`MergeLabels`] collecting
/// labels into a vector.
///
/// # Examples
///
/// ```rust
/// # use dsi_bitstream::prelude::*;
/// # use webgraph::traits::{BitDeserializer, BitSerializer, FixedWidth, VecOf};
/// let sd = VecOf(FixedWidth::<u32>::new());
/// let mut buf: Vec<u64> = vec![];
/// let mut writer = BufBitWriter::<BE, _>::new(MemWordWriterVec::new(&mut buf));
/// // γ code of 2 (3 bits) followed by two 32-bit values
/// assert_eq!(sd.serialize(&vec![3, 1], &mut writer)?, 67);
/// drop(writer);
///
/// let mut reader = BufBitReader::<BE, _>::new(MemWordReader::new(&buf));
/// assert_eq!(sd.deserialize(&mut reader)?, vec![3, 1]);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
///
/// [γ code]: dsi_bitstream::codes::gamma
/// [`MergeLabels`]: crate::traits::MergeLabels
#[derive(Clone, Copy, Debug, Default)]
pub struct VecOf<S>(pub S);

impl<E: Endianness, BW: BitWrite<E> + GammaWrite<E>, S: BitSerializer<E, BW>> BitSerializer<E, BW>
    for VecOf<S>
{
    type SerType = Vec<S::SerType>;
    type Error = S::Error;

    #[inline]
    fn serialize(&self, value: &Self::SerType, bitstream: &mut BW) -> Result<usize, Self::Error> {
        let mut bits = bitstream.write_gamma(value.len() as u64)?;
        for v in value {
            bits += self.0.serialize(v, bitstream)?;
        }
        Ok(bits)
    }

    fn name(&self) -> String {
        format!("VecOf<{}>", self.0.name())
    }
}

impl<E: Endianness, BR: BitRead<E> + GammaRead<E>, D: BitDeserializer<E, BR>> BitDeserializer<E, BR>
    for VecOf<D>
{
    type DeserType = Vec<D::DeserType>;
    type Error = D::Error;

    #[inline]
    fn deserialize(&self, bitstream: &mut BR) -> Result<Self::DeserType, Self::Error> {
        let len = bitstream.read_gamma()? as usize;
        let mut value = Vec::with_capacity(len);
        for _ in 0..len {
            value.push(self.0.deserialize(bitstream)?);
        }
        Ok(value)
    }

    fn name(&self) -> String {
        format!("VecOf<{}>", self.0.name())
    }
}
