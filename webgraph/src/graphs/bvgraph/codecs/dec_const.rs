/*
 * SPDX-FileCopyrightText: 2023 Inria
 * SPDX-FileCopyrightText: 2023 Sebastiano Vigna
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

use std::marker::PhantomData;

use super::super::*;
use super::offsets_to_boxed_slice;
use anyhow::{Result, ensure};
use dsi_bitstream::dispatch::factory::CodesReaderFactoryHelper;
use dsi_bitstream::prelude::*;

use epserde::deser::MemCase;
use epserde::deser::Owned;
use value_traits::slices::SliceByValue;

/// Checks that the codes in `comp_flags` match those of `S`.
fn check_const_codes<S: StaticCodes>(comp_flags: &CompFlags) -> Result<()> {
    for ((name, code), const_code) in CODE_NAMES.into_iter().zip(comp_flags.codes()).zip(S::CODES) {
        ensure!(
            code.to_code_const()? == const_code,
            "Code for {} does not match",
            name.to_lowercase()
        );
    }
    Ok(())
}

/// An implementation of [`Decode`] with compile-time defined codes.
#[derive(Debug, Clone)]
#[repr(transparent)]
pub struct ConstCodesDecoder<E: Endianness, CR: CodesRead<E>, S: StaticCodes = Static> {
    /// The inner codes reader we will dispatch to
    pub(crate) code_reader: CR,
    /// Makes the compiler happy with the generics we don't use in the struct
    /// (but we need them to be able to use the trait)
    pub(crate) _marker: core::marker::PhantomData<(E, S)>,
}

impl<E: Endianness, CR: CodesRead<E> + BitSeek, S: StaticCodes> BitSeek
    for ConstCodesDecoder<E, CR, S>
{
    type Error = <CR as BitSeek>::Error;

    fn set_bit_pos(&mut self, bit_index: u64) -> Result<(), Self::Error> {
        self.code_reader.set_bit_pos(bit_index)
    }

    fn bit_pos(&mut self) -> Result<u64, Self::Error> {
        self.code_reader.bit_pos()
    }
}

impl<E: Endianness, CR: CodesRead<E>, S: StaticCodes> ConstCodesDecoder<E, CR, S> {
    /// Creates a new [`ConstCodesDecoder`] from a [`CodesRead`] implementation
    /// and a [`CompFlags`] struct.
    /// # Errors
    /// If the codes in the [`CompFlags`] do not match the compile-time defined codes
    pub fn new(code_reader: CR, comp_flags: &CompFlags) -> Result<Self> {
        check_const_codes::<S>(comp_flags)?;
        Ok(Self {
            code_reader,
            _marker: core::marker::PhantomData,
        })
    }
}

impl<E: Endianness, CR: CodesRead<E>, S: StaticCodes> Decode for ConstCodesDecoder<E, CR, S> {
    #[inline(always)]
    fn read_outdegree(&mut self) -> u64 {
        S::outdegrees().read(&mut self.code_reader).unwrap()
    }

    #[inline(always)]
    fn read_reference_offset(&mut self) -> u64 {
        S::references().read(&mut self.code_reader).unwrap()
    }

    #[inline(always)]
    fn read_block_count(&mut self) -> u64 {
        S::block_counts().read(&mut self.code_reader).unwrap()
    }
    #[inline(always)]
    fn read_block(&mut self) -> u64 {
        S::blocks().read(&mut self.code_reader).unwrap()
    }

    #[inline(always)]
    fn read_interval_count(&mut self) -> u64 {
        S::intervals().read(&mut self.code_reader).unwrap()
    }
    #[inline(always)]
    fn read_interval_start(&mut self) -> u64 {
        S::intervals().read(&mut self.code_reader).unwrap()
    }
    #[inline(always)]
    fn read_interval_len(&mut self) -> u64 {
        S::intervals().read(&mut self.code_reader).unwrap()
    }

    #[inline(always)]
    fn read_first_residual(&mut self) -> u64 {
        S::residuals().read(&mut self.code_reader).unwrap()
    }
    #[inline(always)]
    fn read_residual(&mut self) -> u64 {
        S::residuals().read(&mut self.code_reader).unwrap()
    }
}

/// A factory of [`ConstCodesDecoder`]s.
pub struct ConstCodesDecoderFactory<
    E: Endianness,
    F: CodesReaderFactoryHelper<E>,
    OFF: Offsets,
    S: StaticCodes = Static,
> {
    /// The owned data
    factory: F,
    /// The offsets into the data.
    offsets: MemCase<OFF>,
    /// Tell the compiler that's Ok that we don't store `E` but we need it
    /// for typing.
    _marker: core::marker::PhantomData<(E, S)>,
}

impl<E: Endianness, F: CodesReaderFactoryHelper<E>, OFF: Offsets, S: StaticCodes>
    ConstCodesDecoderFactory<E, F, OFF, S>
{
    /// Remaps the offsets in a slice of `u64`.
    ///
    /// This method is mainly useful for benchmarking and testing purposes, as
    /// representing the offsets as a slice increases significantly the
    /// memory footprint.
    ///
    /// This method is used by [`BvGraph::offsets_to_slice`].
    pub fn offsets_to_slice(self) -> ConstCodesDecoderFactory<E, F, Owned<Box<[u64]>>, S> {
        ConstCodesDecoderFactory {
            factory: self.factory,
            offsets: offsets_to_boxed_slice(self.offsets),
            _marker: PhantomData,
        }
    }

    /// Creates a new builder from the given data and compression flags.
    pub fn new(factory: F, offsets: MemCase<OFF>, comp_flags: CompFlags) -> anyhow::Result<Self> {
        check_const_codes::<S>(&comp_flags)?;
        Ok(Self {
            factory,
            offsets,
            _marker: core::marker::PhantomData,
        })
    }
}

impl<E: Endianness, F: CodesReaderFactoryHelper<E>, OFF: Offsets, S: StaticCodes>
    RandomAccessDecoderFactory for ConstCodesDecoderFactory<E, F, OFF, S>
where
    for<'a> <F as CodesReaderFactory<E>>::CodesReader<'a>: BitSeek,
{
    type Decoder<'a>
        = ConstCodesDecoder<E, <F as CodesReaderFactory<E>>::CodesReader<'a>, S>
    where
        Self: 'a;

    fn new_decoder(&self, node: usize) -> anyhow::Result<Self::Decoder<'_>> {
        let mut code_reader = self.factory.new_reader();
        // This access must be checked, as node is provided by the user or by
        // a possibly corrupted graph
        code_reader.set_bit_pos(self.offsets.uncase().index_value(node))?;

        Ok(ConstCodesDecoder {
            code_reader,
            _marker: PhantomData,
        })
    }
}

impl<E: Endianness, F: CodesReaderFactoryHelper<E>, OFF: Offsets, S: StaticCodes>
    SequentialDecoderFactory for ConstCodesDecoderFactory<E, F, OFF, S>
{
    type Decoder<'a>
        = ConstCodesDecoder<E, <F as CodesReaderFactory<E>>::CodesReader<'a>, S>
    where
        Self: 'a;

    fn new_decoder(&self) -> anyhow::Result<Self::Decoder<'_>> {
        let code_reader = self.factory.new_reader();

        Ok(ConstCodesDecoder {
            code_reader,
            _marker: PhantomData,
        })
    }
}
