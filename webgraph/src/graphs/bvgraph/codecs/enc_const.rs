/*
 * SPDX-FileCopyrightText: 2023 Inria
 * SPDX-FileCopyrightText: 2023 Sebastiano Vigna
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

use dsi_bitstream::prelude::*;
use std::convert::Infallible;

use super::{Encode, EncodeAndEstimate};
use crate::graphs::bvgraph::{Static, StaticCodes};

/// An implementation of [`EncodeAndEstimate`] with compile-time defined codes.
#[derive(Debug, Clone)]
#[repr(transparent)]
pub struct ConstCodesEncoder<E: Endianness, CW: CodesWrite<E>, S: StaticCodes = Static> {
    code_writer: CW,
    _marker: core::marker::PhantomData<(E, S)>,
}

impl<E: Endianness, CW: CodesWrite<E> + BitSeek, S: StaticCodes> BitSeek
    for ConstCodesEncoder<E, CW, S>
{
    type Error = <CW as BitSeek>::Error;

    fn set_bit_pos(&mut self, bit_index: u64) -> Result<(), Self::Error> {
        self.code_writer.set_bit_pos(bit_index)
    }

    fn bit_pos(&mut self) -> Result<u64, Self::Error> {
        self.code_writer.bit_pos()
    }
}

impl<E: Endianness, CW: CodesWrite<E>, S: StaticCodes> ConstCodesEncoder<E, CW, S> {
    /// Creates a new [`ConstCodesEncoder`] with the given [`CodesWrite`] implementation.
    pub const fn new(code_writer: CW) -> Self {
        Self {
            code_writer,
            _marker: core::marker::PhantomData,
        }
    }
}

impl<E: Endianness, CW: CodesWrite<E>, S: StaticCodes> Encode for ConstCodesEncoder<E, CW, S> {
    type Error = <CW as BitWrite<E>>::Error;

    #[inline(always)]
    fn start_node(&mut self, _node: usize) -> Result<usize, Self::Error> {
        Ok(0)
    }

    #[inline(always)]
    fn end_node(&mut self, _node: usize) -> Result<usize, Self::Error> {
        Ok(0)
    }

    #[inline(always)]
    fn write_outdegree(&mut self, value: u64) -> Result<usize, Self::Error> {
        S::outdegrees().write(&mut self.code_writer, value)
    }

    #[inline(always)]
    fn write_reference_offset(&mut self, value: u64) -> Result<usize, Self::Error> {
        S::references().write(&mut self.code_writer, value)
    }

    #[inline(always)]
    fn write_block_count(&mut self, value: u64) -> Result<usize, Self::Error> {
        S::block_counts().write(&mut self.code_writer, value)
    }
    #[inline(always)]
    fn write_block(&mut self, value: u64) -> Result<usize, Self::Error> {
        S::blocks().write(&mut self.code_writer, value)
    }

    #[inline(always)]
    fn write_interval_count(&mut self, value: u64) -> Result<usize, Self::Error> {
        S::intervals().write(&mut self.code_writer, value)
    }
    #[inline(always)]
    fn write_interval_start(&mut self, value: u64) -> Result<usize, Self::Error> {
        S::intervals().write(&mut self.code_writer, value)
    }
    #[inline(always)]
    fn write_interval_len(&mut self, value: u64) -> Result<usize, Self::Error> {
        S::intervals().write(&mut self.code_writer, value)
    }

    #[inline(always)]
    fn write_first_residual(&mut self, value: u64) -> Result<usize, Self::Error> {
        S::residuals().write(&mut self.code_writer, value)
    }
    #[inline(always)]
    fn write_residual(&mut self, value: u64) -> Result<usize, Self::Error> {
        S::residuals().write(&mut self.code_writer, value)
    }

    #[inline(always)]
    fn flush(&mut self) -> Result<usize, Self::Error> {
        self.code_writer.flush()
    }
}

impl<E: Endianness, CW: CodesWrite<E>, S: StaticCodes> EncodeAndEstimate
    for ConstCodesEncoder<E, CW, S>
{
    type Estimator<'a>
        = ConstCodesEstimator<S>
    where
        Self: 'a;
    fn estimator(&mut self) -> Self::Estimator<'_> {
        ConstCodesEstimator::new()
    }
}

#[repr(transparent)]
#[derive(Debug, Clone, Default)]
pub struct ConstCodesEstimator<S: StaticCodes = Static>(core::marker::PhantomData<S>);

impl<S: StaticCodes> ConstCodesEstimator<S> {
    pub const fn new() -> Self {
        Self(core::marker::PhantomData)
    }
}

impl<S: StaticCodes> Encode for ConstCodesEstimator<S> {
    type Error = Infallible;

    #[inline(always)]
    fn start_node(&mut self, _node: usize) -> Result<usize, Self::Error> {
        Ok(0)
    }

    #[inline(always)]
    fn end_node(&mut self, _node: usize) -> Result<usize, Self::Error> {
        Ok(0)
    }

    #[inline(always)]
    fn write_outdegree(&mut self, value: u64) -> Result<usize, Self::Error> {
        Ok(S::outdegrees().len(value))
    }

    #[inline(always)]
    fn write_reference_offset(&mut self, value: u64) -> Result<usize, Self::Error> {
        Ok(S::references().len(value))
    }

    #[inline(always)]
    fn write_block_count(&mut self, value: u64) -> Result<usize, Self::Error> {
        Ok(S::block_counts().len(value))
    }
    #[inline(always)]
    fn write_block(&mut self, value: u64) -> Result<usize, Self::Error> {
        Ok(S::blocks().len(value))
    }

    #[inline(always)]
    fn write_interval_count(&mut self, value: u64) -> Result<usize, Self::Error> {
        Ok(S::intervals().len(value))
    }
    #[inline(always)]
    fn write_interval_start(&mut self, value: u64) -> Result<usize, Self::Error> {
        Ok(S::intervals().len(value))
    }
    #[inline(always)]
    fn write_interval_len(&mut self, value: u64) -> Result<usize, Self::Error> {
        Ok(S::intervals().len(value))
    }

    #[inline(always)]
    fn write_first_residual(&mut self, value: u64) -> Result<usize, Self::Error> {
        Ok(S::residuals().len(value))
    }
    #[inline(always)]
    fn write_residual(&mut self, value: u64) -> Result<usize, Self::Error> {
        Ok(S::residuals().len(value))
    }

    #[inline(always)]
    fn flush(&mut self) -> Result<usize, Self::Error> {
        Ok(0)
    }
}
