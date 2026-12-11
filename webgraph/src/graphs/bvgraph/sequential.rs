/*
 * SPDX-FileCopyrightText: 2023 Inria
 * SPDX-FileCopyrightText: 2023 Sebastiano Vigna
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

use super::*;
use crate::graphs::{impl_into_lender, impl_split};
use crate::utils::CircularBuffer;
use anyhow::Result;
use dsi_bitstream::codes::ToInt;
use dsi_bitstream::traits::BE;
use dsi_bitstream::traits::BitSeek;
use lender::*;

/// A sequential graph in the BV format.
///
/// The graph depends on a [`SequentialDecoderFactory`] that can be used to
/// create decoders for the graph. This makes it possible to decouple the graph
/// from the underlying storage format, and to use different storage formats for
/// the same graph. For example, one can use a memory-mapped file for the graph,
/// or load it in memory, or even generate it on the fly.
///
/// Note that the knowledge of the codes used by the graph is in the factory,
/// which provides methods to read each component of the BV format (outdegree,
/// reference offset, block count, etc.), whereas the knowledge of the
/// compression parameters (compression window and minimum interval length) is
/// in this structure.
///
/// To load an existing compressed graph, use [`BvGraphSeq::with_basename`]. To
/// create one, compress a graph with [`BvCompConf`] (e.g., via
/// [`BvComp::with_basename`]).
///
/// See also [`BvGraph`] for the random-access variant.
#[derive(Debug, Clone)]
pub struct BvGraphSeq<F> {
    factory: F,
    number_of_nodes: usize,
    number_of_arcs: Option<u64>,
    compression_window: usize,
    min_interval_length: usize,
}

impl BvGraphSeq<()> {
    /// Returns a load configuration that can be customized.
    pub fn with_basename(
        basename: impl AsRef<std::path::Path>,
    ) -> LoadConf<BE, Sequential, Dynamic, Mmap, Mmap> {
        LoadConf::new(basename)
    }
}

impl_split!(
    seq [F: SequentialDecoderFactory]
    BvGraphSeq<F>
    [for<'a> <F as SequentialDecoderFactory>::Decoder<'a>: Clone + Send + Sync]
    [for<'a> <F as SequentialDecoderFactory>::Decoder<'a>: Clone + Send + Sync]
);

impl<F: SequentialDecoderFactory> SequentialLabeling for BvGraphSeq<F> {
    type Label = usize;
    type Lender<'a>
        = NodeLabels<F::Decoder<'a>>
    where
        Self: 'a;

    /// Returns the number of nodes in the graph.
    #[inline(always)]
    fn num_nodes(&self) -> usize {
        self.number_of_nodes
    }

    #[inline(always)]
    fn get_num_arcs(&self) -> Option<u64> {
        self.number_of_arcs
    }

    #[inline(always)]
    fn iter_from(&self, from: usize) -> Self::Lender<'_> {
        let mut iter = NodeLabels::new(
            self.factory.new_decoder().unwrap(),
            self.number_of_nodes,
            self.compression_window,
            self.min_interval_length,
        );

        debug_assert!(
            from <= self.number_of_nodes,
            "from ({from}) is greater than the number of nodes ({})",
            self.number_of_nodes
        );
        // advance_by returns Err only if the lender is exhausted before
        // reaching `from`, which is expected when `from == num_nodes`.
        let _ = iter.advance_by(from);

        iter
    }

    fn build_dcf(&self) -> DCF {
        let n = self.num_nodes();
        let num_arcs = self
            .get_num_arcs()
            .expect("build_dcf requires get_num_arcs()");
        let mut efb = sux::dict::EliasFanoBuilder::new(n + 1, num_arcs);
        efb.push(0);
        let mut cumul_deg = 0u64;
        let mut iter = OffsetDegIter::new(
            self.factory.new_decoder().unwrap(),
            n,
            self.compression_window,
            self.min_interval_length,
        );
        for _ in 0..n {
            cumul_deg += iter.next_degree().unwrap() as u64;
            efb.push(cumul_deg);
        }
        dcf_from_builder(efb).unwrap()
    }
}

impl<F: SequentialDecoderFactory> SequentialGraph for BvGraphSeq<F> {}

impl_into_lender!([F: SequentialDecoderFactory] BvGraphSeq<F>);

impl<F: SequentialDecoderFactory> BvGraphSeq<F> {
    /// Creates a new sequential graph from a codes reader builder
    /// and the number of nodes.
    pub const fn new(
        codes_reader_builder: F,
        number_of_nodes: usize,
        number_of_arcs: Option<u64>,
        compression_window: usize,
        min_interval_length: usize,
    ) -> Self {
        Self {
            factory: codes_reader_builder,
            number_of_nodes,
            number_of_arcs,
            compression_window,
            min_interval_length,
        }
    }

    #[inline(always)]
    pub fn map_factory<F1, F0>(self, map_func: F0) -> BvGraphSeq<F1>
    where
        F0: FnOnce(F) -> F1,
        F1: SequentialDecoderFactory,
    {
        BvGraphSeq {
            factory: map_func(self.factory),
            number_of_nodes: self.number_of_nodes,
            number_of_arcs: self.number_of_arcs,
            compression_window: self.compression_window,
            min_interval_length: self.min_interval_length,
        }
    }

    /// Consumes self and returns the factory.
    #[inline(always)]
    pub fn into_inner(self) -> F {
        self.factory
    }
}

impl<F: SequentialDecoderFactory> BvGraphSeq<F> {
    /// Returns a specialized iterator that iterates over the offsets and
    /// degrees of the nodes.
    ///
    /// This iterator is slightly faster than the lender returned by
    /// [`iter`] because it does not require to rebuild the successors of each
    /// node.
    ///
    /// [`iter`]: Self::iter
    #[inline(always)]
    pub fn offset_deg_iter(&self) -> OffsetDegIter<F::Decoder<'_>> {
        OffsetDegIter::new(
            self.factory.new_decoder().unwrap(),
            self.number_of_nodes,
            self.compression_window,
            self.min_interval_length,
        )
    }
}

/// A fast sequential iterator over the nodes of the graph and their successors.
/// This iterator does not require to know the offsets of each node in the graph.
#[derive(Debug, Clone)]
pub struct NodeLabels<D: Decode> {
    pub(crate) number_of_nodes: usize,
    pub(crate) compression_window: usize,
    pub(crate) min_interval_length: usize,
    pub(crate) decoder: D,
    pub(crate) backrefs: CircularBuffer<Vec<usize>>,
    pub(crate) current_node: usize,
}

impl<D: Decode + BitSeek> NodeLabels<D> {
    /// Forwards the call of `get_pos` to the inner `codes_reader`.
    /// This returns the current bits offset in the bitstream.
    #[inline(always)]
    pub fn bit_pos(&mut self) -> Result<u64, <D as BitSeek>::Error> {
        self.decoder.bit_pos()
    }
}

impl<D: Decode> NodeLabels<D> {
    /// Creates a new iterator from a codes reader
    pub fn new(
        decoder: D,
        number_of_nodes: usize,
        compression_window: usize,
        min_interval_length: usize,
    ) -> Self {
        Self {
            number_of_nodes,
            compression_window,
            min_interval_length,
            decoder,
            backrefs: CircularBuffer::new(compression_window + 1),
            current_node: 0,
        }
    }

    /// Gets the successors of the next node in the stream.
    pub fn next_successors(&mut self) -> Result<&[usize]> {
        let node_id = self.current_node;
        let mut res = self.backrefs.take(node_id);
        self.get_successors_iter_priv(node_id, &mut res)?;
        self.current_node += 1;
        Ok(self.backrefs.replace(node_id, res))
    }

    /// Inner method called by `next_successors`
    fn get_successors_iter_priv(&mut self, node_id: usize, results: &mut Vec<usize>) -> Result<()> {
        results.clear();
        let degree = self.decoder.read_outdegree() as usize;
        // The vector must have enough capacity for the successors, but not
        // too much (we use the same rule of the compressors): otherwise,
        // after a very long successor list each vector of the window would
        // keep the memory for the longest list it has ever contained. A
        // vector whose capacity must change is replaced by a new vector,
        // rather than reallocated: its content is not needed, and it
        // might have been allocated by another thread (e.g., the one that
        // created this lender), in which case with some allocators
        // reallocating it contends for a lock with all the threads using
        // lenders created by that thread
        let capacity = results.capacity();
        if degree > capacity {
            *results = Vec::with_capacity(degree.max(2 * capacity));
        } else if degree.max(1024) < capacity / 4 {
            *results = Vec::with_capacity(capacity / 2);
        }
        // no edges, we are done!
        if degree == 0 {
            return Ok(());
        }

        // read the reference offset
        let ref_delta = if self.compression_window != 0 {
            self.decoder.read_reference_offset() as usize
        } else {
            0
        };
        // if we copy nodes from a previous one
        if ref_delta != 0 {
            // compute the node id of the reference
            let reference_node_id = node_id - ref_delta;
            // retrieve the data
            let successors = &self.backrefs[reference_node_id];
            // get the info on which destinations to copy
            let number_of_blocks = self.decoder.read_block_count() as usize;
            // no blocks, we copy everything
            if number_of_blocks == 0 {
                results.extend_from_slice(successors);
            } else {
                // otherwise we copy only the blocks of even index
                // the first block could be zero
                let mut idx = self.decoder.read_block() as usize;
                results.extend_from_slice(&successors[..idx]);

                // while the other can't
                for block_id in 1..number_of_blocks {
                    let block = self.decoder.read_block() as usize;
                    let end = idx + block + 1;
                    if block_id % 2 == 0 {
                        results.extend_from_slice(&successors[idx..end]);
                    }
                    idx = end;
                }
                if number_of_blocks & 1 == 0 {
                    results.extend_from_slice(&successors[idx..]);
                }
            }
        };

        // if we still have to read nodes
        let nodes_left_to_decode = degree - results.len();
        if nodes_left_to_decode != 0 && self.min_interval_length != 0 {
            // read the number of intervals
            let number_of_intervals = self.decoder.read_interval_count() as usize;
            if number_of_intervals != 0 {
                // pre-allocate with capacity for efficiency
                let node_id_offset = self.decoder.read_interval_start().to_int();
                let mut start = (node_id as i64 + node_id_offset) as usize;
                let mut delta = self.decoder.read_interval_len() as usize;
                delta += self.min_interval_length;
                // save the first interval
                results.extend(start..(start + delta));
                start += delta;
                // decode the intervals
                for _ in 1..number_of_intervals {
                    start += 1 + self.decoder.read_interval_start() as usize;
                    delta = self.decoder.read_interval_len() as usize;
                    delta += self.min_interval_length;

                    results.extend(start..(start + delta));

                    start += delta;
                }
            }
        }

        // decode the extra nodes if needed
        let nodes_left_to_decode = degree - results.len();
        if nodes_left_to_decode != 0 {
            // pre-allocate with capacity for efficiency
            let node_id_offset = self.decoder.read_first_residual().to_int();
            let mut extra = (node_id as i64 + node_id_offset) as usize;
            results.push(extra);
            // decode the successive extra nodes
            for _ in 1..nodes_left_to_decode {
                extra += 1 + self.decoder.read_residual() as usize;
                results.push(extra);
            }
        }

        results.sort();
        Ok(())
    }
}

impl<'succ, D: Decode> NodeLabelsLender<'succ> for NodeLabels<D> {
    type Label = usize;
    type IntoIterator = crate::traits::labels::AssumeSortedIterator<
        std::iter::Copied<std::slice::Iter<'succ, Self::Label>>,
    >;
}

impl<'succ, D: Decode> Lending<'succ> for NodeLabels<D> {
    type Lend = (usize, <Self as NodeLabelsLender<'succ>>::IntoIterator);
}

impl<D: Decode> Lender for NodeLabels<D> {
    check_covariance!();

    fn next(&mut self) -> Option<Lend<'_, Self>> {
        if self.current_node >= self.number_of_nodes {
            return None;
        }
        let node_id = self.current_node;
        let res = self.next_successors().unwrap();
        Some((node_id, unsafe {
            crate::traits::labels::AssumeSortedIterator::new(res.iter().copied())
        }))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = self.len();
        (len, Some(len))
    }
}

// SAFETY: BvGraph successors are always returned in sorted order.
unsafe impl<D: Decode> SortedLender for NodeLabels<D> {}

impl<D: Decode> ExactSizeLender for NodeLabels<D> {
    #[inline(always)]
    fn len(&self) -> usize {
        self.number_of_nodes - self.current_node
    }
}

impl<D: Decode> lender::FusedLender for NodeLabels<D> {}

#[cfg(test)]
mod tests {
    use super::NodeLabels;
    use crate::prelude::*;
    use dsi_bitstream::prelude::*;

    /// Checks that after decoding a very long successor list the vectors of
    /// the window give back their memory as shorter lists are decoded.
    #[test]
    fn test_window_shrinking() -> anyhow::Result<()> {
        const NUM_NODES: usize = 100;
        const MAX_DEGREE: usize = 40_000;
        let mut graph = VecGraph::empty(MAX_DEGREE + 1);
        // We use odd successors so that the list cannot be stored as an
        // interval
        graph.add_arcs((0..MAX_DEGREE / 2).map(|i| (0, 2 * i + 1)));
        graph.add_arcs((1..NUM_NODES).map(|x| (x, x - 1)));

        let comp_flags = CompFlags::default();
        let mut data: Vec<u64> = Vec::new();
        let bit_writer = <BufBitWriter<BE, _>>::new(MemWordWriterVec::new(&mut data));
        let encoder = <DynCodesEncoder<BE, _>>::new(bit_writer, &comp_flags)?;
        let mut bvcomp = BvComp::new(
            encoder,
            OffsetsWriter::from_write(std::io::sink(), true)?,
            comp_flags.compression_window,
            comp_flags.max_ref_count,
            comp_flags.min_interval_length,
            0,
            (),
        );
        bvcomp.extend(UnitLabelLender(graph.iter()))?;
        bvcomp.flush()?;

        let bit_reader = <BufBitReader<BE, _>>::new(MemWordReader::new(data.as_slice()));
        let mut node_labels = NodeLabels::new(
            <DynCodesDecoder<BE, _>>::new(bit_reader, &comp_flags)?,
            graph.num_nodes(),
            comp_flags.compression_window,
            comp_flags.min_interval_length,
        );

        assert_eq!(node_labels.next_successors()?.len(), MAX_DEGREE / 2);
        assert!(node_labels.backrefs[0_usize].capacity() >= MAX_DEGREE / 2);
        for node in 1..NUM_NODES {
            assert_eq!(node_labels.next_successors()?, [node - 1]);
        }
        for i in 0..=comp_flags.compression_window {
            let capacity = node_labels.backrefs[i].capacity();
            assert!(capacity <= 4 * 1024 + 3, "capacity {capacity} at {i}");
        }
        Ok(())
    }
}
