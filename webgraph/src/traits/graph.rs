/*
 * SPDX-FileCopyrightText: 2023 Inria
 * SPDX-FileCopyrightText: 2023 Sebastiano Vigna
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

/*!

Basic traits to access graphs, both sequentially and
in random-access fashion.

A [sequential graph] is simply a [`SequentialLabeling`] whose associated type
[`Label`] is `usize`: labels are interpreted as successors. Analogously, a
[random-access graph] is simply a [`RandomAccessLabeling`] extending a
[`SequentialLabeling`] whose [`Label`] is `usize`. To access the successors
of a node, however, you must use [`RandomAccessGraph::successors`], which
delegates to [`labels`]: the latter method is overridden on purpose to make
its usage on graphs impossible.

In the same vein, a [sequential graph with labels] of type `L` is a
[`SequentialLabeling`] whose [`Label`] is `(usize, L)` and a
[random-access graph with labels] is a [`RandomAccessLabeling`] extending a
[`SequentialLabeling`] whose [`Label`] is `(usize, L)`. Also in this case,
to access the successors of a node and their labels, you must use
[`LabeledRandomAccessGraph::successors`].

Finally, the [zipping of a graph and a labeling] implements the labeled
graph traits (sequential or random-access, depending on the labelings).

Note that most utilities to manipulate graphs manipulate in fact
labeled graphs. To use the same utilities on an unlabeled graph
you just have to wrap it in a [UnitLabelGraph], which
is a zero-cost abstraction assigning to each successor the label `()`.
Usually there is a convenience method doing the wrapping for you.

[sequential graph]: SequentialGraph
[random-access graph]: RandomAccessGraph
[`Label`]: SequentialLabeling::Label
[`labels`]: RandomAccessLabeling::labels
[sequential graph with labels]: LabeledSequentialGraph
[random-access graph with labels]: LabeledRandomAccessGraph
[zipping of a graph and a labeling]: Zip

*/

use std::rc::Rc;

use crate::impl_parallel_from_split;
use crate::prelude::{Pair, RandomAccessLabeling, SequentialLabeling};
use impl_tools::autoimpl;
use lender::*;

use super::{
    SortedIterator, SortedLender,
    labels::{EqError, IntoParLenders},
    lenders::{LenderIntoIter, NodeLabelsLender},
    split::SplitLabeling,
};

#[allow(non_camel_case_types)]
struct this_method_cannot_be_called_use_successors_instead;

/// A graph that can be accessed sequentially.
///
/// Note that there is no guarantee that the iterator will return nodes in
/// ascending order, or the successors of a node will be returned in ascending
/// order. The marker traits [`SortedLender`] and [`SortedIterator`] can be used
/// to force these properties.
///
/// The function [`eq`] can be used to check whether two
/// graphs are equal.
#[autoimpl(for<S: trait + ?Sized> &S, &mut S, Rc<S>)]
pub trait SequentialGraph: SequentialLabeling<Label = usize> {}

/// Checks if the two provided graphs with sorted lenders are equal.
///
/// This function can be used to compare graphs with [sorted lenders], but
/// whose iterators [are not sorted]. If the graphs are sorted,
/// [`labels::eq_sorted`] should be used instead.
///
/// If the two graphs are different, an [`EqError`] is returned describing the
/// first difference found.
///
/// [sorted lenders]: crate::traits::labels::SortedLender
/// [are not sorted]: crate::traits::labels::SortedIterator
/// [`labels::eq_sorted`]: crate::traits::labels::eq_sorted
pub fn eq<G0: SequentialGraph, G1: SequentialGraph>(g0: &G0, g1: &G1) -> Result<(), EqError>
where
    for<'a> G0::Lender<'a>: SortedLender,
    for<'a> G1::Lender<'a>: SortedLender,
{
    // In theory we should be able to implement this function using eq_labeled,
    // but due to current limitations of the borrow checker, we would need to
    // make G0 and G1 'static.
    if g0.num_nodes() != g1.num_nodes() {
        return Err(EqError::NumNodes {
            first: g0.num_nodes(),
            second: g1.num_nodes(),
        });
    }
    for_!((index, ((node0, succ0), (node1, succ1))) in g0.iter().zip(g1.iter()).enumerate() {
        if node0 != node1 {
            return Err(EqError::Node {
                index,
                first: node0,
                second: node1,
            });
        }
        let mut succ0 = succ0.into_iter().collect::<Vec<_>>();
        let mut succ1 = succ1.into_iter().collect::<Vec<_>>();
        succ0.sort();
        succ1.sort();
        super::labels::eq_succs(node0, succ0, succ1)?;
    });
    Ok(())
}

/// Convenience type alias for the iterator over the successors of a node
/// returned by the [`iter_from`] method.
///
/// [`iter_from`]: SequentialLabeling::iter_from
pub type Succ<'succ, 'node, S> =
    <<S as SequentialLabeling>::Lender<'node> as NodeLabelsLender<'succ>>::IntoIterator;

/// A [sequential graph] providing, additionally, random access to successor
/// lists.
///
/// On such a graph, successors are returned by the [`successors`] method
/// rather than by the [`labels`] method.
///
/// [sequential graph]: SequentialGraph
/// [`successors`]: RandomAccessGraph::successors
/// [`labels`]: RandomAccessLabeling::labels
#[autoimpl(for<S: trait + ?Sized> &S, &mut S, Rc<S>)]
pub trait RandomAccessGraph: RandomAccessLabeling<Label = usize> + SequentialGraph {
    /// Returns the successors of a node.
    ///
    /// Note that this is just a convenience alias of the
    /// [`RandomAccessLabeling::labels`] method, which is overridden in this
    /// trait by an unimplemented, uncallable version.
    /// This approach avoids that users might call `labels` expecting to get
    /// just the labels associated with a node.
    #[inline(always)]
    fn successors(&self, node_id: usize) -> <Self as RandomAccessLabeling>::Labels<'_> {
        <Self as RandomAccessLabeling>::labels(self, node_id)
    }

    /// Disabling override of the [`RandomAccessLabeling::labels`] method.
    ///
    /// The `where` clause of this override contains an unsatisfiable private trait bound,
    /// which makes calling this method impossible. Use the [`RandomAccessGraph::successors`] method instead.
    #[allow(private_bounds)]
    fn labels(&self, _node_id: usize) -> <Self as RandomAccessLabeling>::Labels<'_>
    where
        for<'a> this_method_cannot_be_called_use_successors_instead: Clone,
    {
        // This code is actually impossible to execute due to the unsatisfiable
        // private trait bound.
        unimplemented!("use the `successors` method instead");
    }

    /// Returns whether there is an arc going from `src_node_id` to `dst_node_id`.
    ///
    /// Note that the default implementation performs a linear scan.
    fn has_arc(&self, src_node_id: usize, dst_node_id: usize) -> bool {
        for succ in self.successors(src_node_id) {
            if succ == dst_node_id {
                return true;
            }
        }
        false
    }
}

/// A labeled sequential graph.
///
/// A labeled sequential graph is a sequential labeling whose labels are pairs
/// `(usize, L)`. The first coordinate is the successor, the second is the
/// label.
///
/// The function [`eq_labeled`] can be used to check whether two
/// labeled graphs are equal.
#[autoimpl(for<S: trait + ?Sized> &S, &mut S, Rc<S>)]
pub trait LabeledSequentialGraph<L>: SequentialLabeling<Label = (usize, L)> {}

/// Checks if the two provided labeled graphs with sorted lenders are equal.
///
/// This function can be used to compare graphs with [sorted lenders], but
/// whose iterators [are not sorted]. If the graphs are sorted,
/// [`labels::eq_sorted`] should be used instead.
///
/// If the two graphs are different, an [`EqError`] is returned describing the
/// first difference found.
///
/// [sorted lenders]: crate::traits::labels::SortedLender
/// [are not sorted]: crate::traits::labels::SortedIterator
/// [`labels::eq_sorted`]: crate::traits::labels::eq_sorted
pub fn eq_labeled<M, G0: LabeledSequentialGraph<M>, G1: LabeledSequentialGraph<M>>(
    g0: &G0,
    g1: &G1,
) -> Result<(), EqError>
where
    for<'a> G0::Lender<'a>: SortedLender,
    for<'a> G1::Lender<'a>: SortedLender,
    M: PartialEq + std::fmt::Debug,
{
    if g0.num_nodes() != g1.num_nodes() {
        return Err(EqError::NumNodes {
            first: g0.num_nodes(),
            second: g1.num_nodes(),
        });
    }
    for_!((index, ((node0, succ0), (node1, succ1))) in g0.iter().zip(g1.iter()).enumerate() {
        if node0 != node1 {
            return Err(EqError::Node {
                index,
                first: node0,
                second: node1,
            });
        }
        super::labels::eq_succs(node0, succ0, succ1)?;
    });
    Ok(())
}

/// A wrapper associating to each successor the label `()`.
///
/// This wrapper can be used whenever a method requires a labeled graph, but the
/// graph is actually unlabeled. It is (usually) a zero-cost abstraction.
///
/// If the method returns some graphs derived from the input, it will usually be
/// necessary to [project the labels away].
///
/// [project the labels away]: crate::labels::Left
#[derive(Debug, PartialEq, Eq)]
#[repr(transparent)]
pub struct UnitLabelGraph<G: SequentialGraph>(pub G);

#[doc(hidden)]
#[repr(transparent)]
pub struct UnitLabelLender<L>(pub L);

impl<'succ, L> NodeLabelsLender<'succ> for UnitLabelLender<L>
where
    L: for<'next> NodeLabelsLender<'next, Label = usize>,
{
    type Label = (usize, ());
    type IntoIterator = UnitLabelSucc<LenderIntoIter<'succ, L>>;
}

impl<'succ, L> Lending<'succ> for UnitLabelLender<L>
where
    L: for<'next> NodeLabelsLender<'next, Label = usize>,
{
    type Lend = (usize, <Self as NodeLabelsLender<'succ>>::IntoIterator);
}

impl<L> Lender for UnitLabelLender<L>
where
    L: for<'next> NodeLabelsLender<'next, Label = usize>,
{
    // SAFETY: the lend is covariant as it wraps the underlying covariant lender L
    // adding unit labels.
    unsafe_assume_covariance!();

    #[inline(always)]
    fn next(&mut self) -> Option<Lend<'_, Self>> {
        self.0.next().map(|x| {
            let t = x.into_pair();
            (t.0, UnitLabelSucc(t.1.into_iter()))
        })
    }

    #[inline(always)]
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.0.size_hint()
    }
}

impl<L: ExactSizeLender> ExactSizeLender for UnitLabelLender<L>
where
    L: for<'next> NodeLabelsLender<'next, Label = usize>,
{
    #[inline(always)]
    fn len(&self) -> usize {
        self.0.len()
    }
}

// SAFETY: the underlying lender is sorted.
unsafe impl<L: SortedLender> SortedLender for UnitLabelLender<L> where
    L: for<'next> NodeLabelsLender<'next, Label = usize>
{
}

impl<L: lender::FusedLender> lender::FusedLender for UnitLabelLender<L> where
    L: for<'next> NodeLabelsLender<'next, Label = usize>
{
}

#[doc(hidden)]
#[repr(transparent)]
pub struct UnitLabelSucc<I>(pub I);

impl<I: Iterator<Item = usize>> Iterator for UnitLabelSucc<I> {
    type Item = (usize, ());

    #[inline(always)]
    fn next(&mut self) -> Option<Self::Item> {
        Some((self.0.next()?, ()))
    }

    #[inline(always)]
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.0.size_hint()
    }

    #[inline(always)]
    fn count(self) -> usize {
        self.0.count()
    }
}

impl<I: ExactSizeIterator<Item = usize>> ExactSizeIterator for UnitLabelSucc<I> {
    #[inline(always)]
    fn len(&self) -> usize {
        self.0.len()
    }
}

// SAFETY: the underlying iterator is sorted.
unsafe impl<I: Iterator<Item = usize> + SortedIterator> SortedIterator for UnitLabelSucc<I> {}

impl<G: SequentialGraph> SequentialLabeling for UnitLabelGraph<G> {
    type Label = (usize, ());

    type Lender<'node>
        = UnitLabelLender<G::Lender<'node>>
    where
        Self: 'node;

    #[inline(always)]
    fn num_nodes(&self) -> usize {
        self.0.num_nodes()
    }

    #[inline(always)]
    fn get_num_arcs(&self) -> Option<u64> {
        self.0.get_num_arcs()
    }

    #[inline(always)]
    fn iter_from(&self, from: usize) -> Self::Lender<'_> {
        UnitLabelLender(self.0.iter_from(from))
    }
}

impl<G: SequentialGraph> LabeledSequentialGraph<()> for UnitLabelGraph<G> {}

impl<G: SequentialGraph + SplitLabeling> SplitLabeling for UnitLabelGraph<G>
where
    for<'a> <G::IntoIterator<'a> as IntoIterator>::IntoIter: Send + Sync,
{
    type SplitLender<'a>
        = UnitLabelLender<G::SplitLender<'a>>
    where
        Self: 'a;

    type IntoIterator<'a>
        = core::iter::Map<
        <G::IntoIterator<'a> as IntoIterator>::IntoIter,
        fn(G::SplitLender<'a>) -> Self::SplitLender<'a>,
    >
    where
        Self: 'a;

    fn split_iter_at(&self, cutpoints: impl IntoIterator<Item = usize>) -> Self::IntoIterator<'_> {
        self.0
            .split_iter_at(cutpoints)
            .into_iter()
            .map(UnitLabelLender)
    }
}

impl_parallel_from_split!(
    [G: SequentialGraph + SplitLabeling]
    UnitLabelGraph<G>
    [
        for<'a> <G::IntoIterator<'a> as IntoIterator>::IntoIter: Send + Sync,
        for<'a> G::SplitLender<'a>: ExactSizeLender + lender::FusedLender
    ]
);

/// Adapts an unlabeled [`IntoParLenders`] to produce `(usize, ())` pairs,
/// mirroring at the parallel-lender level what [`UnitLabelGraph`] does for
/// sequential iteration.
pub struct UnitLabelParLenders<G>(pub G);

impl<G> IntoParLenders for UnitLabelParLenders<G>
where
    G: for<'a> IntoParLenders<ParLender: NodeLabelsLender<'a, Label = usize>>,
{
    type ParLender = UnitLabelLender<G::ParLender>;

    fn into_par_lenders(self) -> (Box<[Self::ParLender]>, Box<[usize]>) {
        let (lenders, boundaries) = self.0.into_par_lenders();
        let wrapped: Vec<_> = Vec::from(lenders)
            .into_iter()
            .map(UnitLabelLender)
            .collect();
        (wrapped.into_boxed_slice(), boundaries)
    }
}

/// A labeled random-access graph.
///
/// A labeled random-access graph is a random-access labeling whose labels are
/// pairs `(usize, L)`. The first coordinate is the successor, the second is the
/// label.
///
/// On such a graph, successors are returned by the [`successors`] method
/// rather than by the [`labels`] method.
///
/// [`successors`]: LabeledRandomAccessGraph::successors
/// [`labels`]: RandomAccessLabeling::labels
#[autoimpl(for<S: trait + ?Sized> &S, &mut S, Rc<S>)]
pub trait LabeledRandomAccessGraph<L>: RandomAccessLabeling<Label = (usize, L)> {
    /// Returns pairs given by successors of a node and their labels.
    ///
    /// Note that this is just a convenience alias of the
    /// [`RandomAccessLabeling::labels`] method, which is overridden in this
    /// trait by an unimplemented, deprecated version to make its use impossible.
    /// This approach avoids that users might call `labels` expecting to get
    /// just the labels associated with a node.
    #[inline(always)]
    fn successors(&self, node_id: usize) -> <Self as RandomAccessLabeling>::Labels<'_> {
        <Self as RandomAccessLabeling>::labels(self, node_id)
    }

    /// Disabling override of the [`RandomAccessLabeling::labels`] method.
    ///
    /// The `where` clause of this override contains an unsatisfiable private
    /// trait bound, which makes calling this method impossible. Use the
    /// [`LabeledRandomAccessGraph::successors`] method instead.
    #[allow(private_bounds)]
    fn labels(&self, _node_id: usize) -> <Self as RandomAccessLabeling>::Labels<'_>
    where
        for<'a> this_method_cannot_be_called_use_successors_instead: Clone,
    {
        // This code is actually impossible to execute due to the unsatisfiable
        // private trait bound.
        unimplemented!("use the `successors` method instead");
    }

    /// Returns whether there is an arc going from `src_node_id` to `dst_node_id`.
    ///
    /// Note that the default implementation performs a linear scan.
    fn has_arc(&self, src: usize, dst: usize) -> bool {
        for (succ, _) in self.successors(src) {
            if succ == dst {
                return true;
            }
        }
        false
    }
}

impl<G: RandomAccessGraph> RandomAccessLabeling for UnitLabelGraph<G> {
    type Labels<'succ>
        = UnitLabelSucc<<<G as RandomAccessLabeling>::Labels<'succ> as IntoIterator>::IntoIter>
    where
        Self: 'succ;

    #[inline(always)]
    fn num_arcs(&self) -> u64 {
        self.0.num_arcs()
    }

    #[inline(always)]
    fn labels(&self, node_id: usize) -> <Self as RandomAccessLabeling>::Labels<'_> {
        UnitLabelSucc(self.0.successors(node_id).into_iter())
    }

    #[inline(always)]
    fn outdegree(&self, node_id: usize) -> usize {
        self.0.outdegree(node_id)
    }
}

impl<G: RandomAccessGraph> LabeledRandomAccessGraph<()> for UnitLabelGraph<G> {}
