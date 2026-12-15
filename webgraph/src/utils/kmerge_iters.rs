/*
 * SPDX-FileCopyrightText: 2023 Inria
 * SPDX-FileCopyrightText: 2023 Sebastiano Vigna
 * SPDX-FileCopyrightText: 2025 Tommaso Fontana
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

//! Facilities to merge sorted iterators of labeled pairs.

use crate::traits::SortedIterator;
use crate::utils::{MergePolicy, NoMerge};
use crossbeam_utils::CachePadded;
use dary_heap::PeekMut;

/// An element of the heap of a [`Merger`]: the pair at the head of an
/// iterator and the index of the slot of the iterator.
///
/// The heap moves and compares only these small elements, while the
/// iterators stay in their slots.
///
/// Comparison is implemented only on the pair of nodes, in reverse order, as
/// [`QuaternaryHeap`](dary_heap::QuaternaryHeap) is a max-heap.
#[derive(Clone, Copy, Debug)]
struct Entry {
    key: (usize, usize),
    idx: usize,
}

impl PartialEq for Entry {
    #[inline(always)]
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key
    }
}

impl Eq for Entry {}

impl PartialOrd for Entry {
    #[inline(always)]
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Entry {
    #[inline(always)]
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        other.key.cmp(&self.key)
    }
}

/// The label at the head of an iterator and the tail of the iterator.
///
/// The label is `None` exactly when the iterator is exhausted, and then the
/// slot has no element in the heap.
#[derive(Clone, Debug)]
struct Slot<T, I: Iterator<Item = ((usize, usize), T)>> {
    label: Option<T>,
    tail: I,
    /// Aligns the structure to the size of a cache line, and pads it to a
    /// multiple thereof.
    ///
    /// Merge iterators created one after the other (e.g., one for each
    /// partition of a sort) are usually used by different threads, and their
    /// slots are likely to be adjacent in memory: without alignment, the
    /// state of an iterator, which is modified at each step, might share a
    /// cache line with the state of an iterator used by another thread.
    _align: CachePadded<()>,
}

/// The heap and the slots of a [`KMergeIters`].
///
/// Keeping the iterators out of the heap makes its elements small: a heap
/// containing the iterators would move them at each step.
#[derive(Clone, Debug)]
struct Merger<T, I: Iterator<Item = ((usize, usize), T)>> {
    heap: dary_heap::QuaternaryHeap<Entry>,
    slots: Vec<Slot<T, I>>,
}

impl<T, I: Iterator<Item = ((usize, usize), T)>> Default for Merger<T, I> {
    fn default() -> Self {
        Self {
            heap: dary_heap::QuaternaryHeap::default(),
            slots: Vec::new(),
        }
    }
}

impl<T, I: Iterator<Item = ((usize, usize), T)>> Merger<T, I> {
    /// Adds an iterator, unless it is empty.
    fn push(&mut self, mut iter: I) {
        if let Some((key, label)) = iter.next() {
            self.heap.push(Entry {
                key,
                idx: self.slots.len(),
            });
            self.slots.push(Slot {
                label: Some(label),
                tail: iter,
                _align: CachePadded::new(()),
            });
        }
    }

    /// Adds all the iterators of another merger.
    fn append(&mut self, mut other: Self) {
        let offset = self.slots.len();
        self.slots.append(&mut other.slots);
        self.heap.extend(other.heap.drain().map(|entry| Entry {
            key: entry.key,
            idx: entry.idx + offset,
        }));
    }

    /// Returns the smallest pair, without removing it.
    #[inline(always)]
    fn peek(&self) -> Option<(usize, usize)> {
        self.heap.peek().map(|entry| entry.key)
    }

    /// Removes the head of the iterator at the top of the heap, replacing it
    /// with the next element of the iterator, or removing the iterator if it
    /// is exhausted.
    #[inline(always)]
    fn take_head(&mut self) -> Option<((usize, usize), T)> {
        let mut top = self.heap.peek_mut()?;
        let pair = top.key;
        let slot = &mut self.slots[top.idx];
        // The iterator is advanced before the slot and the heap are modified:
        // if next() panics and the panic is caught, they are still consistent
        let label = match slot.tail.next() {
            None => {
                let label = slot.label.take();
                PeekMut::pop(top);
                label
            }
            Some((key, next_label)) => {
                top.key = key;
                slot.label.replace(next_label)
            }
        };
        // SAFETY: the slot of an element of the heap always has a label
        Some((pair, unsafe { label.unwrap_unchecked() }))
    }
}

/// Builds the heap and the slots used by [`KMergeIters`] from a collection
/// of sorted iterators.
fn build_kmerge_heap<T, I: Iterator<Item = ((usize, usize), T)>>(
    iters: impl IntoIterator<Item = I>,
) -> Merger<T, I> {
    let iters = iters.into_iter();
    let capacity = iters.size_hint().1.unwrap_or(10);
    let mut merger = Merger {
        heap: dary_heap::QuaternaryHeap::with_capacity(capacity),
        slots: Vec::with_capacity(capacity),
    };
    for iter in iters {
        merger.push(iter);
    }
    merger
}

/// A structure using a [quaternary heap] to merge sorted iterators.
///
/// The iterators must be sorted by the pair of nodes, and the structure will
/// return the labeled pairs sorted by lexicographical order of the pairs of
/// nodes.
///
/// The structure implements [`Iterator`] and returns labeled pairs of the form
/// `((src, dst), label)`.
///
/// The [merge policy] `P` decides what happens to pairs appearing several
/// times: with [`NoMerge`] (the default), they are all returned; with
/// [`Dedup`], only one of them is returned, with one of their labels; with
/// [`WithMerge`], only one of them is returned, with a label obtained by
/// merging their labels, which are then states of a [`MergeLabels`], and by
/// [finishing] the result. The type of the returned labels is thus given by
/// [`MergePolicy::Output`].
///
/// Finally, the type parameter `A` can be used to include an *anchor*, which is
/// usually `Arc<BatchDir>`. The purpose of the anchor is to keep alive some value
/// whose destructor would cause the iterators to become invalid, such as a
/// temporary directory containing memory-mapped files. The anchor is ignored by
/// the logic of the structure, and is only kept alive as long as the structure
/// is. The default value `()` makes the anchor disappear.
///
/// The structure also implements [`Default`], [`core::iter::Sum`],
/// [`core::ops::AddAssign`], [`Extend`], and [`core::iter::FromIterator`],
/// so `KMergeIters` instances can be merged using `+=`, `sum()`, or
/// `collect()`. Constructors not taking a policy require it to implement
/// [`Default`].
///
/// # Examples
///
/// ```rust
/// use webgraph::utils::kmerge_iters::KMergeIters;
///
/// let iter = vec![vec![((0, 0), 0), ((0, 1), 1)], vec![((1, 0), 1), ((1, 1), 2)]];
/// let merged: KMergeIters<_, i32> =
///     KMergeIters::new(iter.into_iter().map(|v| v.into_iter()));
/// ```
///
/// Counting the occurrences of each pair:
///
/// ```rust
/// use webgraph::traits::CountRepeats;
/// use webgraph::utils::WithMerge;
/// use webgraph::utils::kmerge_iters::KMergeIters;
///
/// // The labels are partial counts
/// let iter = vec![vec![((0, 1), 2), ((1, 0), 1)], vec![((0, 1), 1)]];
/// let merged: KMergeIters<_, u64, WithMerge<CountRepeats>> =
///     KMergeIters::new(iter.into_iter().map(|v| v.into_iter()));
/// assert_eq!(merged.collect::<Vec<_>>(), [((0, 1), 3), ((1, 0), 1)]);
/// ```
///
/// [quaternary heap]: dary_heap::QuaternaryHeap
/// [merge policy]: crate::utils::merge_policy
/// [`Dedup`]: crate::utils::Dedup
/// [`WithMerge`]: crate::utils::WithMerge
/// [`MergeLabels`]: crate::traits::MergeLabels
/// [finishing]: crate::traits::MergeLabels::finish
#[derive(Debug)]
pub struct KMergeIters<
    I: Iterator<Item = ((usize, usize), T)>,
    T = (),
    P = NoMerge,
    A: Send + Sync = (),
> {
    heap: Merger<T, I>,
    policy: P,
    _anchor: A,
}

impl<T: Clone, I: Clone + Iterator<Item = ((usize, usize), T)>, P: Clone, A: Clone + Send + Sync>
    Clone for KMergeIters<I, T, P, A>
{
    fn clone(&self) -> Self {
        Self {
            heap: self.heap.clone(),
            policy: self.policy.clone(),
            _anchor: self._anchor.clone(),
        }
    }
}

impl<T, I: Iterator<Item = ((usize, usize), T)>, P: Default> KMergeIters<I, T, P, ()> {
    /// Creates a new `KMergeIters` merging the given iterators.
    pub fn new(iters: impl IntoIterator<Item = I>) -> Self {
        Self::with_policy_and_anchor(iters, P::default(), ())
    }
}

impl<T, I: Iterator<Item = ((usize, usize), T)>, P: Default, A: Send + Sync>
    KMergeIters<I, T, P, A>
{
    /// Creates a new `KMergeIters` with the given anchor.
    ///
    /// The anchor is kept alive as long as this iterator (or any of its
    /// clones) exists. This is typically used to prevent a [`BatchDir`] from
    /// being deleted while the iterators still read from memory-mapped files
    /// inside it. The typical anchor type is `Arc<BatchDir>`.
    ///
    /// [`BatchDir`]: crate::utils::BatchDir
    pub fn with_anchor(iters: impl IntoIterator<Item = I>, anchor: A) -> Self {
        Self::with_policy_and_anchor(iters, P::default(), anchor)
    }
}

impl<T, I: Iterator<Item = ((usize, usize), T)>, P, A: Send + Sync> KMergeIters<I, T, P, A> {
    /// Creates a new `KMergeIters` with the given [merge policy] and anchor.
    ///
    /// See [`with_anchor`] for the purpose of the anchor.
    ///
    /// [merge policy]: crate::utils::merge_policy
    /// [`with_anchor`]: Self::with_anchor
    pub fn with_policy_and_anchor(
        iters: impl IntoIterator<Item = I>,
        policy: P,
        anchor: A,
    ) -> Self {
        KMergeIters {
            heap: build_kmerge_heap(iters),
            policy,
            _anchor: anchor,
        }
    }
}

// SAFETY: the merge of sorted iterators is itself sorted.
unsafe impl<
    T,
    I: Iterator<Item = ((usize, usize), T)> + SortedIterator,
    P: MergePolicy<T>,
    A: Send + Sync,
> SortedIterator for KMergeIters<I, T, P, A>
{
}

impl<T, I: Iterator<Item = ((usize, usize), T)>, P: MergePolicy<T>, A: Send + Sync> Iterator
    for KMergeIters<I, T, P, A>
{
    type Item = ((usize, usize), P::Output);

    fn next(&mut self) -> Option<Self::Item> {
        let (pair, mut state) = self.heap.take_head()?;
        if P::COLLAPSES {
            while self.heap.peek() == Some(pair) {
                // The heap is not empty, as we just peeked
                let (_, other) = self.heap.take_head().unwrap();
                self.policy.merge(pair, &mut state, other);
            }
        }
        Some((pair, self.policy.finish(pair, state)))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let (lower, upper) = self
            .heap
            .slots
            .iter()
            .filter(|slot| slot.label.is_some())
            .map(|slot| slot.tail.size_hint())
            .fold((0_usize, Some(0_usize)), |(lower, upper), (l, u)| {
                (
                    lower.saturating_add(l).saturating_add(1),
                    upper.and_then(|upper| upper.checked_add(u?)?.checked_add(1)),
                )
            });
        // All pairs might be equal
        (if P::COLLAPSES { lower.min(1) } else { lower }, upper)
    }

    fn count(self) -> usize {
        if P::COLLAPSES {
            self.fold(0, |count, _| count + 1)
        } else {
            self.heap
                .slots
                .into_iter()
                .filter(|slot| slot.label.is_some())
                .map(|slot| 1 + slot.tail.count())
                .sum()
        }
    }
}

impl<T, I: Iterator<Item = ((usize, usize), T)> + ExactSizeIterator, A: Send + Sync>
    ExactSizeIterator for KMergeIters<I, T, NoMerge, A>
{
    fn len(&self) -> usize {
        self.heap
            .slots
            .iter()
            .filter(|slot| slot.label.is_some())
            .map(|slot| 1 + slot.tail.len())
            .sum()
    }
}

impl<T, I: Iterator<Item = ((usize, usize), T)>, P: MergePolicy<T>, A: Send + Sync>
    core::iter::FusedIterator for KMergeIters<I, T, P, A>
{
}

impl<T, I: Iterator<Item = ((usize, usize), T)>, P: Default> core::default::Default
    for KMergeIters<I, T, P>
{
    fn default() -> Self {
        KMergeIters {
            heap: Merger::default(),
            policy: P::default(),
            _anchor: (),
        }
    }
}

impl<T, I: Iterator<Item = ((usize, usize), T)>, P: Default> core::iter::Sum
    for KMergeIters<I, T, P>
{
    fn sum<J: Iterator<Item = Self>>(iter: J) -> Self {
        let mut heap = Merger::default();
        for kmerge in iter {
            heap.append(kmerge.heap);
        }
        KMergeIters {
            heap,
            policy: P::default(),
            _anchor: (),
        }
    }
}

impl<T, I: IntoIterator<Item = ((usize, usize), T)>, P: Default> core::iter::Sum<I>
    for KMergeIters<I::IntoIter, T, P>
{
    fn sum<J: Iterator<Item = I>>(iter: J) -> Self {
        KMergeIters::new(iter.map(IntoIterator::into_iter))
    }
}

impl<T, I: Iterator<Item = ((usize, usize), T)>, P: Default> core::iter::FromIterator<Self>
    for KMergeIters<I, T, P>
{
    fn from_iter<J: IntoIterator<Item = Self>>(iter: J) -> Self {
        iter.into_iter().sum()
    }
}

impl<T, I: IntoIterator<Item = ((usize, usize), T)>, P: Default> core::iter::FromIterator<I>
    for KMergeIters<I::IntoIter, T, P>
{
    fn from_iter<J: IntoIterator<Item = I>>(iter: J) -> Self {
        KMergeIters::new(iter.into_iter().map(IntoIterator::into_iter))
    }
}

impl<T, I: IntoIterator<Item = ((usize, usize), T)>, P> core::ops::AddAssign<I>
    for KMergeIters<I::IntoIter, T, P>
{
    fn add_assign(&mut self, rhs: I) {
        self.heap.push(rhs.into_iter());
    }
}

impl<T, I: Iterator<Item = ((usize, usize), T)>, P> core::ops::AddAssign for KMergeIters<I, T, P> {
    fn add_assign(&mut self, rhs: Self) {
        self.heap.append(rhs.heap);
    }
}

impl<T, I: IntoIterator<Item = ((usize, usize), T)>, P> Extend<I>
    for KMergeIters<I::IntoIter, T, P>
{
    fn extend<J: IntoIterator<Item = I>>(&mut self, iter: J) {
        for iter in iter {
            self.heap.push(iter.into_iter());
        }
    }
}

impl<T, I: Iterator<Item = ((usize, usize), T)>, P> Extend<KMergeIters<I, T, P>>
    for KMergeIters<I, T, P>
{
    fn extend<J: IntoIterator<Item = KMergeIters<I, T, P>>>(&mut self, iter: J) {
        for kmerge in iter {
            self.heap.append(kmerge.heap);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Checks that the slots are aligned to the size of a cache line, so that
    /// the slots of two merge iterators never share one.
    #[test]
    fn test_slot_alignment() {
        type Iter = std::vec::IntoIter<((usize, usize), ())>;
        let align = align_of::<CachePadded<()>>();
        assert_eq!(align_of::<Slot<(), Iter>>(), align);

        let kmerge = KMergeIters::<Iter>::new([vec![((0, 1), ())].into_iter()]);
        let first = core::ptr::from_ref(&kmerge.heap.slots[0]);
        assert_eq!(first as usize % align, 0);
    }
}
