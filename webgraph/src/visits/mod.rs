/*
 * SPDX-FileCopyrightText: 2024 Matteo Dell'Acqua
 * SPDX-FileCopyrightText: 2025 Sebastiano Vigna
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

//! Visits on graphs.
//!
//! Implementation of [sequential] and [parallel] visits depend on a type
//! parameter `A` implementing the trait [`Event`]; they provide visit methods
//! accepting a callback function with argument `A` and returning a
//! `ControlFlow<E, ()>`, where `E` is a type parameter of the visit method:
//! for example, `E` might be [`StoppedWhenDone`] when completing early,
//! [`Interrupted`] when interrupted or [`Infallible`] if the visit cannot be
//! interrupted.
//!
//! If a callback returns a [`Break`], the visit will be interrupted, and the
//! [`Break`] value will be the return value of the visit method; for
//! uninterruptible visits we suggest to use the [`no-break`] crate and its
//! [`continue_value_no_break`] method on the result to let type inference run
//! smoothly.
//!
//! Note that an interruption does not necessarily denote an error condition
//! (see, e.g., [`StoppedWhenDone`]).
//!
//! [Sequential visits] are visits that are executed in a single thread,
//! whereas [parallel visits] use multiple threads. The signature of callbacks
//! reflects this difference ([`FnMut`] for the sequential case vs. [`Fn`] +
//! [`Sync`] for the parallel case).
//!
//! In case of interruption sequential visits usually return immediately to the
//! caller, whereas in general parallel visits might need to complete part of
//! their subtasks before returning to the caller.
//!
//! Additionally, implementations might accept a filter function accepting a
//! [`Event::FilterArgs`] that will be called on each root not already known, and
//! on each arc followed by the visit. Roots and arcs for which the filter returns
//! false are ignored: they generate no event, and do not make their target
//! known. Thus, a filtered visit behaves like a visit of the graph without the
//! ignored arcs. Note that the filter is called also on arcs whose target is
//! already known, so it might be called multiple times on the same node (and
//! with a different predecessor, if available).
//!
//! All visits have also methods accepting an `init` item similarly to the
//! [Rayon] [`map_with`] method. For parallel visits, the item will be cloned.
//!
//! Visit must provide a `reset` method that makes it possible to reuse the
//! visit. Without a call to `reset`, a new visit ignores the nodes that are
//! already known. Note that you must call `reset` after an interruption, as
//! there might be known nodes whose successors have not been visited;
//! moreover, depth-first visits keeping track of the nodes on the stack would
//! still consider on the stack the nodes of the interrupted visit.
//!
//! # Examples
//!
//! There are examples of visits in [`SeqIter`], [`ParFair`] and [`ParLowMem`].
//!
//! [sequential]: Sequential
//! [parallel]: Parallel
//! [`Infallible`]: std::convert::Infallible
//! [`Break`]: ControlFlow::Break
//! [`no-break`]: https://crates.io/crates/no-break
//! [`continue_value_no_break`]: https://docs.rs/no-break/latest/no_break/trait.NoBreak.html#tymethod.continue_value_no_break
//! [Sequential visits]: Sequential
//! [parallel visits]: Parallel
//! [Rayon]: rayon
//! [`map_with`]: rayon::iter::ParallelIterator::map_with
//! [`SeqIter`]: crate::visits::depth_first::SeqIter
//! [`ParFair`]: crate::visits::breadth_first::ParFair
//! [`ParLowMem`]: crate::visits::breadth_first::ParLowMem

pub mod breadth_first;
pub mod depth_first;

use std::ops::ControlFlow;
use thiserror::Error;

/// The visit was interrupted.
#[derive(Error, Debug)]
#[error("The visit was interrupted")]
pub struct Interrupted;

/// The result of the visit was computed without completing the visit; for
/// example, during an acyclicity test a single arc pointing at the visit path
/// is sufficient to compute the result.
#[derive(Error, Debug)]
#[error("Stopped when done")]
pub struct StoppedWhenDone;

/// Types usable as arguments for the callbacks in visits.
///
/// Arguments are usually enums in which variants represent visit events
/// (previsits, postvisits, etc.). Each variant then contains additional data
/// related to the specific event.
///
/// The associated type [`Event::FilterArgs`] is the type of the arguments
/// passed to the filter associated with the visit. It can be set to `()` if
/// filtering is not supported
pub trait Event {
    /// The type passed as input to the filter.
    type FilterArgs;
}

/// A convenience type alias for the filter arguments of an event.
///
/// It is useful to write match patterns using destructuring syntax.
pub type FilterArgs<A> = <A as Event>::FilterArgs;

/// A sequential visit.
///
/// Implementation of this trait must provide the [`visit_filtered_with`]
/// method, which should perform a visit of a graph starting from a given set
/// of nodes. Note that different visits types might interpret the set of nodes
/// differently: for example, a [breadth-first visit] will interpret the set of
/// nodes as the initial queue, whereas a [depth-first visit] will interpret
/// the set of nodes as a list of nodes from which to start visits.
///
/// [`visit_filtered_with`]: Sequential::visit_filtered_with
/// [breadth-first visit]: breadth_first
/// [depth-first visit]: depth_first
pub trait Sequential<A: Event> {
    /// Visits the graph from the specified nodes with an initialization value
    /// and a filter function.
    ///
    /// See the [module documentation] for more information on
    /// the return value.
    ///
    /// # Arguments
    ///
    /// * `roots` - The nodes to start the visit from.
    ///
    /// * `init` - a value the will be passed to the callback function.
    ///
    /// * `callback` - The callback function.
    ///
    /// * `filter` - The filter function.
    ///
    /// [module documentation]: crate::visits
    fn visit_filtered_with<
        R: IntoIterator<Item = usize>,
        T,
        E,
        C: FnMut(&mut T, A) -> ControlFlow<E, ()>,
        F: FnMut(&mut T, A::FilterArgs) -> bool,
    >(
        &mut self,
        roots: R,
        init: T,
        callback: C,
        filter: F,
    ) -> ControlFlow<E, ()>;

    /// Visits the graph from the specified nodes with a filter function.
    ///
    /// See the [module documentation] for more information on
    /// the return value.
    ///
    /// # Arguments
    ///
    /// * `roots` - The nodes to start the visit from.
    ///
    /// * `callback` - The callback function.
    ///
    /// * `filter` - The filter function.
    ///
    /// [module documentation]: crate::visits
    fn visit_filtered<
        R: IntoIterator<Item = usize>,
        E,
        C: FnMut(A) -> ControlFlow<E, ()>,
        F: FnMut(A::FilterArgs) -> bool,
    >(
        &mut self,
        roots: R,
        mut callback: C,
        mut filter: F,
    ) -> ControlFlow<E, ()> {
        self.visit_filtered_with(roots, (), |(), a| callback(a), |(), a| filter(a))
    }

    /// Visits the graph from the specified nodes with an initialization value.
    ///
    /// See the [module documentation] for more information on
    /// the return value.
    ///
    /// # Arguments
    ///
    /// * `roots` - The nodes to start the visit from.
    ///
    /// * `init` - a value the will be passed to the callback function.
    ///
    /// * `callback` - The callback function.
    ///
    /// [module documentation]: crate::visits
    fn visit_with<
        R: IntoIterator<Item = usize>,
        T,
        E,
        C: FnMut(&mut T, A) -> ControlFlow<E, ()>,
    >(
        &mut self,
        roots: R,
        init: T,
        callback: C,
    ) -> ControlFlow<E, ()> {
        self.visit_filtered_with(roots, init, callback, |_, _| true)
    }

    /// Visits the graph from the specified nodes.
    ///
    /// See the [module documentation] for more information on
    /// the return value.
    ///
    /// # Arguments
    ///
    /// * `roots` - The nodes to start the visit from.
    ///
    /// * `callback` - The callback function.
    ///
    /// [module documentation]: crate::visits
    fn visit<R: IntoIterator<Item = usize>, E, C: FnMut(A) -> ControlFlow<E, ()>>(
        &mut self,
        roots: R,
        callback: C,
    ) -> ControlFlow<E, ()> {
        self.visit_filtered(roots, callback, |_| true)
    }

    /// Resets the visit status, making it possible to reuse it.
    fn reset(&mut self);
}

/// A parallel visit.
///
/// Implementation of this trait must provide the
/// [`par_visit_filtered_with`] method, which should perform a parallel visit
/// of a graph starting from a given set of nodes. Note that different visits
/// types might interpret the set of nodes differently: for example, a
/// [breadth-first visit] will interpret the set of nodes as the initial queue,
/// whereas a [depth-first visit] will interpret the set of nodes as a list of
/// nodes from which to start visits.
///
/// [`par_visit_filtered_with`]: Parallel::par_visit_filtered_with
/// [breadth-first visit]: breadth_first
/// [depth-first visit]: depth_first
pub trait Parallel<A: Event> {
    /// Visits the graph from the specified nodes with an initialization value
    /// and a filter function.
    ///
    /// See the [module documentation] for more information on
    /// the return value.
    ///
    /// # Arguments
    ///
    /// * `roots` - The nodes to start the visit from.
    ///
    /// * `init` - a value the will be cloned and passed to the callback
    ///   function.
    ///
    /// * `callback` - The callback function.
    ///
    /// * `filter` - The filter function.
    ///
    /// [module documentation]: crate::visits
    fn par_visit_filtered_with<
        R: IntoIterator<Item = usize>,
        T: Clone + Send + Sync,
        E: Send,
        C: Fn(&mut T, A) -> ControlFlow<E, ()> + Sync,
        F: Fn(&mut T, A::FilterArgs) -> bool + Sync,
    >(
        &mut self,
        roots: R,
        init: T,
        callback: C,
        filter: F,
    ) -> ControlFlow<E, ()>;

    /// Visits the graph from the specified nodes with a filter function.
    ///
    /// See the [module documentation] for more information on
    /// the return value.
    ///
    /// # Arguments
    ///
    /// * `roots` - The nodes to start the visit from.
    ///
    /// * `callback` - The callback function.
    ///
    /// * `filter` - The filter function.
    ///
    /// [module documentation]: crate::visits
    fn par_visit_filtered<
        R: IntoIterator<Item = usize>,
        E: Send,
        C: Fn(A) -> ControlFlow<E, ()> + Sync,
        F: Fn(A::FilterArgs) -> bool + Sync,
    >(
        &mut self,
        roots: R,
        callback: C,
        filter: F,
    ) -> ControlFlow<E, ()> {
        self.par_visit_filtered_with(roots, (), |(), a| callback(a), |(), a| filter(a))
    }

    /// Visits the graph from the specified nodes with an initialization value.
    ///
    /// See the [module documentation] for more information on
    /// the return value.
    ///
    /// # Arguments
    ///
    /// * `roots` - The nodes to start the visit from.
    ///
    /// * `init` - a value the will be cloned and passed to the callback
    ///   function.
    ///
    /// * `callback` - The callback function.
    ///
    /// [module documentation]: crate::visits
    fn par_visit_with<
        R: IntoIterator<Item = usize>,
        T: Clone + Send + Sync,
        E: Send,
        C: Fn(&mut T, A) -> ControlFlow<E, ()> + Sync,
    >(
        &mut self,
        roots: R,
        init: T,
        callback: C,
    ) -> ControlFlow<E, ()> {
        self.par_visit_filtered_with(roots, init, callback, |_, _| true)
    }

    /// Visits the graph from the specified nodes.
    ///
    /// See the [module documentation] for more information on
    /// the return value.
    ///
    /// # Arguments
    ///
    /// * `roots` - The nodes to start the visit from.
    ///
    /// * `callback` - The callback function.
    ///
    /// [module documentation]: crate::visits
    fn par_visit<R: IntoIterator<Item = usize>, E: Send, C: Fn(A) -> ControlFlow<E, ()> + Sync>(
        &mut self,
        roots: R,
        callback: C,
    ) -> ControlFlow<E, ()> {
        self.par_visit_filtered(roots, callback, |_| true)
    }

    /// Resets the visit status, making it possible to reuse it.
    fn reset(&mut self);
}
