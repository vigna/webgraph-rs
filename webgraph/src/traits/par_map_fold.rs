/*
 * SPDX-FileCopyrightText: 2025 Tommaso Fontana
 * SPDX-FileCopyrightText: 2025 Inria
 * SPDX-FileCopyrightText: 2025 Sebastiano Vigna
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

use rayon::iter::{ParallelBridge, ParallelIterator};
use std::collections::VecDeque;
use std::sync::{Condvar, Mutex, PoisonError};

/// Parallel mapping and folding for iterators.
///
/// This trait extends the [`Iterator`] trait with methods that map values in
/// parallel and fold the results.
///
/// The threads of the current [Rayon] pool (the global pool, if the caller
/// is not running in a pool) take items from the iterator one at a time, in
/// the order in which they are emitted, each thread asking for a new item as
/// soon as it has processed the previous one. The caller, if it belongs to
/// the pool, is one of those threads.
///
/// As a consequence, the items being processed at any time are close to each
/// other in the order of emission. This is not true of Rayon's indexed
/// parallel iterators, which split their input recursively, so that different
/// threads work on distant parts of it. The property is essential when the
/// items are, for example, chunks of nodes of a memory-mapped graph that does
/// not fit in main memory, as the graph is then scanned almost sequentially.
///
/// The methods of this trait are thin layers over Rayon's
/// [`par_bridge`](ParallelBridge::par_bridge), which provides the behavior
/// described above: the iterator is protected by a lock, and
/// [`next`](Iterator::next) is called while holding the lock. Thus, the cost
/// of emitting an item should be negligible with respect to the cost of
/// processing it; this is the case, for example, when items are ranges of
/// nodes.
///
/// The more generic unordered method is [`par_map_fold2_with`], which makes
/// it possible to specify a different function for the inner and outer fold,
/// and to pass an initial value to the map function.
///
/// The `_ord` variants ([`par_map_fold_ord`], [`par_map_fold_ord_with`])
/// guarantee that the fold function receives results in the same order as
/// the input iterator emitted them. This is useful when the fold operation
/// is not commutative or associative (e.g., building an Elias–Fano
/// representation that requires monotonically non-decreasing pushes). The
/// implementation uses a [`VecDeque`]-based reorder buffer whose size is at
/// most eight times the number of threads.
///
/// [Rayon]: rayon
/// [`par_map_fold2_with`]: ParMapFold::par_map_fold2_with
/// [`par_map_fold_ord`]: ParMapFold::par_map_fold_ord
/// [`par_map_fold_ord_with`]: ParMapFold::par_map_fold_ord_with
pub trait ParMapFold: Iterator + Send
where
    Self::Item: Send,
{
    /// Maps and folds in parallel the items returned by an iterator.
    ///
    /// This method is a simplified convenience version of
    /// [`par_map_fold_with`] that does not provide an init value for the map
    /// function.
    ///
    /// If you need to process items in the order in which they are emitted,
    /// consider using [`par_map_fold_ord`] instead.
    ///
    /// # Arguments
    ///
    /// * `map` - a function that maps an item to a result.
    ///
    /// * `fold` - a function that folds the results of the map function.
    ///
    /// [`par_map_fold_with`]: ParMapFold::par_map_fold_with
    /// [`par_map_fold_ord`]: ParMapFold::par_map_fold_ord
    #[inline(always)]
    fn par_map_fold<
        R: Send + Default,
        M: Fn(Self::Item) -> R + Send + Sync,
        F: Fn(R, R) -> R + Sync,
    >(
        &mut self,
        map: M,
        fold: F,
    ) -> R {
        self.par_bridge().map(map).reduce(R::default, &fold)
    }

    /// Maps and folds in parallel the items returned by an iterator.
    ///
    /// This method is a simplified version of [`par_map_fold2_with`] that
    /// uses the same fold function for the inner and outer fold.
    ///
    /// If you need to process items in the order in which they are emitted,
    /// consider using [`par_map_fold_ord_with`] instead.
    ///
    /// Note that `R::default()` must act as an identity for the fold
    /// function, as it will be used as initial value an unspecified number
    /// of times.
    ///
    /// # Arguments
    ///
    /// * `map_init` - an init value for the map function; it will be cloned
    ///   as needed.
    ///
    /// * `map` - a function that maps an item to a result.
    ///
    /// * `fold` - a function that folds the results of the map function.
    ///
    /// [`par_map_fold2_with`]: ParMapFold::par_map_fold2_with
    /// [`par_map_fold_ord_with`]: ParMapFold::par_map_fold_ord_with
    #[inline(always)]
    fn par_map_fold_with<
        T: Clone + Send,
        R: Send + Default,
        M: Fn(&mut T, Self::Item) -> R + Send + Sync,
        F: Fn(R, R) -> R + Sync,
    >(
        &mut self,
        map_init: T,
        map: M,
        fold: F,
    ) -> R {
        self.par_bridge()
            .map_with(map_init, map)
            .reduce(R::default, &fold)
    }

    /// Maps and folds in parallel the items returned by an iterator.
    ///
    /// This method is a simplified convenience version of
    /// [`par_map_fold2_with`] that does not provide an init value for the
    /// map function.
    ///
    /// If you need to process items in the order in which they are emitted,
    /// consider using [`par_map_fold_ord`] instead.
    ///
    /// As for [`par_map_fold2_with`], `A::default()` must act as an identity
    /// for both fold functions.
    ///
    /// # Arguments
    ///
    /// * `map` - a function that maps an item to a result.
    ///
    /// * `inner_fold` - a function that folds the results of the map function.
    ///
    /// * `outer_fold` - a function that folds the results of the inner fold.
    ///
    /// [`par_map_fold2_with`]: ParMapFold::par_map_fold2_with
    /// [`par_map_fold_ord`]: ParMapFold::par_map_fold_ord
    #[inline(always)]
    fn par_map_fold2<
        R: Send,
        M: Fn(Self::Item) -> R + Send + Sync,
        A: Send + Default,
        IF: Fn(A, R) -> A + Sync,
        OF: Fn(A, A) -> A + Sync,
    >(
        &mut self,
        map: M,
        inner_fold: IF,
        outer_fold: OF,
    ) -> A {
        self.par_bridge()
            .map(map)
            .fold(A::default, &inner_fold)
            .reduce(A::default, &outer_fold)
    }

    /// Maps and folds in parallel the items returned by an iterator.
    ///
    /// This method is the most generic one, making it possible to specify
    /// different functions for the inner and outer fold so that the return
    /// type of the map function can be different from the type of the fold
    /// accumulator.
    ///
    /// If you need to process items in the order in which they are emitted,
    /// consider using [`par_map_fold_ord_with`] instead.
    ///
    /// Moreover, you can pass an init value for the map function that will
    /// be cloned as needed.
    ///
    /// Each thread folds the results it computes with `inner_fold`, starting
    /// from `A::default()`; the resulting accumulators are then folded
    /// together with `outer_fold`. Note that `A::default()` must act as an
    /// identity for both fold functions, as it will be used as initial value
    /// an unspecified number of times.
    ///
    /// # Arguments
    ///
    /// * `map_init` - an init value for the map function; it will be cloned
    ///   as needed.
    ///
    /// * `map` - a function that maps an item to a result.
    ///
    /// * `inner_fold` - a function that folds the results of the map function.
    ///
    /// * `outer_fold` - a function that folds the results of the inner fold.
    ///
    /// [`par_map_fold_ord_with`]: ParMapFold::par_map_fold_ord_with
    #[inline(always)]
    fn par_map_fold2_with<
        T: Clone + Send,
        R: Send,
        M: Fn(&mut T, Self::Item) -> R + Send + Sync,
        A: Send + Default,
        IF: Fn(A, R) -> A + Sync,
        OF: Fn(A, A) -> A + Sync,
    >(
        &mut self,
        map_init: T,
        map: M,
        inner_fold: IF,
        outer_fold: OF,
    ) -> A {
        self.par_bridge()
            .map_with(map_init, map)
            .fold(A::default, &inner_fold)
            .reduce(A::default, &outer_fold)
    }

    /// Maps in parallel and folds in order the items returned by an iterator.
    ///
    /// This method is a simplified convenience version of
    /// [`par_map_fold_ord_with`] that does not provide an init value for the
    /// map function.
    ///
    /// If you don't need the order guarantee, consider using
    /// [`par_map_fold`] instead.
    ///
    /// # Arguments
    ///
    /// * `map` - a function that maps an item to a result.
    ///
    /// * `fold_init` - the initial value for the fold accumulator.
    ///
    /// * `fold` - a function that folds the results of the map function,
    ///   called in the original iterator order.
    ///
    /// [`par_map_fold_ord_with`]: ParMapFold::par_map_fold_ord_with
    /// [`par_map_fold`]: ParMapFold::par_map_fold
    #[inline(always)]
    fn par_map_fold_ord<
        R: Send,
        A: Send,
        M: Fn(Self::Item) -> R + Send + Sync,
        F: FnMut(A, R) -> A + Send,
    >(
        &mut self,
        map: M,
        fold_init: A,
        fold: F,
    ) -> A {
        self.par_map_fold_ord_with((), |_, i| map(i), fold_init, fold)
    }

    /// Maps in parallel and folds in order the items returned by an iterator.
    ///
    /// Items are mapped in parallel, and the results are folded one at a
    /// time in the original iterator order. A [`VecDeque`]-based reorder
    /// buffer is used to reassemble results.
    ///
    /// The fold function is called by one thread at a time, without holding
    /// any lock: a thread that completes a result while another thread is
    /// folding just leaves the result in the buffer and goes on mapping. Thus,
    /// the fold function can be expensive (e.g., it can perform I/O) without
    /// blocking the map function.
    ///
    /// The buffer is bounded: it contains only results whose index is less
    /// than eight times the number of threads away from the index of the next
    /// result to fold, and a thread with a result that does not fit waits.
    /// Thus, if the fold function does not keep up, or if an item is much
    /// slower to map than the following ones, the other threads will wait
    /// instead of accumulating results: besides the results in the buffer,
    /// there is at most one result for each waiting thread.
    ///
    /// If the map or the fold function panics, the panic is propagated to the
    /// caller, and the threads stop taking items from the iterator.
    ///
    /// If you don't need the order guarantee, consider using
    /// [`par_map_fold_with`] instead.
    ///
    /// # Arguments
    ///
    /// * `map_init` - an init value for the map function; it will be cloned
    ///   as needed.
    ///
    /// * `map` - a function that maps an item to a result.
    ///
    /// * `fold_init` - the initial value for the fold accumulator.
    ///
    /// * `fold` - a function that folds the results of the map function,
    ///   called in the original iterator order.
    ///
    /// [`par_map_fold_with`]: ParMapFold::par_map_fold_with
    fn par_map_fold_ord_with<
        T: Clone + Send,
        R: Send,
        A: Send,
        M: Fn(&mut T, Self::Item) -> R + Send + Sync,
        F: FnMut(A, R) -> A + Send,
    >(
        &mut self,
        map_init: T,
        map: M,
        fold_init: A,
        fold: F,
    ) -> A {
        /// The reorder buffer and, when no thread is folding, the accumulator
        /// and the fold function.
        struct State<A, R, F> {
            /// The index of the next result to fold.
            next: usize,
            /// The results that cannot be folded yet; the result of index
            /// `next + i` is at position `i`.
            buffer: VecDeque<Option<R>>,
            /// The number of threads waiting for their result to fit in the
            /// buffer.
            num_waiting: usize,
            /// The accumulator and the fold function; `None` while a thread
            /// is folding.
            folder: Option<(A, F)>,
            /// Whether the fold function panicked.
            panicked: bool,
        }

        /// Calls a function when dropped during unwinding.
        struct OnUnwind<G: Fn()>(G);

        impl<G: Fn()> Drop for OnUnwind<G> {
            fn drop(&mut self) {
                if std::thread::panicking() {
                    (self.0)();
                }
            }
        }

        // The buffer contains only results whose index is less than `window`
        // away from the index of the next result to fold: a thread with a
        // result that does not fit waits. The waiting threads are woken up
        // every `wake_every` folded results, and when a thread stops folding
        let wake_every = rayon::current_num_threads();
        let window = 8 * wake_every;

        let state = Mutex::new(State {
            next: 0,
            buffer: VecDeque::new(),
            num_waiting: 0,
            folder: Some((fold_init, fold)),
            panicked: false,
        });
        let folded = Condvar::new();

        self.enumerate()
            .par_bridge()
            // Without the fuse, after a panic the other threads would map
            // all remaining items
            .panic_fuse()
            .for_each_with(map_init, |init, (idx, val)| {
                // If the map or the fold function panics, the result that
                // the other threads might be waiting for will never be
                // folded, so they must be woken up. The lock is taken when
                // this thread has already released it, as this value is
                // declared before any guard
                let _on_unwind = OnUnwind(|| {
                    state
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .panicked = true;
                    folded.notify_all();
                });
                let result = map(init, val);
                let mut guard = state.lock().unwrap();
                // The thread with the next result to fold never waits, so
                // there is always a thread that can make the others proceed
                if idx - guard.next >= window {
                    guard.num_waiting += 1;
                    while !guard.panicked && idx - guard.next >= window {
                        guard = folded.wait(guard).unwrap();
                    }
                    guard.num_waiting -= 1;
                }
                if guard.panicked {
                    return;
                }
                let offset = idx - guard.next;
                if offset >= guard.buffer.len() {
                    guard.buffer.resize_with(offset + 1, || None);
                }
                guard.buffer[offset] = Some(result);
                let Some((mut acc, mut fold)) = guard.folder.take() else {
                    // The thread that is folding will find the result in the
                    // buffer, as taking the accumulator and looking at the
                    // buffer happen under the same lock
                    return;
                };
                // Folds, without holding the lock, all results that are ready
                while let Some(Some(result)) = guard.buffer.front_mut().map(Option::take) {
                    guard.buffer.pop_front();
                    guard.next += 1;
                    if guard.num_waiting != 0 && guard.next % wake_every == 0 {
                        folded.notify_all();
                    }
                    drop(guard);
                    acc = fold(acc, result);
                    guard = state.lock().unwrap();
                }
                guard.folder = Some((acc, fold));
                if guard.num_waiting != 0 {
                    folded.notify_all();
                }
            });

        state.into_inner().unwrap().folder.unwrap().0
    }
}

impl<I: Iterator + Send> ParMapFold for I where I::Item: Send {}
