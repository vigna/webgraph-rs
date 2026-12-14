/*
 * SPDX-FileCopyrightText: 2025 Tommaso Fontana
 * SPDX-FileCopyrightText: 2025 Inria
 * SPDX-FileCopyrightText: 2025 Sebastiano Vigna
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

use rayon::iter::{ParallelBridge, ParallelIterator};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};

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
/// The unordered methods of this trait are thin layers over Rayon's
/// [`par_bridge`](ParallelBridge::par_bridge), which provides the behavior
/// described above; the ordered methods provide the same behavior with tasks
/// spawned in a [Rayon scope](rayon::in_place_scope). In both cases the
/// iterator is protected by a lock, and [`next`](Iterator::next) is called
/// while holding the lock. Thus, the cost of emitting an item should be
/// negligible with respect to the cost of processing it; this is the case,
/// for example, when items are ranges of nodes. Moreover, `next` must not use
/// Rayon in the same pool: a thread waiting for the lock might hold, further
/// down its stack, a job that the thread calling `next` waits for.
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
    /// Note that `R::default()` must act as an identity for the fold
    /// function, as it will be used as initial value an unspecified number
    /// of times.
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
    /// The buffer is bounded: an item is taken from the iterator only if its
    /// index is less than eight times the number of threads away from the
    /// index of the next result to fold. Thus, if the fold function does not
    /// keep up, or if an item is much slower to map than the following ones,
    /// the threads stop taking items instead of accumulating results, and
    /// they go back to the other jobs of the pool until the fold function
    /// catches up.
    ///
    /// No thread ever waits for another one, except to take an item from the
    /// iterator or to clone the initial value of the map function, which each
    /// task does once, so the map and the fold function can use Rayon in the
    /// same pool (e.g., with a parallel iterator, or with a nested call to this
    /// method).
    ///
    /// If the map or the fold function panics, the panic is propagated to the
    /// caller, and the threads stop taking items from the iterator, except
    /// for the items they had already reserved.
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
        let num_threads = rayon::current_num_threads();
        let shared = OrdShared {
            iter: Mutex::new((self, 0, false)),
            in_next: (0..num_threads).map(|_| AtomicBool::new(false)).collect(),
            map_init: Mutex::new(map_init),
            map,
            num_threads,
            window: 8 * num_threads,
            state: Mutex::new(OrdState {
                next: 0,
                reserved: 0,
                buffer: VecDeque::new(),
                active: num_threads,
                starting: num_threads,
                folder: Some((fold_init, fold)),
                panicked: false,
                exhausted: false,
            }),
        };
        rayon::in_place_scope(|scope| {
            for _ in 0..num_threads {
                let shared = &shared;
                scope.spawn(move |scope| shared.run(scope));
            }
        });
        shared
            .state
            .into_inner()
            .unwrap_or_else(PoisonError::into_inner)
            .folder
            .expect("the fold function did not return")
            .0
    }
}

impl<I: Iterator + Send> ParMapFold for I where I::Item: Send {}

/// Calls a function when dropped during unwinding, unless the thread was
/// already unwinding when the structure was created.
///
/// A task might run on a thread that is unwinding from a panic that will be
/// caught (e.g., in a destructor that runs Rayon jobs): its completing
/// normally must not be taken for a panic. A task that started during
/// unwinding cannot panic itself, as a panic during unwinding aborts.
struct OnUnwind<G: Fn()> {
    on_unwind: G,
    was_panicking: bool,
}

impl<G: Fn()> OnUnwind<G> {
    fn new(on_unwind: G) -> Self {
        Self {
            on_unwind,
            was_panicking: std::thread::panicking(),
        }
    }
}

impl<G: Fn()> Drop for OnUnwind<G> {
    fn drop(&mut self) {
        if std::thread::panicking() && !self.was_panicking {
            (self.on_unwind)();
        }
    }
}

/// The reorder buffer of the ordered methods and, when no task is folding,
/// the accumulator and the fold function.
struct OrdState<A, R, F> {
    /// The index of the next result to fold.
    next: usize,
    /// The number of items taken, or about to be taken, from the iterator.
    reserved: usize,
    /// The results that cannot be folded yet; the result of index `next + i`
    /// is at position `i`.
    buffer: VecDeque<Option<R>>,
    /// The number of tasks that have been spawned and have not exited.
    active: usize,
    /// The number of tasks that have been spawned and have not tried yet to
    /// reserve an item.
    starting: usize,
    /// The accumulator and the fold function; `None` while a task is folding.
    folder: Option<(A, F)>,
    /// Whether the map or the fold function panicked.
    panicked: bool,
    /// Whether the iterator returned `None` (a copy of the flag protected by
    /// the lock on the iterator, to stop reserving items).
    exhausted: bool,
}

/// The state shared by the tasks of the ordered methods.
///
/// Each task loops: it reserves the next item if its index is less than
/// `window` away from that of the next result to fold, takes it from the
/// iterator, maps it, puts the result in the buffer and, if no task is
/// folding, folds all the results that are ready. A task that cannot reserve
/// an item exits instead of waiting, and the tasks are spawned again when the
/// window advances.
///
/// No task ever waits for another one: a task might run on a thread on top of
/// a job stolen from another task (e.g., if the map function uses Rayon), and
/// waiting would then block that job, too, possibly forever.
struct OrdShared<'a, I: Iterator + ?Sized, T, R, A, M, F> {
    /// The iterator, the index of the next item it will return, and whether
    /// it returned `None`: tasks that reserved an item before that must not
    /// call `next` again, as the iterator might not be fused.
    iter: Mutex<(&'a mut I, usize, bool)>,
    /// For each thread of the pool, whether it is calling `next` on the
    /// iterator. If `next` uses Rayon, which the documentation forbids, the
    /// thread might run a task, which must not try to take the lock on the
    /// iterator; as in Rayon's `par_bridge`, this avoids only the deadlocks
    /// within a thread.
    in_next: Box<[AtomicBool]>,
    /// The init value for the map function, cloned by each task.
    map_init: Mutex<T>,
    map: M,
    /// The number of tasks to keep active.
    num_threads: usize,
    /// The maximum distance between the index of the next result to fold and
    /// that of an item being taken.
    window: usize,
    state: Mutex<OrdState<A, R, F>>,
}

impl<'a, I, T, R, A, M, F> OrdShared<'a, I, T, R, A, M, F>
where
    I: Iterator + Send + ?Sized,
    I::Item: Send,
    T: Clone + Send,
    R: Send,
    A: Send,
    M: Fn(&mut T, I::Item) -> R + Send + Sync,
    F: FnMut(A, R) -> A + Send,
{
    fn lock_state(&self) -> MutexGuard<'_, OrdState<A, R, F>> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Returns the flag telling whether the current thread is calling `next`.
    fn in_next(&self) -> Option<&AtomicBool> {
        rayon::current_thread_index().map(|i| &self.in_next[i % self.in_next.len()])
    }

    /// Spawns tasks until `num_threads` are active, if there are items that
    /// can be taken.
    ///
    /// The tasks that are starting will take some of the items that can be
    /// taken: spawning more tasks than items would make most of them exit
    /// immediately, at every item folded when the fold function is slower than
    /// the map function.
    fn refill<'s>(&'s self, state: &mut OrdState<A, R, F>, scope: &rayon::Scope<'s>) {
        while state.active < self.num_threads
            && !state.panicked
            && !state.exhausted
            && state.reserved - state.next + state.starting < self.window
        {
            state.active += 1;
            state.starting += 1;
            scope.spawn(move |scope| self.run(scope));
        }
    }

    /// The loop of a task.
    fn run<'s>(&'s self, scope: &rayon::Scope<'s>) {
        if self
            .in_next()
            .is_some_and(|flag| flag.load(Ordering::Relaxed))
        {
            // This thread is calling next() further down its stack, and holds
            // the lock on the iterator: the task that is calling it will go
            // on taking items
            let mut state = self.lock_state();
            state.active -= 1;
            state.starting -= 1;
            return;
        }
        // If the map or the fold function panics, the other tasks must stop
        let _on_unwind = OnUnwind::new(|| self.lock_state().panicked = true);
        let mut init = self
            .map_init
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let mut starting = true;
        loop {
            {
                let mut state = self.lock_state();
                if starting {
                    state.starting -= 1;
                    starting = false;
                }
                if state.panicked || state.exhausted || state.reserved - state.next >= self.window {
                    state.active -= 1;
                    return;
                }
                state.reserved += 1;
                self.refill(&mut state, scope);
            }

            // Items are numbered in the order in which they are taken
            let item = {
                let Ok(mut iter) = self.iter.lock() else {
                    // The iterator panicked in another task
                    let mut state = self.lock_state();
                    state.panicked = true;
                    state.active -= 1;
                    return;
                };
                if iter.2 {
                    None
                } else {
                    let in_next = self.in_next();
                    in_next.inspect(|flag| flag.store(true, Ordering::Relaxed));
                    let item = iter.0.next();
                    in_next.inspect(|flag| flag.store(false, Ordering::Relaxed));
                    iter.2 = item.is_none();
                    item.map(|item| {
                        iter.1 += 1;
                        (iter.1 - 1, item)
                    })
                }
            };
            let Some((idx, item)) = item else {
                let mut state = self.lock_state();
                state.exhausted = true;
                state.reserved -= 1;
                state.active -= 1;
                return;
            };

            let result = (self.map)(&mut init, item);

            let mut state = self.lock_state();
            if state.panicked {
                state.active -= 1;
                return;
            }
            let offset = idx - state.next;
            if offset >= state.buffer.len() {
                state.buffer.resize_with(offset + 1, || None);
            }
            state.buffer[offset] = Some(result);
            // If another task is folding, it will find the result in the
            // buffer, as taking the accumulator and looking at the buffer
            // happen under the same lock
            if let Some((mut acc, mut fold)) = state.folder.take() {
                // Folds, without holding the lock, all results that are ready
                while let Some(Some(result)) = state.buffer.front_mut().map(Option::take) {
                    state.buffer.pop_front();
                    state.next += 1;
                    self.refill(&mut state, scope);
                    drop(state);
                    acc = fold(acc, result);
                    state = self.lock_state();
                }
                state.folder = Some((acc, fold));
            }
        }
    }
}
