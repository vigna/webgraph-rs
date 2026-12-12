/*
 * SPDX-FileCopyrightText: 2026 Sebastiano Vigna
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

#![cfg(not(miri))]

use rand::{RngExt, SeedableRng, rngs::SmallRng};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use webgraph::utils::{par_sort_batch, sort_batch};

thread_local! {
    /// The size of the largest block of memory requested by this thread.
    static LARGEST: Cell<usize> = const { Cell::new(0) };
}

/// The system allocator, recording for each thread the size of the largest
/// block of memory it requested.
struct Recording;

impl Recording {
    fn record(size: usize) {
        let _ = LARGEST.try_with(|largest| largest.set(largest.get().max(size)));
    }
}

// SAFETY: all the methods delegate to the system allocator.
unsafe impl GlobalAlloc for Recording {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        Self::record(layout.size());
        // SAFETY: the caller upholds the contract of this method.
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        Self::record(layout.size());
        // SAFETY: the caller upholds the contract of this method.
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        Self::record(new_size);
        // SAFETY: the caller upholds the contract of this method.
        unsafe { System.realloc(ptr, layout, new_size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: the caller upholds the contract of this method.
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static RECORDING: Recording = Recording;

/// Returns a batch of `len` random triples with sources in
/// `[0 . . num_src)` and destinations in `[0 . . num_dst)`, each labeled by its
/// position; if there are at least two triples, the first one contains the
/// largest source and the second one the largest destination.
fn random_batch(
    len: usize,
    num_src: usize,
    num_dst: usize,
    seed: u64,
) -> Vec<((usize, usize), u32)> {
    let mut rng = SmallRng::seed_from_u64(seed);
    let mut batch: Vec<_> = (0..len)
        .map(|i| {
            (
                (rng.random_range(0..num_src), rng.random_range(0..num_dst)),
                i as u32,
            )
        })
        .collect();
    if len >= 2 {
        batch[0].0.0 = num_src - 1;
        batch[1].0.1 = num_dst - 1;
    }
    batch
}

/// Sorts a batch with both sorts and checks the results.
fn check_sorts(batch: Vec<((usize, usize), u32)>) {
    let mut sorted = batch.clone();
    sort_batch(&mut sorted);
    check_sorted(batch.clone(), sorted);
    let mut sorted = batch.clone();
    par_sort_batch(&mut sorted);
    check_sorted(batch, sorted);
}

/// Checks that `sorted` contains the triples of `batch` sorted by their pairs
/// of nodes.
fn check_sorted(mut batch: Vec<((usize, usize), u32)>, mut sorted: Vec<((usize, usize), u32)>) {
    assert!(sorted.is_sorted_by_key(|&(pair, _)| pair));
    // The sort is not stable: the two batches must contain the same triples
    batch.sort_unstable();
    sorted.sort_unstable();
    assert_eq!(batch, sorted);
}

/// Checks that both sorts order batches of every size class of the radix
/// sort, with few and with many repeated pairs.
#[test]
fn test_sort_batch() {
    for len in [0, 1, 2, 100, 129, 10_000, 300_000] {
        for num_nodes in [3, 1000, 1 << 20] {
            check_sorts(random_batch(len, num_nodes, num_nodes, len as u64));
        }
    }
}

/// Checks that both sorts order batches whose largest node needs each
/// possible number of bytes: the number of nodes is just below, at, and just
/// above each power of 256, and the largest node appears among the sources
/// only, among the destinations only, and among both.
#[test]
fn test_sort_batch_node_bytes() {
    let mut bounds = vec![1, 2, usize::MAX];
    for bytes in 1..size_of::<usize>() {
        let power = 1_usize << (8 * bytes);
        bounds.extend([power - 1, power, power + 1]);
    }
    for (seed, &num_nodes) in bounds.iter().enumerate() {
        let seed = seed as u64;
        for len in [100, 1000] {
            check_sorts(random_batch(len, num_nodes, num_nodes, seed));
            check_sorts(random_batch(len, num_nodes, num_nodes.min(3), seed));
            check_sorts(random_batch(len, num_nodes.min(3), num_nodes, seed));
        }
        // The size class sorted in place
        if num_nodes.is_power_of_two() {
            check_sorts(random_batch(250_000, num_nodes, num_nodes, seed));
        }
    }
}

/// Checks that the sort of a large batch with a single thread does not
/// request a scratch area of a size comparable to that of the batch.
#[test]
fn test_sort_batch_scratch() {
    let batch = random_batch(2_000_000, 1 << 20, 1 << 20, 0);
    let mut sorted = batch.clone();
    LARGEST.set(0);
    sort_batch(&mut sorted);
    let largest = LARGEST.get();
    check_sorted(batch, sorted.clone());
    assert!(
        largest < size_of_val(&*sorted) / 4,
        "The sort requested {} bytes for a batch of {} bytes",
        largest,
        size_of_val(&*sorted)
    );
}
