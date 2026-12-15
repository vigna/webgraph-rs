/*
 * SPDX-FileCopyrightText: 2026 Sebastiano Vigna
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

//! Tests for the threads used by [`ParMapFold`] and for the order in which
//! items are taken from the iterator.

use anyhow::Result;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;
use webgraph::traits::par_map_fold::ParMapFold;

const THREAD_NAME_PREFIX: &str = "par-map-fold-test-";

/// Builds a Rayon pool whose threads can be recognized by name.
fn named_pool(num_threads: usize) -> Result<rayon::ThreadPool> {
    Ok(rayon::ThreadPoolBuilder::new()
        .num_threads(num_threads)
        .thread_name(|i| format!("{THREAD_NAME_PREFIX}{i}"))
        .build()?)
}

/// Returns whether the current thread belongs to a pool built by
/// [`named_pool`].
fn in_named_pool() -> bool {
    std::thread::current()
        .name()
        .is_some_and(|name| name.starts_with(THREAD_NAME_PREFIX))
}

/// An iterator on a range counting the items it has returned.
struct CountingIter<'a> {
    range: std::ops::Range<usize>,
    taken: &'a AtomicUsize,
}

impl Iterator for CountingIter<'_> {
    type Item = usize;

    fn next(&mut self) -> Option<usize> {
        let item = self.range.next()?;
        self.taken.fetch_add(1, Ordering::SeqCst);
        Some(item)
    }
}

/// Keeps track of the maximum number of items taken from a [`CountingIter`]
/// and not yet processed.
#[derive(Default)]
struct Pending {
    taken: AtomicUsize,
    done: AtomicUsize,
    max: AtomicUsize,
}

impl Pending {
    fn iter(&self, n: usize) -> CountingIter<'_> {
        CountingIter {
            range: 0..n,
            taken: &self.taken,
        }
    }

    /// Simulates the processing of an item.
    fn process(&self) {
        // Reading `taken` first can only underestimate the number of
        // pending items, so the test cannot fail spuriously.
        let taken = self.taken.load(Ordering::SeqCst);
        let done = self.done.load(Ordering::SeqCst);
        self.max
            .fetch_max(taken.saturating_sub(done), Ordering::SeqCst);
        std::thread::sleep(Duration::from_millis(1));
        self.done.fetch_add(1, Ordering::SeqCst);
    }

    fn max(&self) -> usize {
        self.max.load(Ordering::SeqCst)
    }
}

/// Checks that the unordered methods take an item from the iterator only
/// when a thread is ready to process it, so that the items being processed
/// are consecutive.
#[test]
fn test_par_map_fold_no_read_ahead() -> Result<()> {
    const NUM_THREADS: usize = 4;
    const N: usize = 200;
    let pool = named_pool(NUM_THREADS)?;
    let pending = Pending::default();
    let sum = pool.install(|| {
        pending.iter(N).par_map_fold(
            |x| {
                pending.process();
                x
            },
            |a, b| a + b,
        )
    });
    assert_eq!(sum, N * (N - 1) / 2);
    assert!(
        pending.max() <= NUM_THREADS,
        "{} items pending with {NUM_THREADS} threads",
        pending.max()
    );
    Ok(())
}

/// Checks that the ordered methods take an item from the iterator only when
/// a thread is ready to process it, so that the items being processed are
/// consecutive.
#[test]
fn test_par_map_fold_ord_no_read_ahead() -> Result<()> {
    const NUM_THREADS: usize = 4;
    const N: usize = 200;
    let pool = named_pool(NUM_THREADS)?;
    let pending = Pending::default();
    let result = pool.install(|| {
        pending.iter(N).par_map_fold_ord(
            |x| {
                pending.process();
                x
            },
            Vec::new(),
            |mut acc, x| {
                acc.push(x);
                acc
            },
        )
    });
    assert_eq!(result, (0..N).collect::<Vec<_>>());
    assert!(
        pending.max() <= NUM_THREADS,
        "{} items pending with {NUM_THREADS} threads",
        pending.max()
    );
    Ok(())
}

/// An iterator returning `None` once, after `n` items, and then items again,
/// counting the calls to `next`.
struct NotFused<'a> {
    n: usize,
    calls: &'a AtomicUsize,
}

impl Iterator for NotFused<'_> {
    type Item = usize;

    fn next(&mut self) -> Option<usize> {
        // Gives the other threads the time to wait for the lock
        std::thread::sleep(Duration::from_micros(100));
        let call = self.calls.fetch_add(1, Ordering::Relaxed);
        (call != self.n).then_some(call)
    }
}

/// Checks that the ordered methods stop calling `next` when the iterator
/// returns `None`, as a `for` loop does.
#[test]
fn test_par_map_fold_ord_not_fused() -> Result<()> {
    const NUM_THREADS: usize = 8;
    const N: usize = 50;
    let pool = named_pool(NUM_THREADS)?;
    for _ in 0..5 {
        let calls = AtomicUsize::new(0);
        let result = pool.install(|| {
            NotFused {
                n: N,
                calls: &calls,
            }
            .par_map_fold_ord(
                |x| x,
                Vec::new(),
                |mut acc, x| {
                    acc.push(x);
                    acc
                },
            )
        });
        assert_eq!(result, (0..N).collect::<Vec<_>>());
        assert_eq!(calls.load(Ordering::Relaxed), N + 1);
    }
    Ok(())
}

/// Checks that the ordered methods map and fold in the pool of the caller.
#[test]
fn test_par_map_fold_ord_current_pool() -> Result<()> {
    const N: usize = 200;
    let pool = named_pool(4)?;
    let outside = AtomicBool::new(false);
    let result = pool.install(|| {
        (0..N).par_map_fold_ord(
            |x| {
                outside.fetch_or(!in_named_pool(), Ordering::Relaxed);
                x
            },
            Vec::new(),
            |mut acc, x| {
                outside.fetch_or(!in_named_pool(), Ordering::Relaxed);
                acc.push(x);
                acc
            },
        )
    });
    assert_eq!(result, (0..N).collect::<Vec<_>>());
    assert!(!outside.load(Ordering::Relaxed));
    Ok(())
}

/// Checks that the ordered methods work in a one-thread pool, using only its
/// thread.
#[test]
fn test_par_map_fold_ord_single_thread_pool() -> Result<()> {
    const N: usize = 100;
    let pool = named_pool(1)?;
    let outside = AtomicBool::new(false);
    let result = pool.install(|| {
        (0..N).par_map_fold_ord_with(
            10,
            |offset, x| {
                outside.fetch_or(!in_named_pool(), Ordering::Relaxed);
                x + *offset
            },
            Vec::new(),
            |mut acc, x| {
                outside.fetch_or(!in_named_pool(), Ordering::Relaxed);
                acc.push(x);
                acc
            },
        )
    });
    assert_eq!(result, (10..N + 10).collect::<Vec<_>>());
    assert!(!outside.load(Ordering::Relaxed));
    Ok(())
}

/// Checks that when the fold function of the ordered methods is slower than
/// the map function the results waiting to be folded do not pile up.
#[test]
fn test_par_map_fold_ord_backpressure() -> Result<()> {
    const NUM_THREADS: usize = 4;
    const N: usize = 400;
    let pool = named_pool(NUM_THREADS)?;
    let mapped = AtomicUsize::new(0);
    let mut folded = 0;
    let mut max_waiting = 0;
    let result = pool.install(|| {
        (0..N).par_map_fold_ord(
            |x| {
                mapped.fetch_add(1, Ordering::SeqCst);
                x
            },
            Vec::new(),
            |mut acc, x| {
                max_waiting = max_waiting.max(mapped.load(Ordering::SeqCst) - folded);
                std::thread::sleep(Duration::from_millis(1));
                folded += 1;
                acc.push(x);
                acc
            },
        )
    });
    assert_eq!(result, (0..N).collect::<Vec<_>>());
    // The results that fit in the window, plus one in the hands of each
    // thread, with some slack
    assert!(
        max_waiting <= 10 * NUM_THREADS,
        "{max_waiting} results waiting to be folded with {NUM_THREADS} threads"
    );
    Ok(())
}

/// Checks that the results waiting for an item that is slow to map are
/// bounded: in the meantime, the other threads cannot map all the remaining
/// items.
#[test]
fn test_par_map_fold_ord_slow_item() -> Result<()> {
    const NUM_THREADS: usize = 4;
    const N: usize = 1000;
    let pool = named_pool(NUM_THREADS)?;
    let mapped = AtomicUsize::new(0);
    let mapped_behind_first = AtomicUsize::new(0);
    let result = pool.install(|| {
        (0..N).par_map_fold_ord(
            |x| {
                if x == 0 {
                    // Gives the other threads the time to map all items
                    std::thread::sleep(Duration::from_millis(200));
                    mapped_behind_first.store(mapped.load(Ordering::SeqCst), Ordering::SeqCst);
                } else {
                    mapped.fetch_add(1, Ordering::SeqCst);
                }
                x
            },
            Vec::new(),
            |mut acc, x| {
                acc.push(x);
                acc
            },
        )
    });
    assert_eq!(result, (0..N).collect::<Vec<_>>());
    // The results that fit in the window, plus one in the hands of each
    // other thread
    let mapped_behind_first = mapped_behind_first.into_inner();
    assert!(
        mapped_behind_first <= 9 * NUM_THREADS,
        "{mapped_behind_first} items mapped behind the first one with {NUM_THREADS} threads"
    );
    Ok(())
}

/// Checks that a panic in the fold function of the ordered methods reaches
/// the caller, even when other results are in the buffer waiting to be
/// folded, and that the remaining items are not mapped.
#[test]
fn test_par_map_fold_ord_fold_panic() -> Result<()> {
    const NUM_THREADS: usize = 4;
    const N: usize = 100_000;
    let pool = named_pool(NUM_THREADS)?;
    let (tx, rx) = std::sync::mpsc::channel();
    // We use a helper thread so that a regression fails instead of hanging
    // the suite
    let handle = std::thread::spawn(move || {
        let mapped = AtomicUsize::new(0);
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            pool.install(|| {
                (0..N).par_map_fold_ord(
                    |x| {
                        mapped.fetch_add(1, Ordering::SeqCst);
                        x
                    },
                    0,
                    |acc, x| {
                        // Gives the other threads the time to fill the buffer
                        std::thread::sleep(Duration::from_millis(1));
                        assert!(x < 20, "expected panic");
                        acc + x
                    },
                )
            })
        }));
        let _ = tx.send((result.is_err(), mapped.into_inner()));
    });
    let (panicked, mapped) = rx
        .recv_timeout(Duration::from_secs(60))
        .map_err(|_| anyhow::anyhow!("par_map_fold_ord hung after a panic in the fold function"))?;
    handle
        .join()
        .map_err(|_| anyhow::anyhow!("the helper thread panicked"))?;
    assert!(panicked);
    assert!(mapped < N, "all items were mapped");
    Ok(())
}

/// Tries to run a pending Rayon job when dropped.
struct YieldOnDrop;

impl Drop for YieldOnDrop {
    fn drop(&mut self) {
        for _ in 0..1000 {
            if rayon::yield_now() == Some(rayon::Yield::Executed) {
                break;
            }
        }
    }
}

/// Checks that the ordered methods fold all items when a task completes
/// normally on a thread that is unwinding from a panic that is caught by the
/// map function (here, because a destructor runs Rayon jobs).
#[test]
#[cfg_attr(miri, ignore)]
fn test_par_map_fold_ord_task_during_unwinding() -> Result<()> {
    const N: usize = 1000;
    let pool = named_pool(2)?;
    for _ in 0..50 {
        let count = pool.install(|| {
            (0..N).par_map_fold_ord(
                |x| {
                    if x == 0 {
                        let _ = std::panic::catch_unwind(|| {
                            let _guard = YieldOnDrop;
                            panic!("caught in the map function");
                        });
                    }
                    x
                },
                0,
                |count, _| count + 1,
            )
        });
        assert_eq!(count, N);
    }
    Ok(())
}

/// Checks that a panic in the map function of the ordered methods reaches
/// the caller even when the results of the following items are in the
/// buffer, waiting for the result of the item whose mapping panics.
#[test]
fn test_par_map_fold_ord_map_panic() -> Result<()> {
    const NUM_THREADS: usize = 4;
    const N: usize = 1000;
    let pool = named_pool(NUM_THREADS)?;
    let (tx, rx) = std::sync::mpsc::channel();
    // We use a helper thread so that a regression fails instead of hanging
    // the suite
    let handle = std::thread::spawn(move || {
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            pool.install(|| {
                (0..N).par_map_fold_ord(
                    |x| {
                        if x == 0 {
                            // Gives the other threads the time to fill the
                            // buffer
                            std::thread::sleep(Duration::from_millis(100));
                            panic!("expected panic");
                        }
                        x
                    },
                    0,
                    |acc, x| acc + x,
                )
            })
        }));
        let _ = tx.send(result.is_err());
    });
    let panicked = rx
        .recv_timeout(Duration::from_secs(20))
        .map_err(|_| anyhow::anyhow!("par_map_fold_ord hung after a panic in the map function"))?;
    handle
        .join()
        .map_err(|_| anyhow::anyhow!("the helper thread panicked"))?;
    assert!(panicked);
    Ok(())
}

/// Checks that the unordered methods work in a one-thread pool, where the
/// caller is the only thread.
#[test]
fn test_par_map_fold_single_thread_pool() -> Result<()> {
    const N: usize = 100;
    let pool = named_pool(1)?;
    let (tx, rx) = std::sync::mpsc::channel();
    // We use a helper thread so that a regression fails instead of hanging
    // the suite
    let handle = std::thread::spawn(move || {
        let sum = pool.install(|| (0..N).par_map_fold(|x| x, |a, b| a + b));
        let _ = tx.send(sum);
    });
    let sum = rx
        .recv_timeout(Duration::from_secs(60))
        .map_err(|_| anyhow::anyhow!("par_map_fold hung in a one-thread pool"))?;
    handle
        .join()
        .map_err(|_| anyhow::anyhow!("the helper thread panicked"))?;
    assert_eq!(sum, N * (N - 1) / 2);
    Ok(())
}

/// Spins for a time depending on `n`, so that the parallel iterators of the
/// tests below split their work and the threads steal from each other.
fn spin(n: u64) -> u64 {
    (0..n % 5000).fold(0, |acc, i| acc.wrapping_add(std::hint::black_box(i)))
}

/// Runs `f` in a helper thread, failing if it does not return within
/// `secs` seconds, so that a deadlock fails instead of hanging the suite.
fn with_timeout<T: Send + 'static>(
    secs: u64,
    what: &str,
    f: impl FnOnce() -> T + Send + 'static,
) -> Result<T> {
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx.send(f());
    });
    rx.recv_timeout(Duration::from_secs(secs))
        .map_err(|_| anyhow::anyhow!("par_map_fold_ord hung: {what}"))
}

/// Checks that the ordered methods do not deadlock when the map function uses
/// Rayon in the same pool: a thread that steals a job of the map function of
/// another thread might take an item of the ordered method on top of it.
#[test]
#[cfg_attr(any(miri, not(feature = "slow_tests")), ignore)]
fn test_par_map_fold_ord_nested_rayon_in_map() -> Result<()> {
    use rayon::prelude::*;
    const N: u64 = 200;
    for num_threads in [8, 16] {
        let pool = named_pool(num_threads)?;
        let result = with_timeout(300, "Rayon in the map function", move || {
            pool.install(|| {
                (0..20)
                    .map(|_| {
                        (0..N).par_map_fold_ord(
                            |i| {
                                (0..N)
                                    .into_par_iter()
                                    .map(|x| {
                                        spin(x * 7919 + i * 31);
                                        x
                                    })
                                    .sum::<u64>()
                            },
                            0,
                            |acc, x| acc + x,
                        )
                    })
                    .collect::<Vec<_>>()
            })
        })?;
        assert!(result.iter().all(|&r| r == N * N * (N - 1) / 2));
    }
    Ok(())
}

/// Checks that the ordered methods do not deadlock when the fold function
/// uses Rayon in the same pool.
#[test]
#[cfg_attr(any(miri, not(feature = "slow_tests")), ignore)]
fn test_par_map_fold_ord_nested_rayon_in_fold() -> Result<()> {
    use rayon::prelude::*;
    const N: u64 = 200;
    for num_threads in [8, 16] {
        let pool = named_pool(num_threads)?;
        let result = with_timeout(300, "Rayon in the fold function", move || {
            pool.install(|| {
                (0..20)
                    .map(|_| {
                        (0..N).par_map_fold_ord(
                            |i| {
                                spin(i * 7919);
                                i
                            },
                            0,
                            |acc, i| {
                                acc + (0..N)
                                    .into_par_iter()
                                    .map(|x| {
                                        spin(x * 31 + i);
                                        x
                                    })
                                    .sum::<u64>()
                            },
                        )
                    })
                    .collect::<Vec<_>>()
            })
        })?;
        assert!(result.iter().all(|&r| r == N * N * (N - 1) / 2));
    }
    Ok(())
}

/// Checks that the ordered methods do not deadlock when the map function
/// itself uses the ordered methods in the same pool.
#[test]
#[cfg_attr(miri, ignore)]
fn test_par_map_fold_ord_nested_ord() -> Result<()> {
    const N: u64 = 100;
    for num_threads in [8, 16] {
        let pool = named_pool(num_threads)?;
        let result = with_timeout(60, "nested ordered methods", move || {
            pool.install(|| {
                (0..5)
                    .map(|_| {
                        (0..N).par_map_fold_ord(
                            |i| {
                                (0..N).par_map_fold_ord(
                                    |x| {
                                        spin(x * 7919 + i * 31);
                                        x
                                    },
                                    0,
                                    |acc, x| acc + x,
                                )
                            },
                            0,
                            |acc, x| acc + x,
                        )
                    })
                    .collect::<Vec<_>>()
            })
        })?;
        assert!(result.iter().all(|&r| r == N * N * (N - 1) / 2));
    }
    Ok(())
}
