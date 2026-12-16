/*
 * SPDX-FileCopyrightText: 2023 Inria
 * SPDX-FileCopyrightText: 2023 Sebastiano Vigna
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

#![cfg(not(miri))]

mod common;

use anyhow::Result;
use common::{roundtrip, test_graph};
use dsi_bitstream::prelude::*;
use webgraph::graphs::bvgraph::check_offsets;
use webgraph::graphs::par_graphs::ParGraph;
use webgraph::prelude::*;

#[test]
fn test_par_bvcomp() -> Result<()> {
    common::init_logger();
    let basename = common::cnr_2000_basename();
    let graph = BvGraphSeq::with_basename(&basename)
        .endianness::<BE>()
        .load()?;
    let expected_size = basename.with_extension(GRAPH_EXTENSION).metadata()?.len();
    let (_dir, tmp_basename) = common::tmp_basename()?;

    for num_threads in 1..10 {
        log::info!("Testing with {num_threads} threads");
        rayon::ThreadPoolBuilder::new()
            .num_threads(num_threads)
            .build()?
            .install(|| BvComp::with_basename(&tmp_basename).par_comp::<BE, _>(&graph))?;

        let found_size = tmp_basename
            .with_extension(GRAPH_EXTENSION)
            .metadata()?
            .len();
        assert!(
            (found_size as f64) <= (expected_size as f64) * 1.2,
            "The compressed graph is too big: {found_size} > {expected_size}"
        );

        let comp_graph = BvGraphSeq::with_basename(&tmp_basename)
            .endianness::<BE>()
            .load()?;
        graph::eq(&graph, &comp_graph)?;
        assert!(check_offsets(&comp_graph, &tmp_basename)?);
    }

    Ok(())
}

#[test]
fn test_par_comp_empty_chunks_ok() -> Result<()> {
    // Regression: a valid IntoParLenders implementation with an empty
    // non-tail segment sent no message for it, and the ordered merge
    // silently wrote a truncated graph while stamping the full node count
    // in the properties. Empty segments are now reported explicitly and the
    // merge produces the full graph. Empty tail segments are benign.
    let graph = test_graph();
    for cutpoints in [vec![0, 0, 8], vec![0, 3, 3, 8], vec![0, 8, 8]] {
        let par_graph = ParGraph::with_cutpoints(graph.clone(), cutpoints);
        roundtrip::<BE>(&graph, |basename| {
            BvComp::with_basename(basename).par_comp::<BE, _>(&par_graph)
        })?;
    }
    Ok(())
}

/// Parallel lenders given by explicit lists of nodes and successors, which
/// might not respect the cutpoints.
struct ListLenders(Vec<Vec<(usize, Vec<usize>)>>, Vec<usize>);

impl IntoParLenders for ListLenders {
    type ParLender = lender::FromIter<std::vec::IntoIter<(usize, Vec<usize>)>>;

    fn into_par_lenders(self) -> (Box<[Self::ParLender]>, Box<[usize]>) {
        (
            self.0
                .into_iter()
                .map(|lists| lender::from_iter(lists.into_iter()))
                .collect(),
            self.1.into_boxed_slice(),
        )
    }
}

#[test]
fn test_par_comp_non_consecutive_nodes() -> Result<()> {
    // Regression: the nodes returned by a lender were checked only by the
    // first node, the last node and their number, so a lender returning the
    // nodes of its segment out of order went undetected (and the
    // compressors, which number the lists themselves, wrote the wrong
    // lists), and a lender returning a node smaller than its first node
    // overflowed a subtraction
    let cases = [
        // Out of order
        vec![vec![(0, vec![1]), (2, vec![]), (1, vec![0]), (3, vec![])]],
        // Repeated and skipped
        vec![vec![(0, vec![1]), (1, vec![]), (1, vec![0]), (3, vec![])]],
        // Smaller than the first node
        vec![
            vec![(0, vec![1]), (1, vec![])],
            vec![(2, vec![0]), (1, vec![])],
        ],
        // Adjacent lenders that do not respect the cutpoints
        vec![
            vec![(0, vec![1]), (1, vec![]), (2, vec![0])],
            vec![(3, vec![])],
        ],
    ];
    for lenders in cases {
        let cutpoints = if lenders.len() == 1 {
            vec![0, 4]
        } else {
            vec![0, 2, 4]
        };
        let (_dir, basename) = common::tmp_basename()?;
        let res = BvComp::with_basename(&basename)
            .par_comp::<BE, _>(ListLenders(lenders.clone(), cutpoints));
        let err = match res {
            Err(e) => e,
            Ok(_) => anyhow::bail!("expected error for {lenders:?}, got Ok"),
        };
        assert!(
            format!("{err:#}").contains("returned"),
            "unexpected error chain for {lenders:?}: {err:#}"
        );
    }

    // The sequential compressor ignored the nodes altogether
    let lender = || lender::from_iter([(0, vec![1]), (2, vec![0])].into_iter());
    let (_dir, basename) = common::tmp_basename()?;
    let res = BvComp::with_basename(&basename).comp_lender::<BE, _>(lender(), None);
    assert!(res.is_err());
    Ok(())
}

#[test]
fn test_par_comp_worker_error_propagates() -> Result<()> {
    use common::FailingStore;
    use std::marker::PhantomData;
    use std::path::Path;
    use webgraph::graphs::vec_graph::LabeledVecGraph;
    use webgraph::traits::StoreLabelsConf;
    // Regression: worker I/O and label-store failures were unwrapped inside
    // the rayon scope, panicking instead of returning the contextual error.
    struct FailingConf;
    impl StoreLabelsConf for FailingConf {
        type StoreLabels = FailingStore<u32>;
        type ConcatLabels = ();
        fn new_storage(
            &self,
            _labels_path: &Path,
            _offsets_path: &Path,
        ) -> Result<Self::StoreLabels> {
            Ok(FailingStore(PhantomData))
        }
        fn init_concat(&self, _labels_path: &Path, _offsets_path: &Path) -> Result<()> {
            Ok(())
        }
        fn label_serializer_name(&self) -> String {
            "()".into()
        }
    }

    let graph = LabeledVecGraph::from_arcs([((0, 1), 10u32), ((1, 2), 20)]);
    let (_dir, basename) = common::tmp_basename()?;
    let res = BvComp::with_basename(&basename).par_comp_labeled::<BE, _, _>(&graph, FailingConf);
    let err = match res {
        Err(e) => e,
        Ok(_) => anyhow::bail!("expected error, got Ok"),
    };
    assert!(
        format!("{err:#}").contains("label storage failed"),
        "unexpected error chain: {err:#}"
    );
    Ok(())
}

#[test]
fn test_par_comp_preserves_custom_tmp_dir() -> Result<()> {
    // Regression: cleanup used to remove_dir_all the caller-supplied
    // temporary directory, deleting any preexisting content.
    let graph = test_graph();
    let tmp = tempfile::tempdir()?;
    let custom = tmp.path().join("scratch");
    std::fs::create_dir_all(&custom)?;
    let sentinel = custom.join("sentinel.txt");
    std::fs::write(&sentinel, "keep me")?;
    roundtrip::<BE>(&graph, |basename| {
        BvComp::with_basename(basename)
            .tmp_dir(&custom)
            .par_comp::<BE, _>(&graph)
    })?;
    assert!(sentinel.exists(), "sentinel was removed");
    // The per-compression work subdirectory has been cleaned up.
    assert_eq!(
        std::fs::read_dir(&custom)?.count(),
        1,
        "leftover temporary entries in the custom dir"
    );
    Ok(())
}

/// A [`StoreLabelsConf`] wrapping another one and keeping track of the
/// maximum number of label storages alive at the same time.
mod counting {
    use anyhow::Result;
    use std::path::Path;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use webgraph::traits::{StoreLabels, StoreLabelsConf};

    #[derive(Default)]
    pub struct Live {
        current: AtomicUsize,
        max: AtomicUsize,
    }

    impl Live {
        pub fn max(&self) -> usize {
            self.max.load(Ordering::SeqCst)
        }
    }

    pub struct CountingConf<C> {
        pub inner: C,
        pub live: Arc<Live>,
    }

    pub struct CountingStore<S> {
        inner: S,
        live: Arc<Live>,
    }

    impl<S> Drop for CountingStore<S> {
        fn drop(&mut self) {
            self.live.current.fetch_sub(1, Ordering::SeqCst);
        }
    }

    impl<S: StoreLabels> StoreLabels for CountingStore<S> {
        type Label = S::Label;
        fn init(&mut self) -> Result<()> {
            self.inner.init()
        }
        fn push_node(&mut self) -> Result<()> {
            self.inner.push_node()
        }
        fn push_label(&mut self, label: &S::Label) -> Result<()> {
            self.inner.push_label(label)
        }
        fn flush(&mut self) -> Result<()> {
            self.inner.flush()
        }
        fn label_written_bits(&self) -> u64 {
            self.inner.label_written_bits()
        }
        fn offsets_written_bits(&self) -> u64 {
            self.inner.offsets_written_bits()
        }
    }

    impl<C: StoreLabelsConf> StoreLabelsConf for CountingConf<C> {
        type StoreLabels = CountingStore<C::StoreLabels>;
        type ConcatLabels = C::ConcatLabels;
        fn new_storage(
            &self,
            labels_path: &Path,
            offsets_path: &Path,
        ) -> Result<Self::StoreLabels> {
            let inner = self.inner.new_storage(labels_path, offsets_path)?;
            let current = self.live.current.fetch_add(1, Ordering::SeqCst) + 1;
            self.live.max.fetch_max(current, Ordering::SeqCst);
            Ok(CountingStore {
                inner,
                live: self.live.clone(),
            })
        }
        fn init_concat(&self, labels_path: &Path, offsets_path: &Path) -> Result<C::ConcatLabels> {
            self.inner.init_concat(labels_path, offsets_path)
        }
        fn label_serializer_name(&self) -> String {
            self.inner.label_serializer_name()
        }
    }
}

/// Checks that labeled parallel compression keeps alive at most one label
/// storage per thread, whatever the number of lenders: each storage keeps
/// open two files (and, with Zstandard-compressed parts, an encoder).
#[test]
fn test_par_comp_labeled_storages_per_thread() -> Result<()> {
    use counting::{CountingConf, Live};
    use std::sync::Arc;
    use webgraph::graphs::vec_graph::LabeledVecGraph;
    use webgraph::labels::bitstream::BitStreamStoreLabelsConf;
    use webgraph::traits::FixedWidth;

    const NUM_THREADS: usize = 4;
    const NUM_NODES: usize = 1000;
    let graph = LabeledVecGraph::<u32>::from_arcs((0..NUM_NODES).flat_map(|x| {
        [
            ((x, (x + 1) % NUM_NODES), x as u32),
            ((x, (x * 7 + 3) % NUM_NODES), 2 * x as u32),
        ]
    }));
    let par_graph = ParGraph::new(graph.clone(), 16 * NUM_THREADS);
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(NUM_THREADS)
        .build()?;
    let (_dir, basename) = common::tmp_basename()?;
    for zstd in [false, true] {
        let live = Arc::new(Live::default());
        let inner = BitStreamStoreLabelsConf::<BE, _>::new(FixedWidth::<u32>::new());
        pool.install(|| {
            let mut comp = BvComp::with_basename(&basename);
            if zstd {
                let conf = CountingConf {
                    inner: inner.zstd(),
                    live: live.clone(),
                };
                comp.par_comp_labeled::<BE, _, _>(&par_graph, conf)
            } else {
                let conf = CountingConf {
                    inner,
                    live: live.clone(),
                };
                comp.par_comp_labeled::<BE, _, _>(&par_graph, conf)
            }
        })?;
        assert!(
            live.max() <= NUM_THREADS,
            "{} label storages alive at the same time with {NUM_THREADS} threads (zstd: {zstd})",
            live.max()
        );
        let labels_basename = BvCompConf::default_labels_basename(&basename);
        let seq = BvGraphSeq::with_basename(&basename)
            .endianness::<BE>()
            .load()?;
        let labeling = webgraph::labels::BitStreamLabelingSeq::<BE, _, _>::load(
            &labels_basename,
            FixedWidth::<u32>::new(),
        )?;
        graph::eq_labeled(&graph, &Zip(seq, labeling))?;
    }
    Ok(())
}
