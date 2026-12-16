# Change Log

## [0.8.0] - unreleased

### New

- New traits `MergeLabels` and `AddLabel<L>`, with implementations `KeepOne`
  and `CountRepeats`, describing how to merge the labels of repeated arcs
  into a single label, possibly of a different type: labels are added to
  states, states are merged, and a final step turns a fully merged state
  into a label. All methods except `init` receive the arc whose labels are
  being merged (e.g., to report it in log or panic messages).

- `ParSortedLabeledGraphConf::merge_labels` merges the labels of repeated
  arcs while sorting with a `MergeLabels`: states are merged both in the
  batches written to disk, so that each batch contains each arc once, and
  when batches are merged, so that the sorted graph has no repeated arcs.

- New merge policies `NoMerge` (the default), `Dedup`, and `WithMerge`, and
  sealed traits `MergePolicy` and `AddPolicy` they implement, describing how
  sorting handles repeated pairs.

- New serializer and deserializer `VecOf` for vectors of labels, writing
  the length in γ code followed by the elements.

- New functions `sort_batch` and `par_sort_batch` sorting a batch of triples
  by their pairs of nodes, with the current thread and with the current
  thread pool, respectively.

### Changed

- `CompFlags` has a new field `block_counts`, the code for block counts,
  which were written using the code for blocks, `blocks`: the Java version has
  separate codes. `Static` has a new last parameter `BLOCK_COUNTS`, which is by
  default equal to `BLOCKS`. If the code for blocks or the code for block
  counts is not γ, the `compressionflags` property contains also the code for
  block counts, so that the Java version can read the graph; previous versions
  of this library cannot load such graphs. The graphs they compressed are read
  correctly.

- The const parameters of `ConstCodesDecoder`, `ConstCodesDecoderFactory`,
  `ConstCodesEncoder`, and `ConstCodesEstimator` specifying the codes have been
  replaced by a single type parameter implementing the new sealed trait
  `StaticCodes`, which is implemented by `Static`: for example,
  `ConstCodesEstimator<DELTA>` becomes `ConstCodesEstimator<Static<DELTA>>`.

- Upgraded to `dsi-bitstream` 0.10.3, whose bit writers ignore the errors of
  the flush performed when they are dropped: an I/O error (e.g., a full disk)
  that made a parallel compression or a sort return early panicked while the
  bit writers were dropped. All bit writers whose content is used are now
  flushed explicitly.

- `ParSortIters` and `ParSortPairs` have been replaced by a single structure,
  `ParSorter`, with a method for each kind of input: `sort_pairs` (an
  iterator), `par_sort_pair_iters` (a sequence of iterators), and
  `par_sort_pairs` (a parallel iterator). The methods take a batch codec, whose
  merge policy determines what happens to repeated pairs, and return a
  `ParSortedLabeledGraph`: the structure `SplitIters` is gone. The methods for
  unlabeled pairs, `new_dedup`, and the alias `utils::SortedPairIter` are gone,
  too, as the methods of `ParSortedGraph::config()` provide the same feature:
  for example, instead of `ParSortPairs::new(n)?.sort(pairs, pl)`, use
  `ParSortedGraph::config().progress_logger(pl).par_sort_pairs(n, pairs)`.

- The `const DEDUP: bool` parameter of `KMergeIters`, `GroupedGapsCodec`,
  `GapsCodec`, `DefaultBatchCodec`, `ParSortedGraphConf`,
  `ParSortedLabeledGraphConf`, `SortedPairIter`, and `SortedLabeledIter` has
  been replaced by a merge-policy type parameter:
  `false` becomes `NoMerge` (the default) and `true` becomes `Dedup` (e.g.,
  `SortedPairIter<true>` becomes `SortedPairIter<Dedup>`).

- `BatchCodec` has new associated types `State` (the type of the labels
  written to batches, which can differ from `Label` when merging) and
  `Policy`, and a new method `merge_policy`. `GroupedGapsCodec` and
  `GapsCodec` have two new trailing type parameters, the merge policy and
  the type of the labels to sort, and a new constructor `with_policy`.
  `KMergeIters` has a new constructor `with_policy_and_anchor`, and its
  label type is the output of the merge policy.

- The terminal methods of `ParSortedLabeledGraphConf` have a new type
  parameter for the type of the labels to sort, which differs from the type
  serialized when merging labels.

- `LabelSerDeser` no longer requires the type serialized to be `Copy` or
  `Clone`, and the implementations of `ParSortedLabeledGraph`,
  `ArcListGraph` (except for `SplitLabeling`), and
  `arc_list_graph::NodeLabels` no longer require labels to be `Copy` or
  `Clone`.

- Repeated successors, or successors that are not sorted, now cause an
  error during compression instead of a panic (or, possibly, a corrupted
  bitstream).

- `BitSerializer` and `BitDeserializer` have a new associated type `Error`,
  the type of the errors returned by `serialize` and `deserialize`, which
  must be convertible from the error type of the bitstream. Using
  `anyhow::Error` makes it possible to report errors that are not errors of
  the bitstream, even when the bitstream cannot fail; to keep the previous
  behavior, use the error type of the bitstream (e.g., `type Error =
  BW::Error;`). Code using serializers and deserializers requires the
  bounds it needs on the error types: for example, `LabelSerDeser` requires
  the errors of serializers to be convertible into an `anyhow::Error`, and
  the errors of deserializers to implement `Display`.

- `ParMapFold` is now based on Rayon's `par_bridge` (the unordered methods)
  and on tasks spawned in a Rayon scope (the ordered methods): the threads
  of the current pool, the caller included, take items from the iterator one
  at a time, in the order in which they are emitted. The trait requires the
  iterator to be `Send`; `par_map_fold2` and `par_map_fold2_with` require
  `R: Send` and `OF: Sync`; `par_map_fold_ord` and `par_map_fold_ord_with`
  require the accumulator and the fold function to be `Send`, and no longer
  require `map_init` to be `Sync`; `SequentialLabeling::par_apply` requires
  the degree cumulative function to be `Sync`.

- In `par_map_fold_ord` and `par_map_fold_ord_with` the fold function is now
  called by the thread that completes the next result to fold, rather than
  by the caller, without blocking the other threads. The results waiting to
  be folded are bounded: an item is taken from the iterator only if its
  index is less than eight times the number of threads away from that of the
  next result to fold. No thread waits for another one, so the map and the
  fold function can use Rayon in the same pool.

- `par_comp` and `par_comp_labeled` are now based on
  `par_map_fold_ord_with`, and require the progress logger to be `Send`.
  The hidden `RayonChannelIter` and `RayonChannelIterExt` have been removed,
  and so has the dependency on `crossbeam-channel`.

- A file written by a `BatchCodec` can now contain several batches:
  `encode_sorted_batch` appends the batch to a `BatchFileWriter`, a file of
  batches kept open, and returns just its position; `decode_batch` takes a
  `BatchFile`, which memory-maps a file of batches once, and the position of
  the batch. A codec appends a batch
  using the bit stream returned by `BatchFileWriter::append`, and reads it
  using the bit stream returned by `BatchFile::read_at`. The iterators on
  decoded batches implement the new trait `BatchIter`, which decodes another
  batch of the same file with the same deserializer.

- The boundaries of the partitions of an external sort are chosen after
  sorting, so that each partition contains about the same number of
  pairs: each thread sorts its pairs in a single buffer, written to disk as
  a sorted run of small batches, and each partition merges the pairs of
  each run that fall in it. The boundaries were evenly spaced by node count,
  and the partitions of graphs whose arcs are concentrated in a few nodes
  (e.g., the transpose of a social network) were unbalanced. The merge
  iterators returned by the sorters merge iterators of the new type
  `RunIter`, and the aliases `SortedPairIter` and `SortedLabeledIter` have
  changed accordingly. Since the number of pairs of a run falling in a
  partition is not known in advance, `RunIter` does not implement
  `ExactSizeIterator`, and neither do the merge iterators returned by the
  sorters with `NoMerge`.

- The default number of partitions of `ParSorter`, `ParSortedGraphConf` and
  `ParSortedLabeledGraphConf` is `PARTITIONS_PER_THREAD` (16) times the number of threads: the cost of
  processing a partition is not proportional to its number of pairs, and
  with several partitions per thread the threads that finish early take
  further partitions.

- The field `stats` of `StatsDecoder` is now a `CachePadded<DecoderStats>`
  (use `into_inner` to extract the statistics): the statistics are updated
  with vector instructions, and without alignment the speed of the update
  depended on where the decoder happened to be on the stack.

- `BvCompConf::par_comp` and `BvCompConf::par_comp_labeled` no longer have
  a bound on a bit reader of the parts: the parts are copied a word at a
  time from their memory mapping.

- The concatenation of label part files has moved from `StoreLabelsConf` to
  the new trait `ConcatLabels`: `StoreLabelsConf::init_concat` takes `&self`
  and returns a `ConcatLabels` (the new associated type `ConcatLabels`),
  which provides `concat_part` and `flush`; `flush_concat` has been removed.
  `BitStreamStoreLabelsConf` returns a `BitStreamConcatLabels`. Thus,
  `par_comp_labeled` creates the label storage of a lender when its
  compression starts, rather than the storages of all lenders in advance,
  each keeping open two files; it requires `SLC::ConcatLabels: Send`.

- `NodeLabelsLender::into_labeled_pairs` and `IntoLabeledPairs` have a new
  type parameter, the type of the labels, which must be the same for all
  lends: labels borrowing from the lender could be kept after the lender had
  invalidated them, causing undefined behavior in safe code. Moreover, labels
  no longer need to be `Copy`.

- `MmapHelper` can be created only if its type parameter is a primitive
  number (`num_primitive::PrimitiveNumber`): it accepted any type, causing
  undefined behavior in safe code if the content of the file was not valid for
  the type (e.g., a reference or a `bool`).

- `MaskedIter` and `Matrix` are no longer public, and the function
  `utils::temp_dir` has been removed: use the crate `tempfile` instead.

- The structure `CsrSplitIter` is gone: splitting a CSR graph returns a boxed
  slice of lenders.

- `BitStreamStoreLabels::new` is gone: use `BitStreamStoreLabels::from_writer`.

- The structure `Triple`, used to sort batches, is no longer public: use
  `sort_batch` or `par_sort_batch`.

- The statistics about encoded batches (the trait `BatchStats`, the associated
  type `BatchCodec::EncodedBatchStats`, and the structures `GapsStats` and
  `GroupedGapsStats`) are gone, as no code was using them, and so is
  `BatchCodec::encode_batch`: sort the batch and call `encode_sorted_batch`.

### Improved

- Parallel compression with zstd-compressed label part files is faster: the
  parts are decompressed into a buffer and copied a `usize` at a time, like
  uncompressed parts.

- Label-serialization errors of `GapsCodec` and `GroupedGapsCodec` report
  the arc of the label.

- The thread merging the output of parallel compression no longer spins
  while waiting for the next part.

- The sequential iterator on a `BvGraph` or `BvGraphSeq` now gives back the
  memory used for very long successor lists, using the same rule of the
  compressors: previously, each vector of the window kept the memory for the
  longest list it had ever contained.

- `next` on the successors of a `BvGraph` is now always inlined, as the
  compiler's choice depended on the calling code and on the compiler
  release.

- The threads of a parallel external sort sort each batch by themselves,
  instead of using a nested parallel sort that made them contend when they
  were all busy; when sorting the pairs returned by a single iterator, each
  batch is still sorted in parallel.

- The sort of a batch by a single thread works in place on large batches:
  previously each sort obtained from the allocator a scratch area as large
  as the batch, and with large batches the allocator mapped and unmapped
  that memory at each sort.

- The parallel sort of a batch, used when sorting the pairs returned by a
  single iterator, works mostly in place: previously it used a scratch area
  as large as the batch, doubling the memory needed for sorting.

- The sort of a batch by a single thread skips the most significant bytes
  of the nodes that are zero in the whole batch: the radix sort examined all
  the triples once for each byte of the two nodes, including the bytes that
  are zero in every node of the graph.

- The heap of `KMergeIters` contains only the pair at the head of each
  iterator and the index of the iterator, which is kept in a separate
  vector: the heap previously contained the iterators themselves, and moved
  them at each step, which was slow when merging many iterators.

- The iterators merged by `KMergeIters` are stored aligned to the size of a
  cache line: the iterators of merges used by different threads (e.g., those
  of the partitions of a sort) could be adjacent in memory, and in that case
  the threads slowed down one another by false sharing.

- The batch files of an external sort are removed in parallel by the new
  structure `BatchDir`, which replaces
  `TempDir` as anchor of the merge iterators returned by the sorters: on a
  slow device, removing large batch files one after the other could end up
  waiting for the operating system to write each of them.

- The parts of a parallel compression (graph, offsets and labels) are
  appended to the final files by copying whole words from the memory-mapped
  part files: previously, each 32-bit word was read from a `BufReader` and
  then copied as a group of bits.

### Fixed

- Sequential compression returns an error if the nodes returned by the lender
  are not consecutive, starting from 0: node numbers were ignored, so a lender
  skipping a node resulted in a wrong graph. Parallel compression returns an
  error if a lender does not return exactly the nodes of its segment, as
  required by `IntoParLenders`: lenders not respecting the cutpoints were
  accepted if they were adjacent.

- The progress logger of parallel compression counts all nodes: it did not
  count the first node of each part.

- Splitting a sequential labeling with `split_iter_at` panics if a part
  starts after the last node, as it happens with random-access labelings: the
  part and the following ones were silently missing from the result.

- Graphs compressed by the Java version were not read correctly if compressed
  with a ζ code for residuals with parameter different from 3 (the parameter
  was ignored) or with a code for blocks different from γ (the code was used
  also for block counts), and were rejected if more than one code was
  different from the default.

- An infinite maximum reference count is written to the `.properties` file as
  the largest Java `int`: the Java version could not parse the previous value.

- An error in the last flush of the buffers of a sort of the pairs returned by
  a parallel iterator (e.g., on a full disk) is returned: the buffers of the other threads were dropped with
  their pairs, which made a check in a destructor panic.

- `BvCompConf::par_comp` and `BvCompConf::par_comp_labeled` check that each
  lender returns consecutive nodes: a lender skipping, repeating or reordering
  nodes silently wrote the wrong lists, as the compressors number the lists
  they receive themselves.

- The zstd-compressed label part files of a parallel compression are complete
  zstd frames: the frame was never finished, so a part file was not valid zstd,
  and it could be concatenated only because the concatenation reads exactly the
  bits written. The parts are now written by the new `ZstdPartWriter`, whose
  `flush` finishes the frame and reports its errors; it is the writer of the
  `StoreLabels` of `BitStreamStoreLabelsConf` with zstd compression.

- External sorts created and memory-mapped a file for each batch, and the number of batches grows with the product of the
  number of threads and the number of partitions: on large inputs with many
  threads, mapping could fail because of the limit of the operating system
  on the number of mappings. The batches of a thread (or of an input iterator,
  when sorting a sequence of iterators) are now appended to a single file, which is
  memory-mapped once.

- The iterators on the batches of `GapsCodec` and `GroupedGapsCodec` ended
  silently on read errors, dropping the remaining arcs of the batch; they
  now panic, reporting the arc in case of label-deserialization errors.

- `par_map_fold_ord` and `par_map_fold_ord_with` mapped items in the global
  Rayon pool, whatever the pool of the caller; they now use the current
  pool, like the other methods of `ParMapFold`.

- The methods of `ParMapFold` took items from the iterator ahead of their
  processing; an item is now taken only when a thread is ready to process
  it.

- `into_pairs` and `into_labeled_pairs` drop the iterator on the labels of a
  node before advancing the lender: they used to drop it afterwards, causing
  undefined behavior if the iterator accessed the lender when dropped.

- `MmapHelper::mmap_mut` returned a slice of length one, rather than zero, when
  mapping an empty file as a slice of a one-byte type, and accessing its
  element crashed the process.

- Accessing a node that does not exist of a `BvGraph` with `outdegree`,
  `successors`, or `iter_from` always panics: the access to the offsets was
  not checked, causing undefined behavior in safe code.

- Depth-first visits call the filter on every arc they follow, as breadth-first
  visits do, and ignored arcs generate no event: the filter was not called on
  arcs whose target was already known, which always generated a `Revisit`
  event. All filtered visits now behave like a visit of the graph without the
  ignored arcs.

- A depth-first visit following an interrupted one without a call to `reset`
  had wrong depths, and completed the interrupted visit; `BfsOrder` and
  `BfsOrderFromRoots` panicked if advanced after their end; `BfsOrderFromRoots`
  returned duplicate roots more than once.

- A panic in a parallel iterator whose pairs were being sorted aborted the
  process, leaving the batch files on disk: the panic is now propagated to the caller.

- `LoadMem` panicked when loading a graph with no nodes.

- With a zero-length compression window, `BvCompZ` kept in memory the successors
  of all nodes.

- `FixedWidth::with_bits` panics if the number of bits is zero: labels of zero
  bits were written, but could not be read back.

- All implementations of `ExactSizeIterator` and `ExactSizeLender` return an
  exact size hint: with the successors of a `BTreeGraph`, for example, the
  method `len` of some standard adapters panicked.

- `dcf_cutpoints` never returns more parts than requested: it could return an
  additional part containing the last nodes, if they had no successors.

- `symmetrize_sorted_seq`, `symmetrize_sorted_par` and the implementation of
  `SequentialGraph` for `UnionGraph` no longer require that lenders and
  successors can be cloned, so they can be used, for example, with a `VecGraph`.

## [0.7.0] - 2026-10-12

### New

- New `ef_from_builder` and `dcf_from_builder` functions that complete an
  `EF` or a `DCF` from an `EliasFanoBuilder`, and new `uniform_cutpoints`
  and `dcf_cutpoints` functions in `traits::split` that compute the
  cutpoints used for parallel processing.

- New compound traits `LabelSerDeser` (the bounds on label (de)serializers
  of labeled parallel sorting), `CsrDcf`, and `CsrSuccessors` (the bounds on
  the components of a `CsrGraph`), implemented by every type satisfying the
  bounds.

- New sealed trait `MmapMode`, implemented by `Mmap` and `LoadMmap`: the
  memory-flags setters of `LoadConf` (`flags`, `graph_flags`, and
  `offsets_flags`) are now single methods generic over it.

- `BTreeGraph::remove_arc`, like `LabeledBTreeGraph::remove_arc`.

- `UnitLabelSucc` implements `ExactSizeIterator` when the underlying
  iterator does.

- `BatchCodec::encode_batch` has now a default implementation that sorts the
  batch and calls `encode_sorted_batch`.

- `par_map_fold_ord` family of methods that work like `par_map_fold`, but
  guarantee to process results in the same order as the input.

- `SplitLabeling` has a new `split_iter_at` method that makes it possible to
  select arbitrary cut points. CLI support makes it possible to use the degree
  cumulative function to split the compression work in a more balanced way.

- New declarative API for parallel compression and graph sorting in general.
  The trait `IntoParLenders` provides parallel lenders on consecutive chunks of
  nodes. The types `ParSortedGraph`/`ParSortedLabeledGraph` can be built from a graph or
  an iterator on pairs and implement `IntoParLenders`. Transparent wrappers such
  as `ParGraph` and `ParDcfGraph` can alter the default `IntoParLenders` splitting.
  Parallel compression methods take an `IntoParLenders` implementation.

- New labeled compression API based on the `StoreLabelsConf` trait. A number of
  basic (de)serializers (fixed width, ɣ, etc.) are provided. Since sequential
  compression writes labels directly to the final output files, it requires
  the marker trait `SeqStoreLabelsConf`, which is not implemented by
  configurations with zstd-compressed temporary part files.

- New free functions to build the Elias–Fano representation of offsets.

- `ParSortIters`/`ParSortPairs` have configurable `ProgressLogger` support. As a
  consequence, all transformation methods (`simplify*`, `symmetrize*`,
  `transpose`, etc.) have a `&mut impl ProgressLog` argument.

### Fixed

- The events returned by `DfsOrder` (the iterator of depth-first visits)
  reported as root the node following the actual root, except for the event
  of the root itself.

- `graph::eq_labeled` checked that the lenders returned the same node ids
  only with a debug assertion; now it returns `EqError::Node`, like
  `graph::eq` and `labels::eq_sorted`.

- `NodeLabels::next_successors` (the lender of `BvGraphSeq`) returned the
  successors of a previous node for nodes without successors.

- `ParGraph` did not forward `build_dcf`, thus using the slow default
  implementation.

- `Zip` now zips labels strictly (panicking on mismatched per-node label
  counts instead of silently truncating), checks node streams in release
  builds, and forwards `get_num_arcs`, as does `UnitLabelGraph`.

- `NoSelfLoopsGraph::get_num_arcs` no longer reports the arc count of the
  underlying graph, which overstates the filtered graph.

- The bulk construction methods of `VecGraph`/`LabeledVecGraph` deduplicate
  arcs (keeping the label of the last occurrence, like `BTreeGraph`) instead
  of panicking with a misleading message.

- `check_offsets` verifies the final length entry of the offsets file, and
  the random-access load paths reject offsets files with a number of entries
  different from the number of nodes plus one (e.g., stale `.ef` files).

- Compression workers now report failures and empty lenders through the
  ordered merge, so `par_comp` returns contextual errors instead of
  panicking, and legal interior empty segments compress correctly.

- `ParGraph::with_cutpoints` and `ParSortedLabeledGraph::from_parts`
  validate their documented invariants at construction.

- `Matrix` indexing debug-asserts that the column index is in bounds, which
  would otherwise silently alias an element of the next row.

- Partition-boundary computations no longer overflow for node counts near
  `usize::MAX`.

- The all-nodes BFS iterator handles empty graphs, and the sequential BFS
  consults the filter before emitting `Revisit` events, matching the
  parallel implementations.

- `to_properties` omits ratio metrics with degenerate denominators
  (zero-node, zero-arc, or complete graphs) instead of emitting NaN/inf.

- The sorters clamp their batch size to at least one element per buffer, so
  a `MemoryUsage` smaller than one element no longer allocates
  zero-capacity buffers with an arbitrary effective batch size.

- The `Decoder` aliases of `ConstCodesDecoderFactory` were not forwarding the
  const code parameters, so `Static` dispatch with non-default codes silently
  decoded with the default codes.

- The sequential `split_iter_at` helper ignored a nonzero first cutpoint,
  returning the wrong node ranges.

- `ParSortPairs`/`ParSortIters` now validate destination node ids, so
  `map_*`, `permute_*`, and pair sorting cannot silently produce graphs whose
  successors exceed the number of nodes.

- `ParSortedGraph::iter_from` returns an empty lender past the last node
  instead of panicking.

- Parallel compression now works on missing chunks instead of silently
  writing a truncated graph, and stores temporary files in a fresh
  subdirectory of the configured temporary directory instead of deleting the
  caller-supplied directory wholesale.

- `Granularity` conversions are clamped to at least one node/arc, avoiding
  divisions by zero with zero granularities.

- `UnionGraph::split_iter_at` panicked when the two graphs had different
  numbers of nodes.

- `ParGraph::with_dcf` panicked on zero-arc graphs.

- `par_map_fold` and its variants deadlocked in a single-thread Rayon pool.

- `CompFlags::from_properties` panicked on malformed `.properties` content.

- `BvCompZ::push` panicked on label-store errors instead of propagating them.

- `FixedWidth` now rejects types wider than 64 bits, whose negative values
  could not be deserialized correctly.

- The successor iterators of `Left`/`Right` projections now forward
  `size_hint`.

- `NonZeroUsize` has been replaced everywhere by `usize`, as there were no niche
  optimizations involved.

- Replaced a number of wrong `num_cpus::get` calls with
  `rayon::current_num_threads`.

- `MmapHelper::new` did not correctly set the file length.

- `CsrGraph` construction from an empty lender was returning a graph
  with one node instead of zero nodes.

- `symmetrize_sorted_seq` now sorts just the reverse arcs, as documented;
  it requires `SplitLabeling` and returns lazily merged partitions like
  `symmetrize_sorted_par`.

- `ParSortPairs::num_partitions` now panics if the number of partitions is
  zero, like `ParSortIters::num_partitions` (previously, a zero value caused
  a division by zero when sorting).

- The default destination code of `GapsIter` is now δ, matching the default
  of `GapsCodec`.

- The `add_exact_lender` methods of `VecGraph`/`LabeledVecGraph` now add
  successor nodes, consistently with `add_sorted_lender`.

- `LabeledBTreeGraph::add_lender` now returns `&mut Self`, like all other
  `add_lender` methods.

- The `compratio` property is now computed in floating point, avoiding
  overflows for graphs with more than 2³² nodes.

- `check_offsets` now returns `Ok(false)` if the stored offsets do not
  match, instead of panicking.

### Changed

- License is now MIT or Apache.

- `GapsCodec` and `GroupedGapsCodec` no longer require the label type to
  implement `Debug`.

- All breadth-first visits now emit the same initial event sequence: `Init`,
  then `FrontierSize` at distance zero with the number of accepted roots, and
  then the `Visit` events for the roots. The `FrontierSize` event is now
  always emitted as soon as the frontier of nodes at a given distance has
  been entirely computed.

- Upgraded to `sux` 0.15.0. This is a major release in which the structure
  of types has changed significantly, so the `EF` and `DCF` types are no
  longer compatible (in particular, their serializations).

- Upgraded to ε-serde 0.13.2, whose file format is incompatible with that
  of previous versions: all `.ef` and `.dcf` files must be rebuilt with
  `webgraph build ef` and `webgraph build dcf`. `LabeledVecGraph`, too, must
  be serialized again.

- Upgraded to `dsi-bitstream` 0.10.1, `lender` 0.8.0, and `value-traits`
  0.3.1; all other dependencies have been upgraded to their latest version,
  except for `sysinfo`, `num-primitive`, and `maybe-dangling`, which are
  kept at the versions used by `dsi-progress-logger`, `sux`, and ε-serde.
  The optional dependency `zip` (feature `fuzz`) accepts versions 7–9 with
  deflate support only, so that all features compile with our MSRV.

- `ParGraph::with_dcf` now requires the DCF to implement `IndexedSeq`, and
  panics if the DCF does not match the graph (i.e., if it does not have one
  more element than the number of nodes, or if its last element is not the
  number of arcs), as a mismatch would have caused undefined behavior.

- Reallocation strategies in `BvComp` and `BvCompZ` do not shrink below capacity 1024.

- Removed spurious `reset` inherent method in sequential visits.

- `par_comp_lenders_endianness` lost its useless `num_nodes` argument.

- Removed dead `current_node` field in `split::seq::Iter`.

- Removed `num_of_residuals` method from `Encode` and `Decode`.

- `code_to_str` now actually returns `None` instead of panicking.

- Now also `ParSortIters` uses Rayon threads.

- Removed dependency from `common_traits`, replaced by `num-traits`.

- There are no more parallel instances of `SortPairs`. All parallel
  code uses `ParSortPairs` or `ParSortIters`.

- All transformation methods acting on splittable graphs take an
  optional list of cutpoints to split the work in a more balanced way.

- `simplify*` methods are now `symmetrize*` methods, with an option
  to remove self-loops (i.e., the old `simplify*` behavior).

- The methods `par_comp_endianness*` have been removed, and replaced
  by a `par_comp_lenders!` macro in the `webgraph-cli` crate. Consequently,
  the features `le_bins` and `be_bins` have been removed.

- `PermutedGraph` has now a proper constructor that checks at least
  for the length of the permutation, and has `into_parts`, too.

- `SortPairs` is gone, replaced by `*_seq` equivalent methods in `ParSortPairs`
  which can additionally partition the output. Thus it is possible, say, to
  transpose a graph that cannot be split sequentially but then compress it in
  parallel. Consequently, the module `sort_pairs` has been renamed
  `k_merge_iters`.

- `UnitLender` has been renamed `UnitLabelLender`, and `UnitSucc` has
  been renamed `UnitLabelSucc` for consistency.

- The trait required for offsets is no longer `IndexedSeq`, but rather
  `SliceByValue`, which is simpler and more appropriate.

- `IntoPairs`/`IntoLabeledPairs` no longer implement `Clone`, as the
  implementation was unsound.

- `MemoryUsage::default` has now a more sensible, nonlinear growth strategy.

- The setters in `BvCompConfig` dropped the `with_` prefix.

- Configuration structures now all end in `Conf` for consistency.

- All parallel structures have a `Par` prefix for consistency.

- All transformation methods have been uniformly renamed with `_par`/`_seq`
  suffixes to distinguish between the parallel and sequential versions.
  `_split` is no longer used.

- `num_arcs_hint` has been renamed `get_num_arcs`.

### Improved

- `ParSortPairs`, `ParSortIters`, and `KMergeIters` now have a
  `const DEDUP: bool` type parameter that enables deduplication at compile time.

- Added `FusedIterator` implementations to `BfsOrder` and `DfsOrder`.

- In the symmetric case, the ExactSumSweep implementation computes the
  connected components using a parallel visit.

## [0.6.2] - 2026-05-01

### Fixed

- The dependency on `dsi-progress-logger` is no longer pinned to version
  0.8.2, so that dependents can use later versions. This release has the
  same sources as 0.6.1: it was published from the same commit, with just
  this change, so there is no corresponding tag.

## [0.6.1] - 2026-02-23

### Fixed

- The reallocation strategy of `BvCompZ` was plainly wrong, whereas that of
  `BvComp` was deallocating, reallocating and copying instead of using
  `Vec::shrink_to`.

- `BvGraphSeq` was sub-preallocating the successor vector (+1% speed).

### Improved

- Temporary compression files are now immediately removed when they
  are no longer necessary.

## [0.6.0] - 2026-02-18

### New

- Zuckerli-inspired reference-resolution code that improves compression ratios
  significantly, at the price of a longer compression time.

- New compression API based on `BvComp::with_basename` (traditional compressor)
  and `BvCompZ::with_basename` (Zuckerli-like reference selection) followed by
  setters, and flexible single-thread or parallel methods.

- Support for π codes, both in the file format and in the CLI tools.

- `SequentialLabeling::build_dcf` new default method for building a degree
  cumulative function. It is overridden by more efficient implementations, for
  example, in `BvGraphSeq`. All iterators have fast constant-time
  implementations of `count` whenever possible to support the method.

### Changed

- All parallel methods now use the current Rayon global thread pool rather than
  accepting a `&ThreadPool` argument.

- Upgraded to `rand` 0.10.0.

- Upgraded to `Lender` 0.6.0.

- `IteratorImpl` has been renamed `LenderImpl` for consistency.

- All implementations of `NodeLabelsLender` have been renamed `NodeLabels` (was:
  `Iter`).

- Tentatively, all implementations of iterators on successors end in `Succ`, and
  on labels end in `Labels`. When a random-access and a sequential
  implementation is available, the latter starts with `Seq`. If the type
  returned is actually an `IntoIterator`, it is named `IntoSucc` or
  `IntoLabels`.

### Fixed

- `BfsOrder` and `BfsOrderFromRoots` were reporting wrong distances,
  and reporting roots multiple times.

- `JavaPermutation::set_unchecked` was not properly handling endianness.

### Improved

- The `'static` bound on the `MapWhile`, `Scan` and `FilterMap` implementations
  of `NodeLabelsLender` has been removed thanks to support from the `Lender`
  crate.

- Major coverage increase in tests, leading to fixes for several minor bugs.

## [0.5.0] - 2025-11-28

### Changed

- Switched to the 2024 edition.

## [0.4.0] - 2025-11-15

### New

- Updated to last versions of dependencies.

- `labels::eq_sorted` function that checks equality between sorted labelings.

- `labels::check_impl` associated function that checks that the sequential and
  random-access implementations of a random-access labeling return the same
  results.

- `graph::eq` function that checks equality between graphs with sorted lenders.

- `graph::eq_labeled` function that checks equality between labeled graphs with
  sorted lenders.

- `SortedIter` has been renamed `AssumeSortedIterator` for consistency with
  `AssumeSortedLender`.

- `ArcListGraph::new` now returns directly a left projection.

- Visits have been moved here.

- `VecGraph` has new, more efficient constructors from sorted lenders returning
  `ExactSizeIterator`.

### Changed

- Several methods previously accepting a `&ThreadPool` no
  longer do. The user can use the standard Rayon global thread pool
  or configure their own and use `ThreadPool::install`.

- `JavaPermutation` just implements `SliceByValue` and `SliceByValueMut`,
  rather than `BitFieldSlice` and `BitFieldSliceMut`.

### Fixed

- The successors of `LabeledVecGraph` now implement `SortedIterator`.

## [0.3.0] - 2025-05-23

### Changed

- There is a workspace containing three crates: `webgraph` (basic
  infrastructure), `algo` (algorithms), and `cli` (command line
  interface).

- Layered Label Propagation has been moved to the `algo` crate.

## [0.2.1] - 2025-03-28

### New

- The `pad` command now takes a file instead of a basename, making it possible
  to pad offset files.

- The CLI has been rewritten using `clap`'s declarative interface.

## [0.2.0] - 2025-03-27

### New

- Four new mutable structures: `LabeledVecGraph`, `VecGraph`, `LabeledBTreeGraph`
  and `BTreeGraph`. The latter two structures implement the functionality of the
  old `VecGraph` structure. Migration from the old `VecGraph` requires usually
  just dropping the `Left` projector. The main source of incompatibility is that
  in the new `VecGraph` arcs can be added only in increasing successor order.
  Moreover, `LabeledVecGraph` and `VecGraph` are now two different types. All
  structures can be serialized with ε-serde.

- We now rely on the `dsi-bitstream` mechanism for dynamic code dispatch.

- All dependencies have been updated.

- LLP can be run in split mode.

- New `Granularity` enum to specify granularity of parallel computations.

- `ParMapFold` for generic parallel iteration without some of the
  bottlenecks of Rayon's `ParallelBridge`.

- Layered Label Propagation has been split into a label-generation phase
  and a label-combination phase that can be run separately.

- Log4J-like logging format that includes the thread id.

### Improved

- Arguments specifying a thread pool are now simply references.

## [0.1.4] - 2024-08-09

### Fixed

- Wrong class name (BvGraph) in properties.

## [0.1.3] - 2024-08-08

### Fixed

- Triple fields are now public.

## [0.1.2] - 2024-07-31

### Fixed

- Fixed README links.

## [0.1.1] - 2024-07-31

### New

- First release.
