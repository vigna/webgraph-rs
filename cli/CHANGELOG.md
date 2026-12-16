# Change Log

## [0.6.0] - unreleased

### New

- With `--no-perm`, `webgraph run llp` scans sequentially the chunks of
  nodes in which at least a fraction of the nodes can change label, instead
  of decoding each node by random access. The fraction is set by the new
  option `--seq-min-frac`; the new option `--random-access` restores the
  previous behavior.

- `transform symmetrize` accepts `--dcf` also without `--permutation`: the
  arcs to sort are then read from parts of the graph balanced by arcs rather
  than by nodes.

- `check symm` accepts `--dcf` when the Elias–Fano file of the graph exists
  (i.e., when the check is parallel): the arcs to sort are then read from
  parts of the graph balanced by arcs rather than by nodes. Without `--dcf`,
  it prints the suggestion to build or to use a degree cumulative function
  that the other commands splitting a graph print.

- The workspace has a new profile `production` (fat link-time optimization,
  one codegen unit) for binaries meant for production use and for
  benchmarks; the README explains how to obtain the same settings when
  installing from crates.io.

- The commands compressing a graph have a new option `--block-counts`
  specifying the code for block counts, which is by default the same as the
  code for blocks, and `analyze codes` compares the statistics of block counts
  with that code.

### Changed

- For users of the crate as a library: the macro `par_comp!` and the methods
  `bv_comp_conf` and `target_endianness` of `CompressArgs` have been replaced
  by the method `CompressArgs::compress`; the arguments common to
  `to bvgraph` and to the `transform` commands are now in the new structure
  `TransformArgs`, the field `common` of the arguments of each command; and
  the functions `transpose_seq`, `transpose_par`, `map_seq`, and `map_par`
  have been replaced by `transpose` and `map`.

### Fixed

- `webgraph-sccs` panicked on an empty graph in builds with overflow checks
  (e.g., debug builds).

- `transform symmetrize --permutation`, `transform perm` and `to bvgraph
  --permutation` check that the permutation is valid for the graph: a
  duplicate value could silently merge two nodes, and `transform symmetrize`
  accepted permutations that were too long and panicked on permutations that
  were too short.

- `run llp` creates the work directory if it does not exist: the error was
  reported only after the computation of the labels for the first ɣ.

- `run llp` names the files of labels and costs by ɣ (e.g.,
  `labels_0.25.bin`): files were numbered from 0 at each run, so resuming a
  computation as suggested by the documentation of `--work-dir` overwrote the
  labels of the previous runs. As a consequence, when a permutation is
  requested the labels already in the folder are combined, too.

- `run llp` accepts `-Inf` as a separate argument of `--improv-threshold`, as
  suggested by its documentation: it was necessary to use the syntax
  `--improv-threshold=-Inf`.

- The value of `successoravglogdelta` computed by `analyze stats` is the same
  as that of the Java version: logarithms were rounded down, so the value was
  too small.

- The value of `--endianness` is checked when parsing the arguments: an unknown
  endianness was reported only after sorting the arcs.

- `to bvgraph`, `to endianness` and the `transform` commands report an error if
  the output graph would overwrite a source graph: on Linux some of them crashed,
  destroying the source graph.

- `--memory-usage` accepts a number of bytes without a multiplier (e.g.,
  `1000B`), as suggested by its documentation.

- `run llp` reports an error if neither a permutation nor `--work-dir` is
  specified: it did nothing, but it reported success.

- `perm comp` without input permutations, and `webgraph-dist hyperball` with a
  value of `--log2m` smaller than 4 or larger than 31, report an error instead
  of panicking.

- `webgraph-dist exact-sum-sweep` reports an error if the graph has no nodes or
  if the transpose has a different number of nodes or arcs: it panicked.

- `build ef` does not need the `.properties` file if the number of nodes is
  specified and the `.offsets` file exists, as suggested by its documentation.

- `check ef` reports the first difference found as an error, instead of
  panicking, and checks the number of offsets in the `.ef` file.

- `to ascii` reports write errors instead of panicking.

- Storing an empty permutation in the `bit-field-vec` format caused a panic, and
  `transform map` applied to a graph with no nodes returned a graph with one
  node.

- `from arcs` shows its progress while reading the arcs, using `--num-arcs` to
  estimate the remaining time, and `analyze codes` uses `--log-interval` also
  when the Elias–Fano file does not exist: these options were ignored.

- The option `--seed` of `webgraph-dist hyperball` had no effect: it is now the
  seed of the hash function of the counters. Estimates are different from those
  of previous versions.

- `webgraph-rank birank` and `webgraph-rank pagerank` report invalid inputs
  as errors: a graph that is not bipartite with the sources first, a number
  of sources exceeding the number of nodes, or a preference vector of the
  wrong length or with invalid entries made them panic.

- `webgraph-dist hyperball` and `webgraph-dist exact-sum-sweep` take the
  transpose of the graph with `--transpose`: it was a positional argument
  following the basename, but the usage line listed it first, so following
  the usage line swapped the graph and its transpose, which `hyperball`
  accepted silently, computing the centralities of the transpose.

- The commands storing a slice (e.g., `run llp` storing its permutation),
  `from arcs` storing the `.nodes` file, `analyze stats`, and `to arcs`
  dropped their buffered writers without flushing them, which ignores write
  errors: on a full disk, they reported success after writing a truncated
  file.

- `webgraph-sccs` still specified the number of threads with `-j` instead of
  `-t`/`--num-threads`.

- The default of `--num-threads` built Rayon's global pool, with one thread
  per core, at the start of every command, whatever the number of threads
  requested; work done by mistake outside the pool of the command then ran
  silently on all cores.

- `from arcs`, when returning an error after sorting the arcs, and `check
  symm`, without an Elias–Fano file, dropped the sorted arcs outside the pool
  of the command: the removal of their temporary files built Rayon's global
  pool.

- `webgraph-dist hyperball` built HyperBall outside the pool of the command:
  the builder, querying the number of threads, built Rayon's global pool, and
  logged its number of threads instead of `--num-threads`.

- `transform transpose` sorted the arcs using the size of the global thread
  pool instead of `--num-threads`.

- `to bvgraph`, `transform perm`, and `transform symmetrize` (without a
  permutation or a transposed graph), when run in parallel without `--dcf`,
  did not print the suggestion to build or to use a degree cumulative
  function that the other commands splitting a graph print.

- The suggestion to build or to use a degree cumulative function was
  printed also with one thread, when the graph is not split.

- `check symm` on a graph that is not symmetric left the temporary files of
  the transpose of the graph in the temporary directory, as it exited while
  the transpose was alive.

- `run llp` checks that the degree cumulative function is consistent with
  the graph, as the other commands using it do: the one of another graph
  made the computation panic or leave the last nodes without updates.

- `build offsets` and `to endianness` relied on the flush performed when a
  bit writer is dropped to write the last bits of the offsets and of the
  graph, respectively: a write error was then reported by a panic, and it
  would go unnoticed with `dsi-bitstream` 0.10.3, which ignores the errors of
  that flush. They now flush explicitly.

- `from arcs`, `check symm` on a graph without an Elias–Fano file, and, with
  `--sequential`, `to bvgraph` with a permutation, `transform map`,
  `transform transpose`, and `transform symmetrize` sorted each batch of
  arcs using the global thread pool instead of a pool with `--num-threads`
  threads. As a consequence, `from_csv` requires a reader that is `Send`.
  `from arcs` also chose the number of partitions of the sorted arcs from
  the size of the global thread pool.

## [0.5.0] - 2026-10-12

### New

- New `transform perm` command that acts like `bvgraph to --perm`, but can
  be found easily.

- Extensive support for optionally loading a degree cumulative function
  to split work on a graph by arcs rather than by nodes.

- Everything reading or writing integers or floats has ASCII as default
  format, and JSON, Java and ε-serde storage of boxed slices or `BitFieldVec`
  instances as alternatives. Note that some commands previously defaulting to
  the Java format now default to ASCII.

- All command descriptions now have a zero-width space after the final period,
  to prevent Clap from stripping it.

- New `seq` subcommand providing bidirectional conversion between all
  available formats for sequences.

- Parallel DCF construction (by default) using `par_map_fold_ord`.

- New `webgraph analyze stats` command computes common statistics on the
  graph, similarly to the analogous Java command.

- Support for `HyperLogLog8` from the CLI.

### Changed

- License is now MIT or Apache.

- Upgraded to ε-serde 0.13.2, whose file format is incompatible with that
  of previous versions: all `.ef` and `.dcf` files must be rebuilt with
  `webgraph build ef` and `webgraph build dcf`.

- All dependencies have been upgraded to their latest version, except for
  `sysinfo`, which is kept at the version used by `dsi-progress-logger`.

- The number of threads is now specified `-t`/`--num-threads` instead of `-j`.
  Consequently, in LLP `gain_threshold` has short name `-G` instead of `-t`.

- `webgraph transform` now defaults to the parallel version.

- Removed dependency from `common_traits`, replaced by `num-traits`.

- `to bvgraph` default endianness is now the source endianness (it
  used to be big endian).

- Complete overhaul of the loading/storing framework for slices of values (like
  permutations); the framework is now based on `usize` rather than `u64`, and it
  is available also on 32-bit platforms (except for Java 64-bit permutations).

- Load methods return boxed slices when they do not return specific types (e.g.,
  `JavaPermutation`).

- Except for storing floats, all JSON I/O is handled by `serde_json`.

- `*Vector*` types are now `*Slice*` types.

- `GlobalArgs` has been removed, and the log interval is now passed as an
  argument to the commands that need it.

- Help is wrapped to at most 100 columns.

- Subcommand descriptions start from the same line of the subcommand, but option
  descriptions are forced on the next line.

- All commands that benefit from parallel execution will try to use it, and
  refuse to execute sequential code unless the user explicitly asks for it.

- `simplify` is now `symmetrize`, with an option to remove self-loops (i.e., the
  old `simplify` behavior).

- A new macro `par_comp_lenders!` replaces the methods `par_comp_endianness*`
  from the `webgraph` crate.

- New `--no-perm` option to the LLP command that uses the identity instead
  of a random permutation for updates.

- The `ChunksIter` iterator of `analyze::codes` has been removed, as
  `analyze codes` now uses `par_node_apply`.

### Fixed

- Using `--dcf` on a graph without arcs caused a panic.

- `transform transpose`, `transform map`, `transform symmetrize`, and
  `to bvgraph` with `--dcf` split the graph using the size of the global
  thread pool instead of `--num-threads`.

- `bench bf-visit` ignored `--mmap` unless `--static` was specified.

- `webgraph-dist hyperball` did not check that the degree cumulative
  function matched the graph.

- `from arcs` counts `--lines-to-skip` after ignoring comment lines, as
  documented, and fails when no arcs are read instead of exiting
  successfully without producing a graph; `to arcs --labels` no longer
  loses an empty label on the last line.

- `perm comp` verifies that its inputs are permutations (unless
  `--no-check` is passed), `check ef` compares the final Elias-Fano entry
  against the graph length, `bench bvgraph` rejects empty graphs,
  `--max-ref-count` values below -1 are rejected at parse time, and
  `run llp --perm` produces an empty permutation for empty graphs.

- `to endianness` wrote the offsets shifted by one node (missing the initial
  zero), corrupting random access on converted graphs.

- The `rank` commands now load little-endian graphs; `pagerank` no longer
  binds `-t` to both `--threshold` and `--num-threads`.

- An unknown `endianness` property value is reported as an error instead of a
  panic, and `build ef`/`build dcf`/`check ef`/`bench bvgraph`/`from arcs
  --labels` return contextual errors on malformed properties files or I/O
  failures.

- `analyze stats` rejects zero-node graphs and empty `--scc-sizes` files
  instead of emitting NaN/sentinel statistics or panicking.

- Sequential transposition was using big-endian format regardless of the
  specified endianness.

- The setting of the log interval does not appear anymore in all commands, but
  just in the ones that do logging.

- `to ascii` was never calling `ProgressLog::update`.

- `to endianness` was using an additional `length` property that is not
  part of the properties emitted by Java code, making it impossible to change endianness
  of graphs compressed in Java.

- `webgraph-dist hyperball` and `webgraph-dist exact-sum-sweep` were always
  loading graphs as big-endian, making it impossible to use them on
  little-endian graphs.

- `to bvgraph` was silently ignoring the `--dcf` option when a permutation
  was specified; the degree cumulative function is now used to balance the
  parallel permutation phase by arcs.

### Improved

- All transformations use the new declarative framework for parallelization.

## [0.4.2] - 2026-05-01

### Fixed

- The dependency on `dsi-progress-logger` is no longer pinned to version
  0.8.2, so that dependents can use later versions. This release has the
  same sources as 0.4.1: it was published from the same commit, with just
  this change, so there is no corresponding tag.

## [0.4.1] - 2026-02-23

### New

- New `webgraph-rank` CLI supporting centrality measures.

- Support for loading vectors parallel to previous support for writing vectors.

### Improved

- Floats without a specified precision are now printed using the `zmij` crate,
  which brings a 3-4x speed improvement.

## [0.4.0] - 2026-02-18

### New

- Support for π codes in the CLI tools.

- `webgraph-dist` now supports running the ExactSumSweep algorithm.

### Changed

- Moved to `rand` 0.10.0.

### Fixed

- Check CLI commands `ef` and `eq` lacked endianness support.

## [0.3.0] - 2025-11-28

### Changed

- Switched to the 2024 edition.

## [0.2.0] - 2025-11-15

### Changed

- Code has been updated to the new WebGraph version.

## [0.1.0] - 2025-05-23

### Changed

- Layered Label Propagation is now accessed through the `webgraph-algo` CLI.
