/*
 * SPDX-FileCopyrightText: 2026 Sebastiano Vigna
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

// The CLI loads graphs and Elias-Fano structures through mmap, which Miri
// does not support (same convention as the other CLI integration tests).
#![cfg(not(miri))]

mod common;

use anyhow::Result;
use webgraph_cli::cli_main;

#[test]
fn test_build_ef_missing_nodes_property() -> Result<()> {
    // Regression: a .properties file without the 'nodes' key panicked on
    // unwrap instead of returning a contextual error.
    let tmp = tempfile::tempdir()?;
    let basename = tmp.path().join("bad");
    std::fs::write(basename.with_extension("properties"), "endianness = big\n")?;
    std::fs::write(basename.with_extension("graph"), b"")?;
    std::fs::write(basename.with_extension("offsets"), b"")?;
    let base = basename.display().to_string();
    let res = cli_main(vec!["webgraph", "build", "ef", &base]);
    assert!(res.is_err(), "expected error, got {res:?}");
    Ok(())
}

#[test]
fn test_unknown_endianness_is_an_error() -> Result<()> {
    // Regression: an unrecognized 'endianness' property panicked every
    // command dispatcher instead of returning an error.
    let tmp = tempfile::tempdir()?;
    let basename = tmp.path().join("weird");
    std::fs::write(
        basename.with_extension("properties"),
        "endianness = middle\nnodes = 1\narcs = 0\n",
    )?;
    std::fs::write(basename.with_extension("graph"), b"")?;
    let base = basename.display().to_string();
    let res = cli_main(vec!["webgraph", "build", "offsets", &base]);
    assert!(res.is_err(), "expected error, got {res:?}");
    Ok(())
}

#[test]
fn test_from_arcs_all_malformed_is_an_error() -> Result<()> {
    use clap::Parser;
    // Regression: an input where every line was skipped as malformed logged
    // an error but exited successfully, producing no graph.
    let tmp = tempfile::tempdir()?;
    let dst = tmp.path().join("out").display().to_string();
    let args =
        webgraph_cli::from::arcs::CliArgs::try_parse_from(["arcs", "--num-nodes", "3", &dst])?;
    // Spaces instead of tabs: every line is skipped as malformed.
    let res = webgraph_cli::from::arcs::from_csv(args, std::io::Cursor::new("0 1\n1 2\n"));
    assert!(res.is_err(), "expected error, got {res:?}");
    Ok(())
}

#[test]
fn test_from_arcs_lines_to_skip_ignores_comments() -> Result<()> {
    use clap::Parser;
    // Regression: --lines-to-skip counted comment lines, contrary to its
    // documentation ("Number of lines to skip, ignoring comment lines").
    let tmp = tempfile::tempdir()?;
    let dst = tmp.path().join("skip").display().to_string();
    let args = webgraph_cli::from::arcs::CliArgs::try_parse_from([
        "arcs",
        "--num-nodes",
        "3",
        "--lines-to-skip",
        "1",
        &dst,
    ])?;
    webgraph_cli::from::arcs::from_csv(args, std::io::Cursor::new("# header\n0\t1\n1\t2\n"))?;
    // The first data line (0 -> 1) is skipped; only 1 -> 2 remains.
    let props = std::fs::read_to_string(format!("{dst}.properties"))?;
    assert!(props.contains("arcs=1"), "properties: {props}");
    Ok(())
}

#[test]
fn test_perm_comp_rejects_non_permutations() -> Result<()> {
    // Regression: 'perm comp' panicked on out-of-range values and silently
    // composed duplicate values into a non-permutation.
    let tmp = tempfile::tempdir()?;
    let good = tmp.path().join("good.txt");
    let out_of_range = tmp.path().join("oor.txt");
    let duplicated = tmp.path().join("dup.txt");
    let dst = tmp.path().join("out.txt");
    std::fs::write(&good, "1\n0\n")?;
    std::fs::write(&out_of_range, "0\n2\n")?;
    std::fs::write(&duplicated, "0\n0\n")?;
    let (good, out_of_range, duplicated, dst) = (
        good.display().to_string(),
        out_of_range.display().to_string(),
        duplicated.display().to_string(),
        dst.display().to_string(),
    );
    let res = cli_main(vec!["webgraph", "perm", "comp", &dst, &good, &out_of_range]);
    assert!(res.is_err(), "out-of-range accepted: {res:?}");
    let res = cli_main(vec!["webgraph", "perm", "comp", &dst, &good, &duplicated]);
    assert!(res.is_err(), "duplicate accepted: {res:?}");
    // --no-check skips the validation, composing even a non-permutation.
    cli_main(vec![
        "webgraph",
        "perm",
        "comp",
        "--no-check",
        &dst,
        &good,
        &duplicated,
    ])?;
    cli_main(vec!["webgraph", "perm", "comp", &dst, &good, &good])?;
    let composed = std::fs::read_to_string(&dst)?;
    assert_eq!(composed.trim(), "0\n1");
    Ok(())
}

#[test]
fn test_permuting_rejects_non_permutations() -> Result<()> {
    use dsi_bitstream::prelude::BE;
    use webgraph::graphs::vec_graph::VecGraph;
    // Regression: the commands applying a permutation to a graph did not check
    // it, so a duplicate value silently merged two nodes, and a permutation of
    // the wrong length could be accepted or cause a panic.
    let tmp = tempfile::tempdir()?;
    let path = |name: &str| tmp.path().join(name).display().to_string();
    let (src, dst, perm) = (path("src"), path("dst"), path("perm"));
    // A cycle: merging nodes 2 and 3 does not create duplicate arcs
    common::compress_with_ef::<BE>(&VecGraph::from_arcs([(0, 1), (1, 2), (2, 3), (3, 0)]), &src)?;

    for (content, valid) in [
        ("3\n2\n0\n1\n", true),
        ("0\n1\n2\n2\n", false),
        ("0\n1\n2\n4\n", false),
        ("0\n1\n2\n", false),
        ("0\n1\n2\n3\n4\n", false),
    ] {
        std::fs::write(&perm, content)?;
        for command in [
            vec![
                "transform",
                "symmetrize",
                "--permutation",
                &perm,
                &src,
                &dst,
            ],
            vec!["to", "bvgraph", "--permutation", &perm, &src, &dst],
            vec!["transform", "perm", &src, &dst, &perm],
        ] {
            for options in [
                vec!["--fmt", "ascii"],
                vec!["--fmt", "ascii", "--sequential"],
            ] {
                let args = [vec!["webgraph"], command.clone(), options].concat();
                let res = cli_main(args.clone());
                assert_eq!(res.is_ok(), valid, "{args:?} with {content:?}: {res:?}");
            }
        }
    }
    Ok(())
}

#[test]
fn test_max_ref_count_validation() {
    use clap::Parser;
    // Regression: --max-ref-count -2 passed argument parsing and panicked
    // later in the CompFlags conversion.
    assert!(
        webgraph_cli::from::arcs::CliArgs::try_parse_from([
            "arcs",
            "--num-nodes",
            "3",
            "--max-ref-count",
            "-2",
            "out",
        ])
        .is_err()
    );
    let args = webgraph_cli::from::arcs::CliArgs::try_parse_from([
        "arcs",
        "--num-nodes",
        "3",
        "--max-ref-count",
        "-1",
        "out",
    ])
    .unwrap();
    assert_eq!(args.ca.max_ref_count, -1);
    let flags: webgraph::prelude::CompFlags = args.ca.into();
    assert_eq!(flags.max_ref_count, usize::MAX);
}

#[test]
fn test_run_llp_empty_graph() -> Result<()> {
    // Regression: 'run llp' with --perm on an empty graph failed with
    // "No labels were found" because the label-computation stage stores no
    // files for zero nodes; the permutation is now empty.
    use dsi_bitstream::prelude::BE;
    use webgraph::graphs::vec_graph::VecGraph;
    let tmp = tempfile::tempdir()?;
    let base = tmp.path().join("empty").display().to_string();
    common::compress_with_ef::<BE>(&VecGraph::empty(0), &base)?;
    cli_main(vec!["webgraph", "build", "dcf", &base])?;
    let perm = tmp.path().join("empty.perm").display().to_string();
    cli_main(vec!["webgraph", "run", "llp", &base, &perm])?;
    assert_eq!(std::fs::read_to_string(&perm)?.trim(), "");
    Ok(())
}

#[test]
fn test_run_llp_dcf_of_another_graph() -> Result<()> {
    // Regression: 'run llp' did not check the DCF against the graph, so a
    // DCF of a larger graph made the sequential decoding read past the last
    // node and panic.
    use dsi_bitstream::prelude::BE;
    use webgraph::graphs::vec_graph::VecGraph;
    let tmp = tempfile::tempdir()?;
    let small = tmp.path().join("small").display().to_string();
    let large = tmp.path().join("large").display().to_string();
    common::compress_with_ef::<BE>(
        &VecGraph::from_arcs([(0, 1), (1, 0), (1, 2), (2, 1), (2, 0), (0, 2)]),
        &small,
    )?;
    common::compress_with_ef::<BE>(
        &VecGraph::from_arcs([(0, 1), (1, 0), (1, 2), (2, 1), (3, 4), (4, 3)]),
        &large,
    )?;
    cli_main(vec!["webgraph", "build", "dcf", &large])?;
    std::fs::copy(format!("{large}.dcf"), format!("{small}.dcf"))?;
    let labels = tmp.path().join("small.llp").display().to_string();
    let res = cli_main(vec!["webgraph", "run", "llp", "--no-perm", &small, &labels]);
    let err = res.expect_err("a DCF of another graph must be rejected");
    assert!(
        format!("{err:#}").contains("DCF"),
        "unexpected error: {err:#}"
    );
    Ok(())
}

#[test]
fn test_run_llp_seq_min_frac_out_of_range() {
    use clap::Parser;
    // Regression: values outside [0..1], or NaN, were accepted and silently
    // made every chunk, or no chunk, be scanned sequentially.
    for value in ["-0.5", "1.5", "NaN"] {
        let res = webgraph_cli::run::llp::CliArgs::try_parse_from([
            "llp",
            "--no-perm",
            "--seq-min-frac",
            value,
            "basename",
            "labels",
        ]);
        assert!(res.is_err(), "{value} was accepted");
    }
    let res = webgraph_cli::run::llp::CliArgs::try_parse_from([
        "llp",
        "--no-perm",
        "--seq-min-frac",
        "0.5",
        "basename",
        "labels",
    ]);
    assert!(res.is_ok(), "{res:?}");
}

#[test]
fn test_endianness_validation() {
    use clap::Parser;
    // Regression: an unknown endianness was reported only after sorting the
    // arcs.
    let parse = |endianness| {
        webgraph_cli::transform::transpose::CliArgs::try_parse_from([
            "transpose",
            "-E",
            endianness,
            "src",
            "dst",
        ])
    };
    assert!(parse("middle").is_err());
    for endianness in ["big", "little"] {
        assert_eq!(
            parse(endianness).unwrap().common.ca.endianness.as_deref(),
            Some(endianness)
        );
    }
}

#[test]
fn test_memory_usage_suffixes() -> Result<()> {
    use webgraph::utils::MemoryUsage;
    use webgraph_cli::memory_usage_parser;
    // Regression: B without a multiplier was rejected.
    assert!(matches!(
        memory_usage_parser("1000B")?,
        MemoryUsage::MemorySize(1000)
    ));
    assert!(matches!(
        memory_usage_parser("2KiB")?,
        MemoryUsage::MemorySize(2048)
    ));
    assert!(matches!(
        memory_usage_parser("2k")?,
        MemoryUsage::BatchSize(2000)
    ));
    assert!(memory_usage_parser("2x").is_err());
    Ok(())
}

#[test]
fn test_run_llp_without_outputs_is_an_error() {
    // Regression: the command did nothing, but reported success.
    let err = cli_main(vec!["webgraph", "run", "llp", "basename"]).unwrap_err();
    assert!(err.to_string().contains("--work-dir"), "{err}");
}

#[test]
fn test_perm_comp_without_inputs() {
    use clap::Parser;
    // Regression: the command panicked.
    assert!(webgraph_cli::perm::comp::CliArgs::try_parse_from(["comp", "dst"]).is_err());
}

#[test]
fn test_hyperball_log2m_validation() {
    use clap::Parser;
    // Regression: values outside [4 . . 31] caused a panic.
    let parse = |log2m| {
        webgraph_cli::dist::hyperball::CliArgs::try_parse_from([
            "hyperball",
            "--symm",
            "-m",
            log2m,
            "basename",
        ])
    };
    for log2m in ["3", "32"] {
        assert!(parse(log2m).is_err(), "{log2m} was accepted");
    }
    for log2m in ["4", "31"] {
        assert!(parse(log2m).is_ok(), "{log2m} was rejected");
    }
}

/// Checks that the commands reading and writing a graph refuse to overwrite
/// their source.
#[test]
fn test_output_over_source_is_an_error() -> Result<()> {
    use dsi_bitstream::prelude::BE;
    // Regression: on Linux, some commands crashed and destroyed the source.
    let graph = webgraph::graphs::vec_graph::VecGraph::from_arcs([(0, 1), (1, 2), (2, 0)]);
    let dir = tempfile::tempdir()?;
    let path = |name: &str| dir.path().join(name).display().to_string();
    let (src, other, map) = (path("src"), path("other"), path("map"));
    common::compress_with_ef::<BE>(&graph, &src)?;
    common::compress_with_ef::<BE>(&graph, &other)?;
    std::fs::write(&map, "0\n1\n2\n")?;
    // The same file with a different path
    let alias = dir.path().join(".").join("src").display().to_string();
    let before = std::fs::read(path("src.graph"))?;

    for args in [
        vec!["to", "bvgraph", &src, &alias],
        vec!["to", "endianness", &src, &alias],
        vec!["transform", "transpose", &src, &alias],
        vec!["transform", "symmetrize", &src, &alias],
        vec![
            "transform",
            "symmetrize",
            "--transpose",
            &src,
            &other,
            &alias,
        ],
        vec!["transform", "map", "--fmt", "ascii", &src, &alias, &map],
        vec!["transform", "perm", "--fmt", "ascii", &src, &alias, &map],
    ] {
        let err = cli_main([&["webgraph"], &args[..]].concat()).unwrap_err();
        assert!(
            err.to_string().contains("would overwrite"),
            "{args:?}: {err}"
        );
        assert_eq!(std::fs::read(path("src.graph"))?, before);
    }
    Ok(())
}

#[test]
fn test_exact_sum_sweep_invalid_graphs() -> Result<()> {
    use dsi_bitstream::prelude::BE;
    use webgraph::graphs::vec_graph::VecGraph;
    use webgraph_cli::dist::ess;
    // Regression: these graphs caused a panic.
    let dir = tempfile::tempdir()?;
    let path = |name: &str| dir.path().join(name).display().to_string();
    let (empty, two, three) = (path("empty"), path("two"), path("three"));
    common::compress_with_ef::<BE>(&VecGraph::empty(0), &empty)?;
    common::compress_with_ef::<BE>(&VecGraph::from_arcs([(0, 1), (1, 0)]), &two)?;
    common::compress_with_ef::<BE>(&VecGraph::from_arcs([(0, 1), (1, 2), (2, 0)]), &three)?;

    let run = |args: &[&str]| {
        use clap::Parser;
        ess::main(ess::CliArgs::try_parse_from(
            [&["ess", "radius"], args].concat(),
        )?)
    };
    assert!(run(&[&empty, "--symm"]).is_err());
    assert!(run(&[&two, "--transpose", &three]).is_err());
    run(&[&two, "--transpose", &two])
}

#[test]
fn test_ef_checks() -> Result<()> {
    use dsi_bitstream::prelude::BE;
    use webgraph::graphs::vec_graph::VecGraph;
    let dir = tempfile::tempdir()?;
    let path = |name: &str| dir.path().join(name).display().to_string();
    let (a, b) = (path("a"), path("b"));
    common::compress_with_ef::<BE>(&VecGraph::from_arcs([(0, 1), (1, 2), (2, 0)]), &a)?;
    common::compress_with_ef::<BE>(&VecGraph::from_arcs([(0, 1), (1, 0)]), &b)?;
    cli_main(vec!["webgraph", "check", "ef", &a])?;

    // Regression: the .properties file was necessary even if the number of
    // nodes was specified.
    let ef = std::fs::read(path("a.ef"))?;
    std::fs::remove_file(path("a.ef"))?;
    std::fs::rename(path("a.properties"), path("properties"))?;
    cli_main(vec!["webgraph", "build", "ef", &a, "3"])?;
    assert_eq!(std::fs::read(path("a.ef"))?, ef);
    std::fs::rename(path("properties"), path("a.properties"))?;

    // Regression: 'check ef' panicked if the files were not consistent.
    std::fs::copy(path("b.ef"), path("a.ef"))?;
    assert!(cli_main(vec!["webgraph", "check", "ef", &a]).is_err());
    Ok(())
}

#[test]
fn test_transform_map_empty_graph() -> Result<()> {
    use dsi_bitstream::prelude::BE;
    use webgraph::graphs::vec_graph::VecGraph;
    // Regression: the result had one node.
    let dir = tempfile::tempdir()?;
    let path = |name: &str| dir.path().join(name).display().to_string();
    let (src, dst, map) = (path("src"), path("dst"), path("map"));
    common::compress_with_ef::<BE>(&VecGraph::empty(0), &src)?;
    std::fs::write(&map, "")?;
    cli_main(vec![
        "webgraph",
        "transform",
        "map",
        "--fmt",
        "ascii",
        &src,
        &dst,
        &map,
    ])?;
    let properties = std::fs::read_to_string(path("dst.properties"))?;
    assert!(properties.contains("nodes=0\n"), "{properties}");
    Ok(())
}

#[test]
fn test_sccs_empty_graph() -> Result<()> {
    use dsi_bitstream::prelude::BE;
    use webgraph::graphs::vec_graph::VecGraph;
    // Regression: the maximum component was computed as the number of
    // components minus one, which underflowed.
    let dir = tempfile::tempdir()?;
    let path = |name: &str| dir.path().join(name).display().to_string();
    let (graph, sccs, sizes) = (path("empty"), path("sccs"), path("sizes"));
    common::compress_with_ef::<BE>(&VecGraph::empty(0), &graph)?;
    for renumber in [false, true] {
        let mut args = vec!["webgraph-sccs", "--sizes", &sizes, &graph, &sccs];
        if renumber {
            args.insert(1, "--renumber");
        }
        webgraph_cli::sccs::cli_main(args)?;
        assert_eq!(std::fs::read_to_string(&sccs)?, "");
        assert_eq!(std::fs::read_to_string(&sizes)?, "");
    }
    Ok(())
}
