/*
 * SPDX-FileCopyrightText: 2026 Sebastiano Vigna
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

use clap::{Command, CommandFactory};

/// Returns the leaf subcommands of a command, built, with their full names.
fn leaves(cmd: &mut Command, prefix: String, out: &mut Vec<(String, Command)>) {
    cmd.build();
    if cmd.get_subcommands().next().is_none() {
        out.push((prefix, cmd.clone()));
        return;
    }
    for sub in cmd.get_subcommands_mut() {
        if sub.get_name() == "help" {
            continue;
        }
        let name = format!("{prefix} {}", sub.get_name());
        leaves(sub, name, out);
    }
}

/// Returns the position in `usage` of the value name of a positional
/// argument, written as `<NAME>`, `[NAME]`, or as a member of a group such as
/// `<NAME|--option>`; occurrences as the value of an option are skipped.
fn position(usage: &str, name: &str) -> Option<usize> {
    let bytes = usage.as_bytes();
    usage.match_indices(name).map(|(i, _)| i).find(|&i| {
        let before = if i > 0 { bytes[i - 1] } else { b' ' };
        let after = bytes.get(i + name.len()).copied().unwrap_or(b' ');
        let opens = matches!(before, b'<' | b'[' | b'|');
        let closes = matches!(after, b'>' | b']' | b'|' | b'.');
        // The value of an option is preceded by "--option <"
        let is_option_value = before == b'<' && usage[..i - 1].ends_with(' ') && {
            let word = usage[..i - 1].trim_end().rsplit(' ').next().unwrap_or("");
            word.starts_with('-')
        };
        opens && closes && !is_option_value
    })
}

/// Checks that the usage line of every command lists its positional arguments
/// in the order in which they are parsed.
///
/// Regression: clap puts the required argument groups first in the usage
/// line; `hyperball` had a positional transpose in a required group after the
/// basename, so its usage line asked for the transpose first, and following it
/// swapped the graph and its transpose silently.
#[test]
fn test_usage_lists_positionals_in_parse_order() {
    let mut commands = Vec::new();
    for mut root in [
        webgraph_cli::Cli::command(),
        webgraph_cli::dist::Cli::command(),
        webgraph_cli::rank::Cli::command(),
        webgraph_cli::sccs::Cli::command(),
    ] {
        let name = root.get_name().to_string();
        leaves(&mut root, name, &mut commands);
    }
    assert!(
        commands.len() > 30,
        "only {} commands found",
        commands.len()
    );

    let mut errors = Vec::new();
    for (name, mut cmd) in commands {
        let usage = cmd.render_usage().to_string();
        let mut positionals: Vec<_> = cmd.get_positionals().collect();
        positionals.sort_by_key(|arg| arg.get_index());
        let mut last = None;
        for arg in positionals {
            let value_name = arg
                .get_value_names()
                .and_then(|names| names.first())
                .map(|name| name.to_string())
                .unwrap_or_else(|| arg.get_id().as_str().to_uppercase());
            match position(&usage, &value_name) {
                None => errors.push(format!("{name}: {value_name} not found in {usage:?}")),
                Some(pos) => {
                    if let Some((prev_pos, prev_name)) = &last {
                        if pos < *prev_pos {
                            errors.push(format!(
                                "{name}: {value_name} is parsed after {prev_name} but comes before it in {usage:?}"
                            ));
                        }
                    }
                    last = Some((pos, value_name));
                }
            }
        }
    }
    assert!(errors.is_empty(), "{}", errors.join("\n"));
}
