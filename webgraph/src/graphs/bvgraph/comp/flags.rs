/*
 * SPDX-FileCopyrightText: 2023 Inria
 * SPDX-FileCopyrightText: 2023 Sebastiano Vigna
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

use anyhow::{Context, Result, bail, ensure};
use dsi_bitstream::dispatch::Codes;
use dsi_bitstream::traits::{BigEndian, Endianness, LittleEndian};
use std::collections::HashMap;

#[derive(Clone, Copy, Debug)]
#[cfg_attr(feature = "fuzz", derive(arbitrary::Arbitrary))]
/// The compression flags for reading or compressing a graph.
///
/// As documented, one code might set multiple values. This is done for
/// compatibility with the previous Java version of the library.
/// But the code optimizer will return the optimal codes for each of them,
/// so if it identifies some big saving from using different codes, we can consider
/// splitting them.
pub struct CompFlags {
    /// The instantaneous code to use to encode the `outdegrees`
    pub outdegrees: Codes,
    /// The instantaneous code to use to encode the `reference_offset`
    pub references: Codes,
    /// The instantaneous code to use to encode the `block_count`
    pub block_counts: Codes,
    /// The instantaneous code to use to encode the `blocks`
    pub blocks: Codes,
    /// The instantaneous code to use to encode the `interval_count`, `interval_start`, and `interval_len`.
    pub intervals: Codes,
    /// The instantaneous code to use to encode the `first_residual` and `residual`
    pub residuals: Codes,
    /// The minimum length of an interval to be compressed as (start, len)
    pub min_interval_length: usize,
    /// The number of previous nodes to use for reference compression
    pub compression_window: usize,
    /// The maximum recursion depth during decoding, this modulates the tradeoff
    /// between compression ratio and decoding speed
    pub max_ref_count: usize,
}

impl core::default::Default for CompFlags {
    fn default() -> Self {
        CompFlags {
            outdegrees: Codes::Gamma,
            references: Codes::Unary,
            block_counts: Codes::Gamma,
            blocks: Codes::Gamma,
            intervals: Codes::Gamma,
            residuals: Codes::Zeta(3),
            min_interval_length: 4,
            compression_window: 7,
            max_ref_count: 3,
        }
    }
}

/// The names of the six codes in the `compressionflags` property.
pub(crate) const CODE_NAMES: [&str; 6] = [
    "OUTDEGREES",
    "REFERENCES",
    "BLOCKS",
    "INTERVALS",
    "RESIDUALS",
    "BLOCK_COUNT",
];

const OLD_CODES: [Codes; 10] = [
    Codes::Unary,
    Codes::Gamma,
    Codes::Delta,
    Codes::Zeta(1),
    Codes::Zeta(2),
    Codes::Zeta(3),
    Codes::Zeta(4),
    Codes::Zeta(5),
    Codes::Zeta(6),
    Codes::Zeta(7),
];

impl CompFlags {
    /// Converts a string from the `compflags` field from the `.properties` file
    /// into which code to use.
    ///
    /// Note that ζ codes are supported both with parameterless names (e.g.,
    /// "ZETA") and with the parameter in the name (e.g., "ZETA3"), for
    /// compatibility with previous versions of the library.
    ///
    /// For CLI ergonomics and compatibility, this codes must be the same as
    /// those appearing in the `PrivCode` enum of the `webgraph-cli` crate.
    ///
    /// Returns `None` if the string is not recognized.
    pub fn code_from_str(s: &str, k: usize) -> Option<Codes> {
        match s.to_uppercase().as_str() {
            "UNARY" => Some(Codes::Unary),
            "GAMMA" => Some(Codes::Gamma),
            "DELTA" => Some(Codes::Delta),
            "ZETA" => Some(Codes::Zeta(k)),
            "OMEGA" => Some(Codes::Omega),
            "PI1" => Some(Codes::Pi(1)),
            "PI2" => Some(Codes::Pi(2)),
            "PI3" => Some(Codes::Pi(3)),
            "PI4" => Some(Codes::Pi(4)),
            "ZETA1" => Some(Codes::Zeta(1)),
            "ZETA2" => Some(Codes::Zeta(2)),
            "ZETA3" => Some(Codes::Zeta(3)),
            "ZETA4" => Some(Codes::Zeta(4)),
            "ZETA5" => Some(Codes::Zeta(5)),
            "ZETA6" => Some(Codes::Zeta(6)),
            "ZETA7" => Some(Codes::Zeta(7)),
            _ => None,
        }
    }

    pub const fn code_to_str(c: Codes, version: usize) -> Option<&'static str> {
        if version == 0 {
            match c {
                Codes::Unary => Some("UNARY"),
                Codes::Gamma => Some("GAMMA"),
                Codes::Delta => Some("DELTA"),
                Codes::Omega => Some("OMEGA"),
                Codes::Zeta(_) => Some("ZETA"),
                _ => None,
            }
        } else {
            match c {
                Codes::Unary => Some("UNARY"),
                Codes::Gamma => Some("GAMMA"),
                Codes::Delta => Some("DELTA"),
                Codes::Zeta(1) => Some("ZETA1"),
                Codes::Zeta(2) => Some("ZETA2"),
                Codes::Zeta(3) => Some("ZETA3"),
                Codes::Zeta(4) => Some("ZETA4"),
                Codes::Zeta(5) => Some("ZETA5"),
                Codes::Zeta(6) => Some("ZETA6"),
                Codes::Zeta(7) => Some("ZETA7"),
                Codes::Omega => Some("OMEGA"),
                Codes::Pi(1) => Some("PI1"),
                Codes::Pi(2) => Some("PI2"),
                Codes::Pi(3) => Some("PI3"),
                Codes::Pi(4) => Some("PI4"),
                _ => None,
            }
        }
    }

    /// Returns the six codes, in the order of [`CODE_NAMES`].
    pub(crate) const fn codes(&self) -> [Codes; 6] {
        [
            self.outdegrees,
            self.references,
            self.blocks,
            self.intervals,
            self.residuals,
            self.block_counts,
        ]
    }

    /// Returns mutable references to the six codes, in the order of
    /// [`CODE_NAMES`].
    const fn codes_mut(&mut self) -> [&mut Codes; 6] {
        [
            &mut self.outdegrees,
            &mut self.references,
            &mut self.blocks,
            &mut self.intervals,
            &mut self.residuals,
            &mut self.block_counts,
        ]
    }

    fn contains_new_codes(&self) -> bool {
        self.codes().iter().any(|code| !OLD_CODES.contains(code))
    }

    pub fn to_properties<E: Endianness>(&self, stats: &super::CompStats) -> Result<String> {
        let num_nodes = stats.num_nodes;
        let num_arcs = stats.num_arcs;
        let bitstream_len = stats.written_bits;
        let mut s = String::new();
        s.push_str("#BVGraph properties\n");
        s.push_str("graphclass=it.unimi.dsi.webgraph.BVGraph\n");

        // Version 1 if we have little-endian or new codes
        let version = (core::any::TypeId::of::<E>() != core::any::TypeId::of::<BigEndian>()
            || self.contains_new_codes()) as usize;

        s.push_str(&format!("version={version}\n"));
        s.push_str(&format!("endianness={}\n", E::NAME));

        s.push_str(&format!("nodes={num_nodes}\n"));
        s.push_str(&format!("arcs={num_arcs}\n"));
        s.push_str(&format!("minintervallength={}\n", self.min_interval_length));
        // Java parses this property as an int, and represents infinity with the
        // maximum int
        s.push_str(&format!(
            "maxrefcount={}\n",
            self.max_ref_count.min(i32::MAX as usize)
        ));
        s.push_str(&format!("windowsize={}\n", self.compression_window));
        // Ratios are emitted only when their denominators are meaningful:
        // zero-node or zero-arc graphs would produce NaN/inf values, which
        // Java-compatible property consumers may reject.
        let n = num_nodes as f64;
        if num_nodes > 0 {
            s.push_str(&format!("avgref={:.3}\n", stats.tot_ref as f64 / n));
            s.push_str(&format!("avgdist={:.3}\n", stats.tot_dist as f64 / n));
            s.push_str(&format!("bitspernode={}\n", bitstream_len as f64 / n));
        }
        if num_arcs > 0 {
            s.push_str(&format!(
                "bitsperlink={}\n",
                bitstream_len as f64 / num_arcs as f64
            ));
        }
        s.push_str(&format!("length={bitstream_len}\n"));

        fn stirling(n: f64) -> f64 {
            n * (n.ln() - 1.0) + 0.5 * (2.0 * std::f64::consts::PI * n).ln()
        }

        // We compute in floating point to avoid overflows
        let n_squared = num_nodes as f64 * num_nodes as f64;
        if num_arcs > 0 && (num_arcs as f64) < n_squared {
            let theoretical_bound = (stirling(n_squared)
                - stirling(num_arcs as f64)
                - stirling(n_squared - num_arcs as f64))
                / 2.0_f64.ln();
            s.push_str(&format!(
                "compratio={:.3}\n",
                bitstream_len as f64 / theoretical_bound
            ));
        }

        // Only codes different from the default ones are listed, except that the
        // code for block counts is listed also when the code for blocks is, as
        // from_properties would otherwise assume that they are the same
        let default = Self::default();
        let list_block_counts = self.blocks != default.blocks;
        let mut comp_flags = vec![];
        for ((name, code), default) in CODE_NAMES
            .into_iter()
            .zip(self.codes())
            .zip(default.codes())
        {
            if code != default || (name == "BLOCK_COUNT" && list_block_counts) {
                let code_str = Self::code_to_str(code, version).with_context(|| {
                    format!(
                        "Code {code:?} is not supported for {} in version {version}",
                        name.to_lowercase()
                    )
                })?;
                comp_flags.push(format!("{name}_{code_str}"));
            }
        }
        s.push_str(&format!("compressionflags={}\n", comp_flags.join("|")));
        if version == 0 {
            // check that if a k is specified, it is the same for all codes
            let mut k = None;
            for code in self.codes() {
                if let Codes::Zeta(new_k) = code {
                    if let Some(old_k) = k {
                        ensure!(
                            old_k == new_k,
                            "Only one value of k is supported in version 0 \
                             (the Java-compatible 'zetak' property is global); \
                             got both zeta_{old_k} and zeta_{new_k}"
                        )
                    }
                    k = Some(new_k)
                }
            }
            // if no k was specified, use the default one (3)
            s.push_str(&format!("zetak={}\n", k.unwrap_or(3)));
        }
        Ok(s)
    }

    /// Converts the decoded `.properties` file into a `CompFlags` struct.
    /// Also checks that the endianness is correct.
    ///
    /// If the code for block counts is not specified, it is γ for graphs
    /// compressed by the Java version, which have no `endianness` property, and
    /// the code for blocks for all other graphs, as previous versions of this
    /// library used the same code for both.
    pub fn from_properties<E: Endianness>(map: &HashMap<String, String>) -> Result<Self> {
        let endianness = super::super::endianness_property(map);
        anyhow::ensure!(
            endianness == E::NAME,
            "Wrong endianness, got {} while expected {}",
            endianness,
            E::NAME
        );
        // check that the version was properly set for LE
        if core::any::TypeId::of::<E>() == core::any::TypeId::of::<LittleEndian>() {
            let version = map
                .get("version")
                .map(|x| x.parse::<u32>())
                .transpose()
                .context("Invalid 'version' property")?;
            anyhow::ensure!(
                version == Some(1),
                "Wrong version, got {} while expected 1",
                map.get("version").map_or("None", String::as_str)
            );
        }

        let mut cf = CompFlags::default();
        let mut k = 3;
        if let Some(spec_k) = map.get("zetak") {
            let spec_k = spec_k.parse::<usize>()?;
            if !(1..=7).contains(&spec_k) {
                bail!("Only ζ₁-ζ₇ are supported");
            }
            k = spec_k;
        }
        // The Java version does not list the default codes, but the default
        // code for residuals depends on zetak
        cf.residuals = Codes::Zeta(k);
        let mut has_block_counts = false;
        if let Some(comp_flags) = map.get("compressionflags") {
            if !comp_flags.is_empty() {
                for flag in comp_flags.split('|').map(str::trim) {
                    // BLOCK_COUNT contains an underscore
                    let (name, code) = flag
                        .rsplit_once('_')
                        .with_context(|| format!("Invalid compression flag {flag}"))?;
                    let code = CompFlags::code_from_str(code, k)
                        .with_context(|| format!("Unknown code in compression flag {flag}"))?;
                    if name == "OFFSETS" {
                        ensure!(code == Codes::Gamma, "Only γ code is supported for offsets");
                    } else {
                        let i = CODE_NAMES
                            .iter()
                            .position(|&n| n == name)
                            .with_context(|| format!("Unknown compression flag {flag}"))?;
                        *cf.codes_mut()[i] = code;
                        has_block_counts |= name == "BLOCK_COUNT";
                    }
                }
            }
        }
        if !has_block_counts && map.contains_key("endianness") {
            cf.block_counts = cf.blocks;
        }
        if let Some(compression_window) = map.get("windowsize") {
            cf.compression_window = compression_window.parse()?;
        }
        if let Some(min_interval_length) = map.get("minintervallength") {
            cf.min_interval_length = min_interval_length.parse()?;
        }
        if let Some(max_ref_count) = map.get("maxrefcount") {
            cf.max_ref_count = max_ref_count.parse()?;
        }
        Ok(cf)
    }
}
