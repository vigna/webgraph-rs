/*
 * SPDX-FileCopyrightText: 2026 Sebastiano Vigna
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

#![cfg(not(miri))]

use anyhow::Result;
use dsi_bitstream::prelude::BE;
use webgraph::labels::bitstream::BitStreamStoreLabelsConf;
use webgraph::traits::bit_serde::FixedWidth;
use webgraph::traits::{StoreLabels, StoreLabelsConf};

/// Checks that a zstd-compressed label part is a complete zstd frame once
/// the storage has been flushed and dropped, and that it decompresses to the
/// labels written.
#[test]
fn test_zstd_part_is_complete_frame() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let labels_path = dir.path().join("labels");
    let offsets_path = dir.path().join("offsets");
    let conf = BitStreamStoreLabelsConf::<BE, _>::new(FixedWidth::<u32>::new()).zstd();
    let mut storage = conf.new_storage(&labels_path, &offsets_path)?;
    storage.init()?;
    for node in 0..100_u32 {
        storage.push_node()?;
        for label in 0..node % 4 {
            storage.push_label(&(node * 4 + label))?;
        }
    }
    storage.flush()?;
    let label_bits = storage.label_written_bits();
    drop(storage);

    let data = zstd::stream::decode_all(std::fs::File::open(&labels_path)?)?;
    assert_eq!(label_bits, 150 * 32);
    assert!(data.len() as u64 * 8 >= label_bits);
    let expected: Vec<u8> = (0..100_u32)
        .flat_map(|node| (0..node % 4).map(move |label| node * 4 + label))
        .flat_map(u32::to_be_bytes)
        .collect();
    assert_eq!(&data[..expected.len()], expected.as_slice());
    Ok(())
}
