//! Physical GPU and MIG slice identity, human-readable naming, per-device
//! utilization series assembly, and MIG board inventory.

use std::collections::{BTreeMap, BTreeSet};

use crate::insight::patterns::device_listing_order;
use crate::job::{GpuDeviceSampleRow, MigCoveredParents, is_mig_slice_row};
use crate::time_util::parse_rfc3339_utc_unix;

use super::{DeviceSeries, MigBoard};

/// Distinct physical GPUs among `gpu_rows`, meant for the rows of one sample.
///
/// A physical row counts once per node and device key
/// ([`device_key_for_row`]). The MIG slices of a board ([`is_mig_slice_row`])
/// count as that one board, whether or not the board has a row of its own. A
/// slice that names no parent is not counted: which board it sits on is
/// unknown.
#[must_use]
pub(crate) fn physical_gpu_count(gpu_rows: &[GpuDeviceSampleRow]) -> usize {
    let boards: BTreeSet<(&str, String)> = gpu_rows
        .iter()
        .filter_map(|row| {
            let node = row.node.as_deref().unwrap_or_default();
            if !is_mig_slice_row(row) {
                return Some((node, device_key_for_row(row)));
            }
            row.mig_parent_uuid()
                .map(|parent| (node, parent.to_string()))
        })
        .collect();
    boards.len()
}

/// Stable per-device key: the (pseudonymized) UUID, else `idx:<index>`, else
/// `gpu:0`.
///
/// The key is the identity of a device: grouping, joins, deduplication and
/// MIG parent matching go by it. A person reads [`device_display_name`]
/// instead.
pub(crate) fn device_key_for_row(row: &GpuDeviceSampleRow) -> String {
    if let Some(uuid) = row.uuid.as_deref().filter(|s| !s.is_empty()) {
        uuid.to_string()
    } else if let Some(idx) = row.index.as_deref().filter(|s| !s.trim().is_empty()) {
        format!("idx:{idx}")
    } else {
        "gpu:0".to_string()
    }
}

/// The name a person reads for a physical GPU, from the index the sampler
/// recorded for it and its key ([`device_key_for_row`]).
///
/// People know a GPU by its index on the node (`nvidia-smi -i 2`,
/// `CUDA_VISIBLE_DEVICES`), so a device with a non-empty index is `GPU
/// <index>`. Without one it keeps its key when that is a UUID or an export
/// pseudonym. A key that stands for an index itself reads the same way:
/// `idx:3` is `GPU 3`, and `gpu:0`, the key of a row with neither index nor
/// UUID, is `GPU 0`. The name is never `GPU` alone.
///
/// This is the only place that builds the name; every surface that shows a
/// single GPU takes it from here.
#[must_use]
pub(crate) fn device_display_name(index: Option<&str>, key: &str) -> String {
    fn non_empty(text: &str) -> Option<&str> {
        Some(text.trim()).filter(|text| !text.is_empty())
    }
    let index = index
        .and_then(non_empty)
        .or_else(|| key.strip_prefix("idx:").and_then(non_empty))
        .or_else(|| (key == "gpu:0").then_some("0"));
    match index {
        Some(index) => format!("GPU {index}"),
        None => key.to_string(),
    }
}

/// A recorded device index as a number, so `10` is listed after `9`
/// ([`device_listing_order`]). `None` without an index, and for one that is
/// no whole number (such as the `<board>:<slice>` index of a MIG slice).
#[must_use]
pub(crate) fn device_index_number(index: Option<&str>) -> Option<u64> {
    index?.trim().parse().ok()
}

/// How one device is named and where it is listed.
struct DeviceLabel {
    /// See [`DeviceSeries::name`].
    name: String,
    /// See [`DeviceSeries::index`].
    index: Option<u64>,
}

/// Name and index number of the devices in `gpu_rows`, by node and device
/// key ([`device_key_for_row`]).
///
/// A physical GPU is named ([`device_display_name`]) from the first non-empty
/// index its rows record, so rows that disagree on the index do not rename
/// it. A MIG slice that names its board is `<board name> slice <n>`: `n`
/// counts the slices of the board from 0 in the order the sampler first lists
/// them, as the `Device <n>` of `nvidia-smi -L` does, and the slice is listed
/// with the index number of its board. A slice that names no board has no
/// entry.
fn device_labels(gpu_rows: &[GpuDeviceSampleRow]) -> BTreeMap<(String, String), DeviceLabel> {
    // (node, device key) -> first non-empty index of a physical GPU.
    let mut indices: BTreeMap<(String, String), Option<String>> = BTreeMap::new();
    // (node, board key) -> its slices in the order the sampler lists them.
    let mut slices: BTreeMap<(String, String), Vec<String>> = BTreeMap::new();
    for row in gpu_rows {
        let node = row.node.clone().unwrap_or_default();
        let key = device_key_for_row(row);
        if is_mig_slice_row(row) {
            if let Some(board) = row.mig_parent_uuid() {
                let listed = slices.entry((node, board.to_string())).or_default();
                if !listed.contains(&key) {
                    listed.push(key);
                }
            }
            continue;
        }
        let index = indices.entry((node, key)).or_default();
        if index.is_none() {
            *index = row
                .index
                .as_deref()
                .map(str::trim)
                .filter(|index| !index.is_empty())
                .map(str::to_string);
        }
    }
    let mut labels: BTreeMap<(String, String), DeviceLabel> = indices
        .into_iter()
        .map(|((node, key), index)| {
            let label = DeviceLabel {
                name: device_display_name(index.as_deref(), &key),
                index: device_index_number(index.as_deref()),
            };
            ((node, key), label)
        })
        .collect();
    for ((node, board), listed) in slices {
        let (board_name, board_index) = match labels.get(&(node.clone(), board.clone())) {
            Some(label) => (label.name.clone(), label.index),
            // Only its slices report this board: no row records its index.
            None => (device_display_name(None, &board), None),
        };
        for (position, slice) in listed.into_iter().enumerate() {
            labels
                .entry((node.clone(), slice))
                .or_insert_with(|| DeviceLabel {
                    name: format!("{board_name} slice {position}"),
                    index: board_index,
                });
        }
    }
    labels
}

/// Per-device observed utilization, in listing order
/// ([`device_listing_order`]). A MIG parent is skipped wherever its slices
/// report utilization themselves (the same deduplication as the fleet
/// series), and a slice that never reports utilization yields no series.
pub(super) fn build_device_series(gpu_rows: &[GpuDeviceSampleRow]) -> Vec<DeviceSeries> {
    let covered_parents = MigCoveredParents::from_rows(gpu_rows);
    let mut by_device: BTreeMap<(String, String), BTreeMap<u64, f64>> = BTreeMap::new();
    for row in gpu_rows {
        let Some(ts) = parse_rfc3339_utc_unix(&row.sampled_at) else {
            continue;
        };
        if covered_parents.covers_utilization(row) {
            continue;
        }
        let util = row.utilization_gpu_reading().non_negative();
        if util.is_none() && is_mig_slice_row(row) {
            continue;
        }
        let node = row.node.clone().unwrap_or_default();
        let samples = by_device
            .entry((node, device_key_for_row(row)))
            .or_default();
        if let Some(util) = util {
            samples.insert(ts, util);
        }
    }
    let mut labels = device_labels(gpu_rows);
    let mut series: Vec<DeviceSeries> = by_device
        .into_iter()
        .map(|(device, samples)| {
            // A MIG slice that names no board is left with its key.
            let label = labels.remove(&device).unwrap_or_else(|| DeviceLabel {
                name: device_display_name(None, &device.1),
                index: None,
            });
            let (node, device) = device;
            DeviceSeries {
                node,
                device,
                name: label.name,
                index: label.index,
                samples: samples.into_iter().collect(),
            }
        })
        .collect();
    series.sort_by(|a, b| {
        device_listing_order((&a.node, a.index, &a.device), (&b.node, b.index, &b.device))
    });
    series
}

/// The MIG-enabled boards of a run: every physical GPU a MIG slice row names
/// as its parent, with its distinct slices counted per recorded profile.
/// Sorted by node, then device.
pub(super) fn build_mig_boards(gpu_rows: &[GpuDeviceSampleRow]) -> Vec<MigBoard> {
    // (node, parent device) -> slice device -> recorded profile.
    let mut slices: BTreeMap<(String, String), BTreeMap<String, Option<String>>> = BTreeMap::new();
    for row in gpu_rows {
        let Some(parent) = row.mig_parent_uuid() else {
            continue;
        };
        let profile = row
            .mig_profile
            .as_deref()
            .map(str::trim)
            .filter(|profile| !profile.is_empty())
            .map(str::to_string);
        let recorded = slices
            .entry((row.node.clone().unwrap_or_default(), parent.to_string()))
            .or_default()
            .entry(device_key_for_row(row))
            .or_default();
        if recorded.is_none() {
            *recorded = profile;
        }
    }
    slices
        .into_iter()
        .map(|((node, device), board_slices)| {
            let mut by_profile: BTreeMap<String, usize> = BTreeMap::new();
            for profile in board_slices.into_values().flatten() {
                *by_profile.entry(profile).or_default() += 1;
            }
            MigBoard {
                node,
                device,
                slices_by_profile: by_profile.into_iter().collect(),
            }
        })
        .collect()
}
