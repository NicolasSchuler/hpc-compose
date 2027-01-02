//! Shared deterministic Rust SVG figure writer powering both CLI `--svg`
//! figure export and the offline HTML report's `"Export Paper Figure (SVG)"`
//! and `@media print` output (single code path for paper figures and artifact).

mod comparison;
mod comparison_column;
mod level_panels;
mod primitives;
mod single_run;
mod single_run_panels;

pub(crate) use self::comparison::render_comparison_svg;
pub(crate) use self::comparison_column::render_comparison_column_svg;
pub(crate) use self::single_run::render_single_run_svg;

#[cfg(test)]
mod tests;
