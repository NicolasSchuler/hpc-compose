//! Thermal-printer "Run Receipt" rendered in plain terminal text
//! (`stats --receipt`, and at the end of an attached `up` / `watch`), as a
//! deterministic offline SVG card (`stats --receipt-svg <FILE>`), and as
//! GitHub-Flavored Markdown (`stats --format markdown`).
//!
//! The body answers three questions in a fixed order: what ran, what it
//! cost, and how much of the run was measured. The [`ReceiptLayout::Full`]
//! layout then appends utilization details and application metrics.
//!
//! All measurements come from [`SingleRunReportModel`] and respect
//! [`TotalsEvidence`]: integrated energy and idle GPU time carry a `≥` lower-bound
//! prefix whenever telemetry has gaps, the gap is named in words under the
//! telemetry uptime, and carbon estimates (`--co2-g-per-kwh`) are strictly
//! opt-in with the caller's grid intensity printed alongside.
//!
//! [`SingleRunReportModel`]: super::series::SingleRunReportModel
//! [`TotalsEvidence`]: super::series::TotalsEvidence

mod markdown;
mod model;
mod svg;
mod text;
mod view;

pub(crate) use self::markdown::render_receipt_markdown;
pub(crate) use self::model::{ReceiptBackdrop, ReceiptCharset, ReceiptLayout, ReceiptOptions};
pub(crate) use self::svg::render_receipt_svg;
pub(crate) use self::text::render_receipt_text_in;

#[cfg(test)]
mod tests;
