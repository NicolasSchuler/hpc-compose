//! Waybar JSON module renderer (`{text, alt, class, tooltip}`) with Pango
//! markup escaping on every remote text field.

use serde_json::json;

use crate::config::GlanceMode;
use crate::sanitize::{escape_pango_markup, middle_ellipsis, sanitize_remote_text};
use crate::snapshot::{BarSnapshot, Freshness, effective_freshness};

use super::{
    LISTED_JOBS, auth_glyph, glyph_for, insight_line, job_freshness_suffix, jobs_by_priority,
    monitoring_line, project_problem_lines, render_glance_text, session_label, sign_in_consequence,
};

/// Renders single-line JSON `{text, alt, class, tooltip}` for Waybar. Waybar
/// renders `text` and `tooltip` as Pango markup, so both are escaped with
/// [`escape_pango_markup`] (each tooltip line after ellipsizing). The
/// tooltip opens with what monitoring can say, lists jobs most urgent first
/// with their cluster and data age, and names every cluster that needs a
/// sign-in. A job's leading pattern finding adds one indented line under
/// its row.
#[must_use]
pub fn render_waybar_json(
    snapshot: &BarSnapshot,
    now_unix: u64,
    mode: GlanceMode,
    pet: bool,
    ascii: bool,
) -> String {
    let text = escape_pango_markup(&render_glance_text(snapshot, now_unix, mode, pet, ascii));
    let fresh = effective_freshness(snapshot, now_unix);
    let mut tip_lines = vec![escape_pango_markup(&monitoring_line(snapshot, now_unix))];
    for line in project_problem_lines(snapshot, now_unix, 3) {
        tip_lines.push(escape_pango_markup(&line));
    }
    let jobs = jobs_by_priority(snapshot);
    for j in jobs.iter().take(LISTED_JOBS) {
        let g = glyph_for(j.attention, false, ascii);
        let id = sanitize_remote_text(&j.job_id);
        let name = middle_ellipsis(&j.display_name, 22, ascii);
        let hl = sanitize_remote_text(&j.headline);
        let cluster = sanitize_remote_text(&j.cluster_label());
        let age = job_freshness_suffix(j, now_unix);
        tip_lines.push(escape_pango_markup(&format!(
            "{g} {id} {name} · {cluster}{age} · {hl}"
        )));
        if let Some(insight) = insight_line(j, ascii) {
            tip_lines.push(escape_pango_markup(&format!("  {insight}")));
        }
    }
    if jobs.len() > LISTED_JOBS {
        tip_lines.push(format!(
            "+{} more job(s): open the menu bar app or run hpc-compose jobs list",
            jobs.len() - LISTED_JOBS
        ));
    }
    for s in snapshot
        .sessions
        .iter()
        .filter(|s| s.freshness == Freshness::AuthRequired)
    {
        tip_lines.push(escape_pango_markup(&format!(
            "{} {} · sign in · {}",
            auth_glyph(ascii),
            session_label(s),
            sign_in_consequence(s)
        )));
    }
    let mut class = vec![snapshot.worst_attention.as_str(), fresh.as_str()];
    if snapshot.demo {
        class.push("demo");
    }
    let payload = json!({
        "text": text,
        "alt": snapshot.worst_attention.as_str(),
        "class": class,
        "tooltip": tip_lines.join("\n"),
    });
    serde_json::to_string(&payload).expect("waybar json")
}
