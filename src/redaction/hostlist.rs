//! Pure offline expansion of Slurm bracketed hostlist expressions.

/// Maximum number of hostnames expanded from bracketed Slurm hostlist ranges,
/// preventing Cartesian OOM explosions on huge multi-group ranges.
const MAX_HOSTLIST_EXPANSION: usize = 1024;

/// Expands Slurm hostlist syntax (including multiple bracket groups such as
/// `rack[1-2]node[1-4]` and comma-separated expressions like
/// `prefix[01-03,05]suffix,other`) into individual hostnames without calling
/// `scontrol` (pure, offline, bounded by [`MAX_HOSTLIST_EXPANSION`]).
pub(crate) fn expand_slurm_hostlist(raw: &str) -> Vec<String> {
    let mut parts = Vec::new();
    let mut current = String::new();
    let mut bracket_depth = 0usize;
    for ch in raw.chars() {
        match ch {
            '[' => {
                bracket_depth += 1;
                current.push(ch);
            }
            ']' => {
                bracket_depth = bracket_depth.saturating_sub(1);
                current.push(ch);
            }
            ',' if bracket_depth == 0 => {
                let item = current.trim();
                if !item.is_empty() {
                    parts.push(item.to_string());
                }
                current.clear();
            }
            _ => current.push(ch),
        }
    }
    let tail = current.trim();
    if !tail.is_empty() {
        parts.push(tail.to_string());
    }

    let mut expanded = Vec::new();
    for part in parts {
        let remaining = MAX_HOSTLIST_EXPANSION.saturating_sub(expanded.len());
        let mut part_out = Vec::new();
        if remaining > 0 && expand_slurm_hostlist_part(&part, remaining, &mut part_out) {
            expanded.extend(part_out);
        } else {
            expanded.push(part);
        }
    }
    expanded
}

pub(super) fn expand_slurm_hostlist_part(part: &str, cap: usize, out: &mut Vec<String>) -> bool {
    let Some((prefix, rest)) = part.split_once('[') else {
        if out.len() >= cap {
            return false;
        }
        out.push(part.to_string());
        return true;
    };
    let Some((inner, suffix)) = rest.split_once(']') else {
        if out.len() >= cap {
            return false;
        }
        out.push(part.to_string());
        return true;
    };
    if inner.contains('[') {
        if out.len() >= cap {
            return false;
        }
        out.push(part.to_string());
        return true;
    }

    let mut segments = Vec::new();
    for seg in inner.split(',') {
        let seg = seg.trim();
        if seg.is_empty() {
            continue;
        }
        if let Some((lo_s, hi_s)) = seg.split_once('-')
            && let (Ok(lo), Ok(hi)) = (lo_s.parse::<u64>(), hi_s.parse::<u64>())
            && lo <= hi
        {
            let span = hi - lo;
            if span >= cap as u64 || segments.len().saturating_add(span as usize + 1) > cap {
                return false;
            }
            let width = lo_s.len();
            for n in lo..=hi {
                segments.push(format!("{n:0width$}"));
            }
        } else {
            if segments.len() >= cap {
                return false;
            }
            segments.push(seg.to_string());
        }
    }

    if segments.is_empty() {
        if out.len() >= cap {
            return false;
        }
        out.push(part.to_string());
        return true;
    }

    let mut expanded_suffixes = Vec::new();
    if !expand_slurm_hostlist_part(suffix, cap, &mut expanded_suffixes) {
        return false;
    }
    let total_new = segments.len().saturating_mul(expanded_suffixes.len());
    if out.len().saturating_add(total_new) > cap {
        return false;
    }
    for val in &segments {
        for suf in &expanded_suffixes {
            out.push(format!("{prefix}{val}{suf}"));
        }
    }
    true
}
