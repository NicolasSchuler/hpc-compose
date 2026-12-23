//! Tiny "did you mean" suggestion helper for diagnostics.
//!
//! Returns the closest candidate to a target string by Levenshtein edit
//! distance, bounded so that unrelated typos do not produce misleading
//! suggestions. Kept dependency-free and small on purpose.

/// Default per-target edit-distance ceiling.
///
/// Grows with target length so that long identifiers (for example
/// `service_completed_successfully`) still match on reasonable typos, while
/// short garbage tokens rarely produce false suggestions.
fn default_max_distance(target: &str) -> usize {
    (target.chars().count() / 3).max(2)
}

/// Returns the closest candidate to `target` within `max_distance` edits.
///
/// Comparison is case-insensitive; the returned string keeps the candidate's
/// original casing. When two candidates tie, the first one wins.
#[must_use]
pub(crate) fn nearest<'a>(
    target: &str,
    candidates: &[&'a str],
    max_distance: usize,
) -> Option<&'a str> {
    let target_lower = target.to_ascii_lowercase();
    let mut best: Option<(&'a str, usize)> = None;
    for candidate in candidates {
        let dist = levenshtein(&target_lower, &candidate.to_ascii_lowercase());
        if dist > max_distance {
            continue;
        }
        match best {
            Some((_, best_dist)) if dist >= best_dist => {}
            _ => best = Some((*candidate, dist)),
        }
    }
    best.map(|(candidate, _)| candidate)
}

/// Returns the closest candidate to `target` using the default length-based
/// distance ceiling.
#[must_use]
pub(crate) fn nearest_default<'a>(target: &str, candidates: &[&'a str]) -> Option<&'a str> {
    nearest(target, candidates, default_max_distance(target))
}

/// Largest candidate list spelled out in full by [`unknown_name`]; longer lists
/// are left to the suggestion alone so error lines stay readable.
const MAX_LISTED_CANDIDATES: usize = 8;

/// Formats the shared "unknown name" error sentence:
/// `{kind} '{given}' not found; did you mean '{best}'? (available: a, b, c)`.
///
/// The suggestion appears only when a candidate is within the default edit
/// distance, and the `available` list only when there are between one and
/// eight candidates.
#[must_use]
pub(crate) fn unknown_name(kind: &str, given: &str, candidates: &[&str]) -> String {
    format!(
        "{kind} '{given}' not found{}",
        suggestion_suffix(given, candidates)
    )
}

/// Like [`unknown_name`], naming where the lookup happened:
/// `{kind} '{given}' not found in {location}; did you mean ...`.
#[must_use]
pub(crate) fn unknown_name_in(
    kind: &str,
    given: &str,
    location: &str,
    candidates: &[&str],
) -> String {
    format!(
        "{kind} '{given}' not found in {location}{}",
        suggestion_suffix(given, candidates)
    )
}

/// The tail every unknown-name message shares, for callers that keep their
/// own lead-in: `; did you mean 'best'? (available: a, b, c)`, or an empty
/// string when there is nothing to suggest or list.
#[must_use]
pub(crate) fn suggestion_suffix(given: &str, candidates: &[&str]) -> String {
    let mut suffix = String::new();
    if let Some(best) = nearest_default(given, candidates) {
        suffix.push_str(&format!("; did you mean '{best}'?"));
    }
    if !candidates.is_empty() && candidates.len() <= MAX_LISTED_CANDIDATES {
        suffix.push_str(&format!(" (available: {})", candidates.join(", ")));
    }
    suffix
}

/// The candidates that could be meant by `target`, most likely first.
///
/// Two swapped neighbouring letters count as one typo here. Among equally
/// distant candidates, one that `target` begins wins, then a pure letter swap
/// over a substitution, then one of the same length: `statu` and `stauts` are
/// `status` before they are `stats`, and `pu` is `up` before `ps`.
#[must_use]
pub(crate) fn rank_typos<'a>(target: &str, candidates: &[&'a str]) -> Vec<&'a str> {
    let target = target.to_ascii_lowercase();
    let target_chars = target.chars().count();
    let max_distance = default_max_distance(&target);
    let mut ranked: Vec<_> = candidates
        .iter()
        .filter_map(|candidate| {
            let lower = candidate.to_ascii_lowercase();
            let distance = osa_distance(&target, &lower);
            if distance > max_distance {
                return None;
            }
            let is_swap_preference = distance == 1 && levenshtein(&target, &lower) > distance;
            Some((
                distance,
                !lower.starts_with(&target),
                !is_swap_preference,
                lower.chars().count().abs_diff(target_chars),
                *candidate,
            ))
        })
        .collect();
    ranked.sort_by_key(|(distance, unfinished, not_swap, length, _)| {
        (*distance, *unfinished, *not_swap, *length)
    });
    ranked
        .into_iter()
        .map(|(.., candidate)| candidate)
        .collect()
}

/// Optimal String Alignment (Damerau-Levenshtein) edit distance where swapping
/// two adjacent characters counts as a single edit.
#[must_use]
pub(crate) fn osa_distance(a: &str, b: &str) -> usize {
    let a: Vec<char> = a.chars().collect();
    let b: Vec<char> = b.chars().collect();
    if a.is_empty() {
        return b.len();
    }
    if b.is_empty() {
        return a.len();
    }
    let mut prev2 = vec![0_usize; b.len() + 1];
    let mut prev = (0..=b.len()).collect::<Vec<_>>();
    let mut curr = vec![0_usize; b.len() + 1];
    for i in 1..=a.len() {
        curr[0] = i;
        for j in 1..=b.len() {
            let cost = usize::from(a[i - 1] != b[j - 1]);
            let mut best = (prev[j] + 1).min(curr[j - 1] + 1).min(prev[j - 1] + cost);
            if i > 1 && j > 1 && a[i - 1] == b[j - 2] && a[i - 2] == b[j - 1] {
                best = best.min(prev2[j - 2] + 1);
            }
            curr[j] = best;
        }
        std::mem::swap(&mut prev2, &mut prev);
        std::mem::swap(&mut prev, &mut curr);
    }
    prev[b.len()]
}

/// Classic two-row Levenshtein edit distance over `char`s.
fn levenshtein(a: &str, b: &str) -> usize {
    let a: Vec<char> = a.chars().collect();
    let b: Vec<char> = b.chars().collect();
    if a.is_empty() {
        return b.len();
    }
    if b.is_empty() {
        return a.len();
    }
    let mut prev = (0..=b.len()).collect::<Vec<_>>();
    let mut curr = vec![0_usize; b.len() + 1];
    for i in 1..=a.len() {
        curr[0] = i;
        for j in 1..=b.len() {
            let cost = if a[i - 1] == b[j - 1] { 0 } else { 1 };
            curr[j] = (prev[j] + 1).min(curr[j - 1] + 1).min(prev[j - 1] + cost);
        }
        std::mem::swap(&mut prev, &mut curr);
    }
    prev[b.len()]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn levenshtein_handles_basic_edits() {
        assert_eq!(levenshtein("", "abc"), 3);
        assert_eq!(levenshtein("abc", ""), 3);
        assert_eq!(levenshtein("kitten", "sitting"), 3);
        assert_eq!(levenshtein("flaw", "lawn"), 2);
        assert_eq!(levenshtein("same", "same"), 0);
    }

    #[test]
    fn nearest_picks_closest_within_bound() {
        let candidates = [
            "service_started",
            "service_healthy",
            "service_completed_successfully",
        ];
        assert_eq!(
            nearest_default("service_start", &candidates),
            Some("service_started")
        );
        assert_eq!(
            nearest_default("SERVICE_HEALTHY", &candidates),
            Some("service_healthy")
        );
        assert_eq!(
            nearest_default("service_completed_succesfully", &candidates),
            Some("service_completed_successfully")
        );
    }

    #[test]
    fn a_swap_of_two_letters_ranks_before_a_missing_one() {
        let commands = ["restart", "status", "stats"];
        assert_eq!(rank_typos("stauts", &commands), ["status", "stats"]);
        assert_eq!(rank_typos("statu", &commands), ["status", "stats"]);
        assert!(rank_typos("weather", &["watch"]).is_empty());
    }

    #[test]
    fn nearest_returns_none_when_far() {
        let candidates = ["image", "command", "environment"];
        assert_eq!(
            nearest_default("completely-unrelated-token", &candidates),
            None
        );
    }

    #[test]
    fn nearest_matches_short_typos() {
        let candidates = ["image", "command", "environment", "volumes", "depends_on"];
        assert_eq!(nearest_default("comand", &candidates), Some("command"));
        assert_eq!(
            nearest_default("depend_on", &candidates),
            Some("depends_on")
        );
        assert_eq!(nearest_default("volums", &candidates), Some("volumes"));
    }

    #[test]
    fn unknown_name_suggests_and_lists_small_candidate_sets() {
        assert_eq!(
            unknown_name("profile", "gpu-larg", &["cpu", "gpu-large"]),
            "profile 'gpu-larg' not found; did you mean 'gpu-large'? (available: cpu, gpu-large)"
        );
        assert_eq!(
            unknown_name("service", "zzz", &["api", "worker"]),
            "service 'zzz' not found (available: api, worker)"
        );
        assert_eq!(
            unknown_name("profile", "dev", &[]),
            "profile 'dev' not found"
        );
        assert_eq!(
            unknown_name_in("service", "wroker", "tracked job 42", &["api", "worker"]),
            "service 'wroker' not found in tracked job 42; did you mean 'worker'? (available: api, worker)"
        );
    }

    #[test]
    fn suggestion_suffix_is_empty_without_candidates_or_a_close_match() {
        assert_eq!(suggestion_suffix("qos", &[]), "");
        assert_eq!(
            suggestion_suffix("normall", &["normal", "long"]),
            "; did you mean 'normal'? (available: normal, long)"
        );
    }

    #[test]
    fn unknown_name_omits_long_candidate_lists_but_keeps_the_suggestion() {
        let candidates = ["a1", "b2", "c3", "d4", "e5", "f6", "g7", "h8", "partition"];
        assert_eq!(
            unknown_name("partition", "partiton", &candidates),
            "partition 'partiton' not found; did you mean 'partition'?"
        );
        assert_eq!(
            unknown_name("partition", "zzz", &candidates[..8]),
            "partition 'zzz' not found (available: a1, b2, c3, d4, e5, f6, g7, h8)"
        );
    }

    #[test]
    fn nearest_respects_explicit_max_distance() {
        let candidates = ["abc", "xyz"];
        assert_eq!(nearest("abc", &candidates, 0), Some("abc"));
        assert_eq!(nearest("abd", &candidates, 0), None);
        assert_eq!(nearest("abd", &candidates, 1), Some("abc"));
    }

    #[test]
    fn rank_typos_handles_mixed_case_swaps_and_multibyte_chars() {
        assert_eq!(
            rank_typos("stauts", &["Status", "Stats"]),
            ["Status", "Stats"]
        );
        assert_eq!(
            rank_typos("pu", &["pull", "ps", "up"]),
            ["up", "ps", "pull"]
        );
        assert_eq!(rank_typos("sp", &["up", "ps"]), ["ps", "up"]);
        // Three 4-byte emoji characters have char length 3 (max_distance 2), not byte length 12.
        assert!(rank_typos("🚀🚀🚀", &["up", "status"]).is_empty());
    }
}
