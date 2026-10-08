//! `#SBATCH` directives as sbatch reads them: only before the first command,
//! with short options mapped to their long names and unique abbreviations
//! expanded.

use crate::spec::complete_sbatch_option;

/// One `#SBATCH` option.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Directive {
    /// Long option name (`--nodes`), or the option as written when unknown.
    pub(super) flag: String,
    pub(super) value: Option<String>,
    /// 1-based line.
    pub(super) line: usize,
    /// After the first command, where sbatch no longer reads directives.
    pub(super) inert: bool,
}

/// A line that looks like a directive but is not one sbatch reads
/// (`# SBATCH`, `#sbatch`, `#SBATCH-N 2`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MalformedDirective {
    pub(super) line: usize,
    pub(super) text: String,
}

const SHORT_OPTIONS: &[(char, &str)] = &[
    ('A', "--account"),
    ('a', "--array"),
    ('B', "--extra-node-info"),
    ('b', "--begin"),
    ('C', "--constraint"),
    ('c', "--cpus-per-task"),
    ('D', "--chdir"),
    ('d', "--dependency"),
    ('e', "--error"),
    ('F', "--nodefile"),
    ('G', "--gpus"),
    ('H', "--hold"),
    ('i', "--input"),
    ('J', "--job-name"),
    ('k', "--no-kill"),
    ('L', "--licenses"),
    ('M', "--clusters"),
    ('m', "--distribution"),
    ('N', "--nodes"),
    ('n', "--ntasks"),
    ('O', "--overcommit"),
    ('o', "--output"),
    ('p', "--partition"),
    ('Q', "--quiet"),
    ('q', "--qos"),
    ('S', "--core-spec"),
    ('s', "--oversubscribe"),
    ('t', "--time"),
    ('v', "--verbose"),
    ('W', "--wait"),
    ('w', "--nodelist"),
    ('x', "--exclude"),
];

/// Long options that take no value, so a following word is not theirs.
const FLAG_OPTIONS: &[&str] = &[
    "--contiguous",
    "--exclusive",
    "--hold",
    "--ignore-pbs",
    "--no-kill",
    "--no-requeue",
    "--overcommit",
    "--oversubscribe",
    "--parsable",
    "--quiet",
    "--reboot",
    "--requeue",
    "--spread-job",
    "--test-only",
    "--use-min-nodes",
    "--verbose",
    "--wait",
];

/// Splits a directive body into words: whitespace-separated, quotes removed,
/// an unquoted `#` starts a comment.
fn words(body: &str) -> Vec<String> {
    let mut words = Vec::new();
    let mut current: Option<String> = None;
    let mut chars = body.chars();
    while let Some(ch) = chars.next() {
        match ch {
            ' ' | '\t' => {
                if let Some(word) = current.take() {
                    words.push(word);
                }
            }
            '#' if current.is_none() => break,
            '\'' | '"' => {
                let word = current.get_or_insert_with(String::new);
                for inner in chars.by_ref() {
                    if inner == ch {
                        break;
                    }
                    word.push(inner);
                }
            }
            _ => current.get_or_insert_with(String::new).push(ch),
        }
    }
    if let Some(word) = current {
        words.push(word);
    }
    words
}

/// Reads the directives of a batch script, and lines that look like
/// directives but are not read as such.
pub(crate) fn directives(text: &str) -> (Vec<Directive>, Vec<MalformedDirective>) {
    let mut found = Vec::new();
    let mut malformed = Vec::new();
    let mut inert = false;
    for (index, line) in text.lines().enumerate() {
        let number = index + 1;
        let trimmed = line.trim();
        if index == 0 && trimmed.starts_with("#!") {
            continue;
        }
        if let Some(body) = trimmed.strip_prefix("#SBATCH") {
            if !body.is_empty() && !body.starts_with([' ', '\t']) {
                malformed.push(MalformedDirective {
                    line: number,
                    text: trimmed.to_string(),
                });
                continue;
            }
            parse_options(&words(body), number, inert, &mut found);
            continue;
        }
        if let Some(comment) = trimmed.strip_prefix('#') {
            let compact = comment.trim_start();
            if compact
                .get(..6)
                .is_some_and(|word| word.eq_ignore_ascii_case("sbatch"))
            {
                malformed.push(MalformedDirective {
                    line: number,
                    text: trimmed.to_string(),
                });
            }
            continue;
        }
        if !trimmed.is_empty() {
            inert = true;
        }
    }
    (found, malformed)
}

fn parse_options(words: &[String], line: usize, inert: bool, out: &mut Vec<Directive>) {
    let mut index = 0;
    while index < words.len() {
        let word = &words[index];
        index += 1;
        let (flag, mut value) = if let Some(long) = word.strip_prefix("--") {
            let (name, value) = long.split_once('=').map_or((long, None), |(name, value)| {
                (name, Some(value.to_string()))
            });
            let flag = format!("--{name}");
            let flag = complete_sbatch_option(&flag)
                .map(str::to_string)
                .unwrap_or(flag);
            (flag, value)
        } else if let Some(short) = word.strip_prefix('-') {
            let mut chars = short.chars();
            let Some(letter) = chars.next() else { continue };
            let rest = chars.as_str();
            let flag = SHORT_OPTIONS
                .iter()
                .find(|(short, _)| *short == letter)
                .map_or_else(|| format!("-{letter}"), |(_, long)| (*long).to_string());
            let value = (!rest.is_empty()).then(|| rest.trim_start_matches('=').to_string());
            (flag, value)
        } else {
            continue;
        };
        if value.is_none()
            && !FLAG_OPTIONS.contains(&flag.as_str())
            && let Some(next) = words.get(index)
            && !next.starts_with('-')
        {
            value = Some(next.clone());
            index += 1;
        }
        out.push(Directive {
            flag,
            value,
            line,
            inert,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn directives_stop_at_the_first_command_and_normalize_flags() {
        let (found, malformed) = directives(
            "#!/bin/bash\n#SBATCH -N2 --ntasks 8 # comment\n#SBATCH --part=gpu\n#SBATCH --exclusive\n# SBATCH --mem=4G\nmodule load gcc\n#SBATCH --time=10\n",
        );
        let read = found
            .iter()
            .map(|d| (d.flag.as_str(), d.value.as_deref(), d.inert))
            .collect::<Vec<_>>();
        assert_eq!(
            read,
            [
                ("--nodes", Some("2"), false),
                ("--ntasks", Some("8"), false),
                ("--partition", Some("gpu"), false),
                ("--exclusive", None, false),
                ("--time", Some("10"), true),
            ]
        );
        assert_eq!(malformed.len(), 1);
        assert_eq!(malformed[0].line, 5);
    }
}
