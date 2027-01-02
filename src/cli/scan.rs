//! Single-pass Clap-derived raw-argument scanner used for early presentation,
//! straddling `-f/--file` collection, subcommand help detection, and trailing
//! workload payload boundary detection.

use std::ffi::{OsStr, OsString};

use crate::term::ColorPolicy;

/// Single-pass scan result produced by [`CliScanNode::scan_with_files`].
pub(super) struct CliArgScan {
    pub(super) payload_start: Option<usize>,
    pub(super) color_policy: ColorPolicy,
    pub(super) effective_format: Option<String>,
    pub(super) subcommand_path: Vec<String>,
    pub(super) asks_for_subcommand_help: bool,
    pub(super) first_top_level_positional_index: Option<usize>,
}

/// Precomputed flag and subcommand metadata extracted from the built Clap tree.
pub(super) struct CliScanNode {
    known_long_flags: Vec<String>,
    known_short_flags: Vec<char>,
    value_long_flags: Vec<String>,
    value_short_flags: Vec<char>,
    trailing_var_arg_positional_index: Option<usize>,
    trailing_allows_hyphen_values: bool,
    subcommands: Vec<(Vec<String>, CliScanNode)>,
}

impl CliScanNode {
    pub(super) fn from_built_command(cmd: &clap::Command) -> Self {
        let mut known_long_flags = Vec::new();
        let mut known_short_flags = Vec::new();
        let mut value_long_flags = Vec::new();
        let mut value_short_flags = Vec::new();
        for arg in cmd.get_arguments() {
            let takes_separate_value =
                arg.get_action().takes_values() && !arg.is_require_equals_set();
            if let Some(long) = arg.get_long() {
                known_long_flags.push(long.to_string());
                if takes_separate_value {
                    value_long_flags.push(long.to_string());
                }
            }
            if let Some(aliases) = arg.get_all_aliases() {
                for alias in aliases {
                    known_long_flags.push(alias.to_string());
                    if takes_separate_value {
                        value_long_flags.push(alias.to_string());
                    }
                }
            }
            if let Some(short) = arg.get_short() {
                known_short_flags.push(short);
                if takes_separate_value {
                    value_short_flags.push(short);
                }
            }
            if let Some(aliases) = arg.get_all_short_aliases() {
                for alias in aliases {
                    known_short_flags.push(alias);
                    if takes_separate_value {
                        value_short_flags.push(alias);
                    }
                }
            }
        }
        let trailing_var_arg = cmd
            .get_positionals()
            .enumerate()
            .find(|(_, pos)| pos.is_trailing_var_arg_set());
        let trailing_var_arg_positional_index = trailing_var_arg.map(|(idx, _)| idx);
        let trailing_allows_hyphen_values =
            trailing_var_arg.is_some_and(|(_, pos)| pos.is_allow_hyphen_values_set());
        let subcommands = cmd
            .get_subcommands()
            .map(|sub| {
                let mut names = vec![sub.get_name().to_string()];
                names.extend(sub.get_all_aliases().map(str::to_string));
                (names, Self::from_built_command(sub))
            })
            .collect();
        Self {
            known_long_flags,
            known_short_flags,
            value_long_flags,
            value_short_flags,
            trailing_var_arg_positional_index,
            trailing_allows_hyphen_values,
            subcommands,
        }
    }

    fn is_known_long_flag(&self, name: &str) -> bool {
        self.known_long_flags.iter().any(|flag| flag == name)
    }

    fn is_known_short_flag(&self, ch: char) -> bool {
        self.known_short_flags.contains(&ch)
    }

    fn takes_separate_value_long(&self, name: &str) -> bool {
        self.value_long_flags.iter().any(|flag| flag == name)
    }

    fn takes_separate_value_short(&self, ch: char) -> bool {
        self.value_short_flags.contains(&ch)
    }

    fn find_subcommand(&self, name: &str) -> Option<&CliScanNode> {
        self.subcommands
            .iter()
            .find(|(names, _)| names.iter().any(|candidate| candidate == name))
            .map(|(_, node)| node)
    }

    pub(super) fn scan(&self, args: &[OsString]) -> CliArgScan {
        self.scan_with_files(args, |_, _, _| {})
    }

    /// Walks `args` (excluding `argv[0]`) once against the Clap command tree,
    /// collecting files, workload payload start, early `--color`, effective
    /// `--format`/`--matrix-format`, matched subcommand path, subcommand help
    /// intent, and the first top-level positional token index.
    pub(super) fn scan_with_files(
        &self,
        args: &[OsString],
        mut on_file: impl FnMut(usize, usize, &OsStr),
    ) -> CliArgScan {
        let mut current_cmd = self;
        let mut positional_index = 0usize;
        let mut subcommand_path = Vec::new();
        let mut subcommand_matching_closed = false;
        let mut in_help = false;
        let mut asks_for_subcommand_help = false;
        let mut color_policy = ColorPolicy::Auto;
        let mut effective_format: Option<String> = None;
        let mut saw_non_forwarding_root_flag = false;
        let mut first_top_level_positional_index = None;
        let mut payload_start = None;
        let mut i = 0;

        while i < args.len() {
            let arg = args[i].as_os_str();
            if arg == "--" {
                payload_start = Some(i);
                break;
            }
            let at_trailing_hyphen_boundary = current_cmd.trailing_var_arg_positional_index
                == Some(positional_index)
                && current_cmd.trailing_allows_hyphen_values;
            if arg == "-f" || arg == "--file" {
                if let Some(val) = args.get(i + 1) {
                    on_file(i, 0, val);
                    i += 2;
                    continue;
                }
                i += 1;
                continue;
            }
            if let Some(rest) = strip_os_prefix(arg, "--file=") {
                on_file(i, 0, rest);
                i += 1;
                continue;
            }
            if let Some(long_body) = strip_os_prefix(arg, "--") {
                let long_str = long_body.to_string_lossy();
                let (flag_name, inline_value) = match long_str.split_once('=') {
                    Some((name, val)) => (name, Some(val)),
                    None => (long_str.as_ref(), None),
                };
                if at_trailing_hyphen_boundary && !current_cmd.is_known_long_flag(flag_name) {
                    payload_start = Some(i);
                    break;
                }
                if subcommand_path.is_empty()
                    && (!current_cmd.is_known_long_flag(flag_name)
                        || matches!(flag_name, "help" | "version"))
                {
                    saw_non_forwarding_root_flag = true;
                }
                if flag_name == "help" && inline_value.is_none() && !subcommand_path.is_empty() {
                    asks_for_subcommand_help = true;
                }
                if let Some(val) = inline_value {
                    match flag_name {
                        "color" => {
                            color_policy = parse_early_color_value(val).unwrap_or(color_policy);
                        }
                        "format" | "matrix-format" => {
                            effective_format = Some(val.to_string());
                        }
                        _ => {}
                    }
                    i += 1;
                    continue;
                }
                if current_cmd.takes_separate_value_long(flag_name) {
                    if let Some(val) = args.get(i + 1) {
                        match flag_name {
                            "color" => {
                                if let Some(val_str) = val.to_str() {
                                    color_policy =
                                        parse_early_color_value(val_str).unwrap_or(color_policy);
                                }
                            }
                            "format" | "matrix-format" => {
                                effective_format = Some(val.to_string_lossy().into_owned());
                            }
                            _ => {}
                        }
                    }
                    i += 2;
                } else {
                    i += 1;
                }
                continue;
            }
            if os_starts_with(arg, "-") && arg != "-" {
                // Walk short-flag cluster (e.g. `-qf foo.yaml`, `-ffoo.yaml`, `-f=foo.yaml`, `-e KEY=VAL`).
                #[cfg(unix)]
                let raw_bytes = {
                    use std::os::unix::ffi::OsStrExt;
                    &arg.as_bytes()[1..]
                };
                #[cfg(not(unix))]
                let raw_owned = arg.to_string_lossy().into_owned();
                #[cfg(not(unix))]
                let raw_bytes = &raw_owned.as_bytes()[1..];

                let mut consumed_next = false;
                let mut pos = 0;
                while pos < raw_bytes.len() {
                    let b = raw_bytes[pos];
                    let ch = b as char;
                    if at_trailing_hyphen_boundary && !current_cmd.is_known_short_flag(ch) {
                        payload_start = Some(i);
                        break;
                    }
                    if subcommand_path.is_empty()
                        && (!current_cmd.is_known_short_flag(ch) || matches!(ch, 'h' | 'V'))
                    {
                        saw_non_forwarding_root_flag = true;
                    }
                    if ch == 'f' {
                        let remainder = &raw_bytes[pos + 1..];
                        if !remainder.is_empty() {
                            let remainder = remainder.strip_prefix(b"=").unwrap_or(remainder);
                            #[cfg(unix)]
                            {
                                use std::os::unix::ffi::OsStrExt;
                                on_file(i, pos, OsStr::from_bytes(remainder));
                            }
                            #[cfg(not(unix))]
                            on_file(
                                i,
                                pos,
                                OsStr::new(String::from_utf8_lossy(remainder).as_ref()),
                            );
                        } else if let Some(val) = args.get(i + 1) {
                            on_file(i, pos, val);
                            consumed_next = true;
                        }
                        break;
                    }
                    if current_cmd.takes_separate_value_short(ch) {
                        if pos + 1 >= raw_bytes.len() {
                            consumed_next = true;
                        }
                        break;
                    }
                    pos += 1;
                }
                if payload_start.is_some() {
                    break;
                }
                i += if consumed_next { 2 } else { 1 };
                continue;
            }
            if let Some(arg_str) = arg.to_str() {
                if !in_help && arg_str == "help" {
                    if !subcommand_path.is_empty() {
                        asks_for_subcommand_help = true;
                    }
                    in_help = true;
                    subcommand_matching_closed = true;
                    i += 1;
                    continue;
                }
                if in_help {
                    if current_cmd.find_subcommand(arg_str).is_some() {
                        asks_for_subcommand_help = true;
                    }
                    i += 1;
                    continue;
                }
                if !subcommand_matching_closed
                    && let Some(sub) = current_cmd.find_subcommand(arg_str)
                {
                    subcommand_path.push(arg_str.to_string());
                    current_cmd = sub;
                    positional_index = 0;
                    i += 1;
                    continue;
                }
            }
            if subcommand_path.is_empty()
                && !saw_non_forwarding_root_flag
                && first_top_level_positional_index.is_none()
            {
                first_top_level_positional_index = Some(i);
            }
            subcommand_matching_closed = true;
            if current_cmd.trailing_var_arg_positional_index == Some(positional_index) {
                payload_start = Some(i);
                break;
            }
            positional_index += 1;
            i += 1;
        }

        CliArgScan {
            payload_start,
            color_policy,
            effective_format,
            subcommand_path,
            asks_for_subcommand_help,
            first_top_level_positional_index,
        }
    }
}

fn strip_os_prefix<'a>(value: &'a OsStr, prefix: &str) -> Option<&'a OsStr> {
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        value
            .as_bytes()
            .strip_prefix(prefix.as_bytes())
            .map(OsStr::from_bytes)
    }
    #[cfg(not(unix))]
    {
        value.to_str()?.strip_prefix(prefix).map(OsStr::new)
    }
}

fn os_starts_with(value: &OsStr, prefix: &str) -> bool {
    strip_os_prefix(value, prefix).is_some()
}

fn parse_early_color_value(value: &str) -> Option<ColorPolicy> {
    match value {
        "auto" => Some(ColorPolicy::Auto),
        "always" => Some(ColorPolicy::Always),
        "never" => Some(ColorPolicy::Never),
        _ => None,
    }
}
