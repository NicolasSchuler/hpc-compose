//! A bounded, lexical model of a bash script: enough structure for
//! catalog rules (command words, separators, loop and condition nesting,
//! redirections, nested command substitutions, heredoc bodies), without
//! executing or fully parsing the language. Malformed input never fails; it
//! yields the commands that could be read.

/// Stands for a `$` that does not expand (single-quoted or escaped), so
/// rules looking for variables do not see `'$HOME'` as one.
pub(crate) const LITERAL_DOLLAR: char = '\u{E024}';

/// `text` with literal dollars shown as `$` again and control characters
/// escaped (`\u{1b}`), so script text quoted in a message cannot drive the
/// terminal it is printed on.
pub(crate) fn display(text: &str) -> String {
    let mut shown = String::with_capacity(text.len());
    for ch in text.chars() {
        match ch {
            LITERAL_DOLLAR => shown.push('$'),
            ch if ch.is_control() => shown.extend(ch.escape_default()),
            ch => shown.push(ch),
        }
    }
    shown
}

/// What ends a simple command.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum Separator {
    #[default]
    Newline,
    Semicolon,
    Background,
    And,
    Or,
    Pipe,
    /// `;;` and friends in a `case` arm.
    CaseEnd,
    End,
}

/// One simple command after keyword and grouping words are removed.
#[derive(Debug, Clone, Default)]
pub(crate) struct Command {
    /// Words with quotes removed; `$VAR`, `${...}` and `$(...)` are kept as
    /// written, and a `$` that does not expand becomes [`LITERAL_DOLLAR`].
    pub(super) words: Vec<String>,
    /// Redirection operators and their targets (`>`, `out.log`).
    pub(super) redirects: Vec<(String, String)>,
    /// 1-based line of the command's first word.
    pub(super) line: usize,
    /// Separator before the command.
    pub(super) start: Separator,
    /// Separator after the command.
    pub(super) end: Separator,
    /// Number of enclosing `for`/`while`/`until` loop bodies.
    pub(super) loop_depth: usize,
    /// Part of an `if`, `elif`, `while` or `until` condition.
    pub(super) in_condition: bool,
    /// Inside an `if`/`case` branch body.
    pub(super) in_branch: bool,
    /// Inside a function body (runs only when called).
    pub(super) in_function: bool,
    /// Inside a `$(...)` or backtick substitution.
    pub(super) in_substitution: bool,
    /// Runs in the background, directly or as part of a backgrounded group.
    pub(super) background: bool,
    /// For a command of an inline `sh -c '...'` script: the script's number
    /// and whether its shell was started with `-e`.
    pub(super) inline: Option<(usize, bool)>,
}

impl Command {
    /// Index of the command word: the first word that is not a variable
    /// assignment or one of the prefixes `!`, `time`, `command`, `builtin`.
    pub(super) fn name_index(&self) -> Option<usize> {
        self.words.iter().position(|word| {
            !is_assignment(word) && !matches!(word.as_str(), "!" | "time" | "command" | "builtin")
        })
    }

    /// The command word, if the command runs one.
    pub(super) fn name(&self) -> Option<&str> {
        self.name_index().map(|index| self.words[index].as_str())
    }

    /// Base name of the command word (`/usr/bin/srun` -> `srun`).
    pub(super) fn base_name(&self) -> Option<&str> {
        self.name()
            .map(|name| name.rsplit('/').next().unwrap_or(name))
    }

    /// Words after the command word.
    pub(super) fn args(&self) -> &[String] {
        match self.name_index() {
            Some(index) => &self.words[index + 1..],
            None => &[],
        }
    }

    /// Leading `NAME=value` assignments, and `export`/`declare` arguments.
    pub(super) fn assignments(&self) -> Vec<(&str, &str)> {
        let mut found = self
            .words
            .iter()
            .take_while(|word| is_assignment(word))
            .filter_map(|word| word.split_once('='))
            .collect::<Vec<_>>();
        if matches!(
            self.name(),
            Some("export" | "declare" | "typeset" | "local" | "readonly")
        ) {
            found.extend(
                self.args()
                    .iter()
                    .filter(|word| is_assignment(word))
                    .filter_map(|word| word.split_once('=')),
            );
        }
        found
    }

    /// The command's status is consumed: tested by `if`/`while`, chained with
    /// `&&`/`||`, or piped.
    pub(super) fn status_checked(&self) -> bool {
        self.in_condition
            || matches!(self.end, Separator::And | Separator::Or | Separator::Pipe)
            || matches!(self.start, Separator::And | Separator::Or)
    }

    /// Whether any word equals `word` or starts with `word=`.
    pub(super) fn has_flag(&self, flag: &str) -> bool {
        self.args().iter().any(|word| {
            word == flag
                || word
                    .strip_prefix(flag)
                    .is_some_and(|rest| rest.starts_with('='))
        })
    }

    /// Value of `--flag=value`, `--flag value` or `-f value` / `-fvalue`.
    pub(super) fn flag_value(&self, flags: &[&str]) -> Option<&str> {
        let args = self.args();
        for (index, word) in args.iter().enumerate() {
            for flag in flags {
                if word == flag {
                    return args.get(index + 1).map(String::as_str);
                }
                if let Some(rest) = word.strip_prefix(flag) {
                    if flag.starts_with("--") {
                        if let Some(value) = rest.strip_prefix('=') {
                            return Some(value);
                        }
                    } else if !rest.is_empty() && flag.len() == 2 {
                        return Some(rest);
                    }
                }
            }
        }
        None
    }
}

/// A lexed script.
#[derive(Debug, Clone, Default)]
pub(crate) struct Script {
    pub(super) commands: Vec<Command>,
    /// The `#!` line, if the text starts with one.
    pub(super) shebang: Option<String>,
    /// Lines (1-based) where a backslash is followed by whitespace before the
    /// newline, so it escapes a space instead of continuing the line.
    pub(super) broken_continuations: Vec<usize>,
    /// Line of a continuation backslash on the last line of the text.
    pub(super) trailing_continuation: Option<usize>,
}

pub(crate) fn is_assignment(word: &str) -> bool {
    let Some((name, _)) = word.split_once('=') else {
        return false;
    };
    let name = name.strip_suffix('+').unwrap_or(name);
    let name = name.split('[').next().unwrap_or(name);
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|first| first == '_' || first.is_ascii_alphabetic())
        && chars.all(|ch| ch == '_' || ch.is_ascii_alphanumeric())
}

/// Nesting limit for command substitutions, so hostile input stays bounded.
const MAX_SUBSTITUTION_DEPTH: usize = 8;

/// Lexes `text` into commands.
pub(crate) fn lex(text: &str) -> Script {
    let mut script = Script::default();
    if let Some(first) = text.lines().next()
        && first.starts_with("#!")
    {
        script.shebang = Some(first.trim().to_string());
    }
    for (index, line) in text.lines().enumerate() {
        let trimmed = line.trim_end_matches(['\r']);
        if let Some(before) = trimmed.strip_suffix(|ch: char| ch == ' ' || ch == '\t')
            && before.trim_end().ends_with('\\')
            && !before.trim_end().ends_with("\\\\")
            && !trimmed.trim_start().starts_with('#')
        {
            script.broken_continuations.push(index + 1);
        }
    }
    let lines = text.lines().collect::<Vec<_>>();
    if let Some(last) = lines.last()
        && last.trim_end().ends_with('\\')
        && !last.trim_start().starts_with('#')
    {
        script.trailing_continuation = Some(lines.len());
    }
    let mut lexer = Lexer::new(text, 0);
    lexer.run();
    let mut inline_scripts = 0;
    script.commands = expand_inline(structure(lexer.raw), 0, &mut inline_scripts);
    script
}

/// Inline scripts inside inline scripts that are still read.
const INLINE_DEPTH: usize = 2;

/// Shells whose `-c` argument is a script.
const INLINE_SHELLS: &[&str] = &["sh", "bash", "zsh", "dash", "ksh"];

/// Adds the commands of inline scripts run by a shell in the script itself
/// (`bash -c 'cd /work && ./run'`), at the line of the shell command. A
/// launcher's payload (`srun bash -c '...'`) is left as words: its commands
/// run in the launched tasks, not in this shell.
fn expand_inline(commands: Vec<Command>, depth: usize, counter: &mut usize) -> Vec<Command> {
    let mut out = Vec::with_capacity(commands.len());
    for command in commands {
        let inline = (depth < INLINE_DEPTH)
            .then(|| inline_script(&command))
            .flatten()
            .map(|(errexit, text)| (errexit, display(text)));
        out.push(command.clone());
        let Some((errexit, text)) = inline else {
            continue;
        };
        *counter += 1;
        let number = *counter;
        let mut nested = Lexer::new(&text, 0);
        nested.run();
        for mut inner in expand_inline(structure(nested.raw), depth + 1, counter) {
            inner.line = command.line;
            inner.loop_depth += command.loop_depth;
            inner.in_condition |= command.in_condition;
            inner.in_branch |= command.in_branch;
            inner.in_function |= command.in_function;
            inner.in_substitution |= command.in_substitution;
            inner.background |= command.background;
            if inner.inline.is_none() {
                inner.inline = Some((number, errexit));
            }
            out.push(inner);
        }
    }
    out
}

/// The shell options' `-e` and the script of `bash -c SCRIPT` / `sh -ec SCRIPT`.
fn inline_script(command: &Command) -> Option<(bool, &str)> {
    let name = command.base_name()?;
    if !INLINE_SHELLS.contains(&name) {
        return None;
    }
    let args = command.args();
    let flag = args
        .iter()
        .position(|word| word.starts_with('-') && !word.starts_with("--") && word.contains('c'))?;
    if args[..flag].iter().any(|word| !word.starts_with('-')) {
        return None;
    }
    let errexit = args[..=flag]
        .iter()
        .any(|word| !word.starts_with("--") && word.contains('e'));
    args.get(flag + 1).map(|text| (errexit, text.as_str()))
}

#[derive(Debug, Clone, Default)]
struct RawCommand {
    words: Vec<String>,
    redirects: Vec<(String, String)>,
    heredoc_delimiters: Vec<(String, bool)>,
    line: usize,
    end: Separator,
    in_substitution: bool,
    substitutions: Vec<RawCommand>,
}

struct Lexer {
    chars: Vec<char>,
    pos: usize,
    line: usize,
    depth: usize,
    raw: Vec<RawCommand>,
    current: RawCommand,
    word: Option<String>,
    pending_heredocs: Vec<(String, bool)>,
}

impl Lexer {
    fn new(text: &str, depth: usize) -> Self {
        Self {
            chars: text.chars().collect(),
            pos: 0,
            line: 1,
            depth,
            raw: Vec::new(),
            current: RawCommand::default(),
            word: None,
            pending_heredocs: Vec::new(),
        }
    }

    fn peek(&self, offset: usize) -> Option<char> {
        self.chars.get(self.pos + offset).copied()
    }

    fn word(&mut self) -> &mut String {
        if self.current.words.is_empty() && self.word.is_none() {
            self.current.line = self.line;
        }
        self.word.get_or_insert_with(String::new)
    }

    fn finish_word(&mut self) {
        if let Some(word) = self.word.take() {
            if self.current.words.is_empty() {
                self.current.line = self.line;
            }
            self.current.words.push(word);
        }
    }

    fn finish_command(&mut self, end: Separator) {
        self.finish_word();
        let mut command = std::mem::take(&mut self.current);
        command.end = end;
        if !command.words.is_empty() || !command.redirects.is_empty() {
            for (delimiter, strip) in &command.heredoc_delimiters {
                self.pending_heredocs.push((delimiter.clone(), *strip));
            }
            self.raw.push(command);
        }
    }

    fn run(&mut self) {
        while let Some(ch) = self.peek(0) {
            match ch {
                '\n' => {
                    self.finish_command(Separator::Newline);
                    self.pos += 1;
                    self.line += 1;
                    self.read_heredoc_bodies();
                }
                ' ' | '\t' | '\r' => {
                    self.finish_word();
                    self.pos += 1;
                }
                '#' if self.word.is_none() => {
                    while let Some(next) = self.peek(0) {
                        if next == '\n' {
                            break;
                        }
                        self.pos += 1;
                    }
                }
                '\\' => {
                    if self.peek(1) == Some('\n') {
                        self.pos += 2;
                        self.line += 1;
                    } else {
                        self.pos += 1;
                        if let Some(next) = self.peek(0) {
                            self.word().push(literal(next));
                            self.pos += 1;
                        }
                    }
                }
                '\'' => {
                    self.pos += 1;
                    let word = self.word_take();
                    let mut word = word;
                    while let Some(next) = self.peek(0) {
                        self.pos += 1;
                        if next == '\'' {
                            break;
                        }
                        if next == '\n' {
                            self.line += 1;
                        }
                        word.push(literal(next));
                    }
                    self.word = Some(word);
                }
                '"' => {
                    self.pos += 1;
                    let mut word = self.word_take();
                    while let Some(next) = self.peek(0) {
                        match next {
                            '"' => {
                                self.pos += 1;
                                break;
                            }
                            '\\' => {
                                if let Some(escaped) = self.peek(1) {
                                    if escaped == '\n' {
                                        self.line += 1;
                                    } else {
                                        word.push(literal(escaped));
                                    }
                                    self.pos += 2;
                                } else {
                                    self.pos += 1;
                                }
                            }
                            '$' if self.peek(1) == Some('(') => {
                                let substitution = self.read_substitution();
                                word.push_str(&substitution);
                            }
                            '`' => {
                                let substitution = self.read_backticks();
                                word.push_str(&substitution);
                            }
                            _ => {
                                if next == '\n' {
                                    self.line += 1;
                                }
                                word.push(next);
                                self.pos += 1;
                            }
                        }
                    }
                    self.word = Some(word);
                }
                '$' if self.peek(1) == Some('(') => {
                    let substitution = self.read_substitution();
                    self.word().push_str(&substitution);
                }
                '$' if self.peek(1) == Some('{') => {
                    let start = self.pos;
                    let mut depth = 0_usize;
                    while let Some(next) = self.peek(0) {
                        self.pos += 1;
                        match next {
                            '{' => depth += 1,
                            '}' => {
                                depth = depth.saturating_sub(1);
                                if depth == 0 {
                                    break;
                                }
                            }
                            '\n' => self.line += 1,
                            _ => {}
                        }
                    }
                    let text = self.chars[start..self.pos].iter().collect::<String>();
                    self.word().push_str(&text);
                }
                '`' => {
                    let substitution = self.read_backticks();
                    self.word().push_str(&substitution);
                }
                ';' => {
                    if self.peek(1) == Some(';') {
                        self.pos += 2;
                        if self.peek(0) == Some('&') {
                            self.pos += 1;
                        }
                        self.finish_command(Separator::CaseEnd);
                    } else if self.peek(1) == Some('&') {
                        self.pos += 2;
                        self.finish_command(Separator::CaseEnd);
                    } else {
                        self.pos += 1;
                        self.finish_command(Separator::Semicolon);
                    }
                }
                '&' => {
                    if self.peek(1) == Some('&') {
                        self.pos += 2;
                        self.finish_command(Separator::And);
                    } else if self.peek(1) == Some('>') {
                        self.read_redirect();
                    } else {
                        self.pos += 1;
                        self.finish_command(Separator::Background);
                    }
                }
                '|' => {
                    if self.peek(1) == Some('|') {
                        self.pos += 2;
                        self.finish_command(Separator::Or);
                    } else {
                        self.pos += if self.peek(1) == Some('&') { 2 } else { 1 };
                        self.finish_command(Separator::Pipe);
                    }
                }
                '(' if self.word.is_none() && self.peek(1) == Some('(') => {
                    // Arithmetic command `(( ... ))`, kept as one word.
                    let text = self.read_balanced('(', ')');
                    self.word().push_str(&text);
                }
                '(' | ')' if self.word.as_deref().is_none_or(|word| !word.ends_with('=')) => {
                    // Grouping and function-definition parentheses become words.
                    self.finish_word();
                    self.current.words.push(ch.to_string());
                    if self.current.words.len() == 1 {
                        self.current.line = self.line;
                    }
                    self.pos += 1;
                }
                '(' => {
                    // Array assignment `name=( ... )`.
                    let text = self.read_balanced('(', ')');
                    self.word().push_str(&text);
                }
                '<' | '>' => self.read_redirect(),
                digit
                    if digit.is_ascii_digit()
                        && self.word.is_none()
                        && matches!(self.peek(1), Some('<' | '>')) =>
                {
                    self.read_redirect();
                }
                _ => {
                    self.word().push(ch);
                    self.pos += 1;
                }
            }
        }
        self.finish_command(Separator::End);
    }

    fn word_take(&mut self) -> String {
        if self.current.words.is_empty() && self.word.is_none() {
            self.current.line = self.line;
        }
        self.word.take().unwrap_or_default()
    }

    /// Reads `( ... )` with nesting from the current `open` character.
    fn read_balanced(&mut self, open: char, close: char) -> String {
        let start = self.pos;
        let mut depth = 0_usize;
        while let Some(next) = self.peek(0) {
            self.pos += 1;
            if next == open {
                depth += 1;
            } else if next == close {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    break;
                }
            } else if next == '\n' {
                self.line += 1;
            }
        }
        self.chars[start..self.pos].iter().collect()
    }

    /// Reads `$( ... )`, lexes its contents as nested commands and returns
    /// the text as written.
    fn read_substitution(&mut self) -> String {
        let line = self.line;
        self.pos += 1; // `$`
        let text = self.read_balanced('(', ')');
        let inner = text
            .strip_prefix('(')
            .and_then(|rest| rest.strip_suffix(')'))
            .unwrap_or("");
        if !inner.starts_with('(') {
            self.nested(inner, line);
        }
        format!("${text}")
    }

    fn read_backticks(&mut self) -> String {
        let line = self.line;
        self.pos += 1;
        let start = self.pos;
        while let Some(next) = self.peek(0) {
            if next == '`' {
                break;
            }
            if next == '\n' {
                self.line += 1;
            }
            self.pos += 1;
        }
        let inner = self.chars[start..self.pos].iter().collect::<String>();
        self.pos += 1;
        self.nested(&inner, line);
        format!("`{inner}`")
    }

    fn nested(&mut self, inner: &str, line: usize) {
        if self.depth >= MAX_SUBSTITUTION_DEPTH {
            return;
        }
        let mut lexer = Lexer::new(inner, self.depth + 1);
        lexer.run();
        for mut command in lexer.raw {
            command.line = line + command.line.saturating_sub(1);
            command.in_substitution = true;
            self.current.substitutions.push(command);
        }
    }

    fn read_redirect(&mut self) {
        self.finish_word();
        let mut operator = String::new();
        while let Some(next) = self.peek(0) {
            if next.is_ascii_digit() || matches!(next, '<' | '>' | '&' | '|' | '-') {
                // `2>&1`, `&>`, `>>`, `<<-`, `>|`.
                if next == '-' && !operator.ends_with("<<") && !operator.ends_with('&') {
                    break;
                }
                operator.push(next);
                self.pos += 1;
                if operator.ends_with("&1") || operator.ends_with("&2") {
                    break;
                }
            } else {
                break;
            }
        }
        while matches!(self.peek(0), Some(' ' | '\t')) {
            self.pos += 1;
        }
        if operator.ends_with("&1") || operator.ends_with("&2") || operator.ends_with("&-") {
            self.current.redirects.push((operator, String::new()));
            return;
        }
        // The target is the next word (quotes removed).
        let mut target = String::new();
        while let Some(next) = self.peek(0) {
            match next {
                ' ' | '\t' | '\n' | ';' | '&' | '|' | '<' | '>' | ')' => break,
                '\'' | '"' => {
                    self.pos += 1;
                    while let Some(inner) = self.peek(0) {
                        self.pos += 1;
                        if inner == next {
                            break;
                        }
                        target.push(inner);
                    }
                }
                _ => {
                    target.push(next);
                    self.pos += 1;
                }
            }
        }
        if operator == "<<" || operator == "<<-" {
            self.current
                .heredoc_delimiters
                .push((target.clone(), operator == "<<-"));
        }
        self.current.redirects.push((operator, target));
    }

    /// After a newline, consumes the bodies of heredocs opened on that line.
    fn read_heredoc_bodies(&mut self) {
        let pending = std::mem::take(&mut self.pending_heredocs);
        for (delimiter, strip_tabs) in pending {
            while self.peek(0).is_some() {
                let start = self.pos;
                while self.peek(0).is_some_and(|next| next != '\n') {
                    self.pos += 1;
                }
                let line = self.chars[start..self.pos].iter().collect::<String>();
                if self.peek(0) == Some('\n') {
                    self.pos += 1;
                }
                self.line += 1;
                let candidate = if strip_tabs {
                    line.trim_start_matches('\t')
                } else {
                    line.as_str()
                };
                if candidate.trim_end_matches('\r') == delimiter {
                    break;
                }
            }
        }
    }
}

fn literal(ch: char) -> char {
    if ch == '$' { LITERAL_DOLLAR } else { ch }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Block {
    If,
    Loop,
    Case,
    Group {
        background_from: usize,
        function: bool,
    },
    Subshell {
        from: usize,
    },
}

/// Turns raw commands into structured ones: strips keywords and grouping
/// words, tracks nesting and propagates background groups.
fn structure(raw: Vec<RawCommand>) -> Vec<Command> {
    let mut out: Vec<Command> = Vec::new();
    let mut stack: Vec<Block> = Vec::new();
    let mut in_condition = false;
    let mut loop_header = false;
    let mut previous_end = Separator::Newline;
    let mut pending_function = false;
    // The next words begin a `case` arm, with its pattern before `)`.
    let mut arm_start = false;
    for raw_command in raw {
        let RawCommand {
            words,
            redirects,
            line,
            end,
            substitutions,
            in_substitution,
            ..
        } = raw_command;
        let mut words = words.into_iter().collect::<std::collections::VecDeque<_>>();
        let start = previous_end;
        previous_end = end;
        // Leading keywords and grouping words.
        while let Some(first) = words.front().cloned() {
            if arm_start && stack.last() == Some(&Block::Case) && first != "esac" {
                break;
            }
            match first.as_str() {
                "if" | "elif" => {
                    if first == "if" {
                        stack.push(Block::If);
                    }
                    in_condition = true;
                }
                "then" | "else" => in_condition = false,
                "fi" => {
                    pop(&mut stack, Block::If);
                }
                "while" | "until" => {
                    stack.push(Block::Loop);
                    in_condition = true;
                    loop_header = false;
                }
                "for" | "select" => {
                    stack.push(Block::Loop);
                    loop_header = true;
                }
                "do" => {
                    in_condition = false;
                    loop_header = false;
                }
                "done" => {
                    pop(&mut stack, Block::Loop);
                }
                "case" => {
                    // `case WORD in`, possibly followed by the first arm.
                    stack.push(Block::Case);
                    let header = words
                        .iter()
                        .position(|word| word == "in")
                        .map_or(words.len(), |index| index + 1);
                    words.drain(..header);
                    arm_start = true;
                    continue;
                }
                "esac" => {
                    pop(&mut stack, Block::Case);
                    arm_start = false;
                }
                "{" => stack.push(Block::Group {
                    background_from: out.len(),
                    function: std::mem::take(&mut pending_function),
                }),
                "}" => close_group(&mut stack, &mut out, end),
                "(" => stack.push(Block::Subshell { from: out.len() }),
                ")" => close_subshell(&mut stack, &mut out, end),
                "function" => {
                    pending_function = true;
                    words.clear();
                    break;
                }
                "!" | "time" => {}
                _ => break,
            }
            words.pop_front();
        }
        if loop_header {
            // `for x in a b c` before `do`: a header, not a command. A `do`
            // on the same line was consumed above.
            words.clear();
        }
        // Case arm patterns `a|b)` or `(a)`, up to the closing parenthesis.
        if arm_start && stack.last() == Some(&Block::Case) && !words.is_empty() {
            if let Some(close) = words
                .iter()
                .position(|word| word == ")" || (word.ends_with(')') && !word.contains("$(")))
            {
                words.drain(..=close);
                arm_start = false;
            } else if end == Separator::Pipe {
                // `a|b)`: the `|` separates pattern alternatives.
                words.clear();
                previous_end = Separator::Newline;
            } else {
                arm_start = false;
            }
        }
        if end == Separator::CaseEnd {
            arm_start = true;
        }
        // Function definitions `name() {` or `name() (`.
        if words.len() >= 3 && words[1] == "(" && words[2] == ")" {
            pending_function = true;
            let rest = words.split_off(3);
            words = rest;
            if words.front().map(String::as_str) == Some("{") {
                words.pop_front();
                stack.push(Block::Group {
                    background_from: out.len(),
                    function: true,
                });
                pending_function = false;
            }
        }
        // Trailing grouping words `}` / `)`, possibly before `&`.
        let mut trailing_close = Vec::new();
        while let Some(last) = words.back() {
            if last == "}" || last == ")" || last == "done" || last == "fi" || last == "esac" {
                trailing_close.push(words.pop_back().unwrap_or_default());
            } else {
                break;
            }
        }
        let words = words.into_iter().collect::<Vec<_>>();
        let loop_depth = stack.iter().filter(|block| **block == Block::Loop).count();
        let in_function = stack
            .iter()
            .any(|block| matches!(block, Block::Group { function: true, .. }));
        let in_branch = stack
            .iter()
            .any(|block| matches!(block, Block::If | Block::Case));
        for mut nested in substitutions {
            let nested_words = std::mem::take(&mut nested.words);
            out.push(Command {
                words: nested_words,
                redirects: nested.redirects,
                line: nested.line.max(line),
                start: Separator::Newline,
                end: nested.end,
                loop_depth,
                in_condition,
                in_branch,
                in_function,
                in_substitution: true,
                background: false,
                inline: None,
            });
        }
        if !words.is_empty() || !redirects.is_empty() {
            out.push(Command {
                words,
                redirects,
                line,
                start,
                end,
                loop_depth,
                in_condition: in_condition && !loop_header,
                in_branch,
                in_function,
                in_substitution,
                background: end == Separator::Background,
                inline: None,
            });
        }
        for close in trailing_close.into_iter().rev() {
            match close.as_str() {
                "}" => close_group(&mut stack, &mut out, end),
                ")" => close_subshell(&mut stack, &mut out, end),
                "done" => pop(&mut stack, Block::Loop),
                "fi" => pop(&mut stack, Block::If),
                _ => pop(&mut stack, Block::Case),
            }
        }
    }
    out
}

fn pop(stack: &mut Vec<Block>, kind: Block) {
    if let Some(index) = stack.iter().rposition(|block| *block == kind) {
        stack.truncate(index);
    }
}

fn close_group(stack: &mut Vec<Block>, out: &mut [Command], end: Separator) {
    if let Some(index) = stack
        .iter()
        .rposition(|block| matches!(block, Block::Group { .. }))
    {
        if let Block::Group {
            background_from, ..
        } = stack[index]
            && end == Separator::Background
        {
            for command in out.iter_mut().skip(background_from) {
                command.background = true;
            }
        }
        stack.truncate(index);
    }
}

fn close_subshell(stack: &mut Vec<Block>, out: &mut [Command], end: Separator) {
    if let Some(index) = stack
        .iter()
        .rposition(|block| matches!(block, Block::Subshell { .. }))
    {
        if let Block::Subshell { from } = stack[index]
            && end == Separator::Background
        {
            for command in out.iter_mut().skip(from) {
                command.background = true;
            }
        }
        stack.truncate(index);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn names(script: &Script) -> Vec<String> {
        script
            .commands
            .iter()
            .filter_map(|command| command.name().map(str::to_string))
            .collect()
    }

    #[test]
    fn commands_keywords_and_separators() {
        let script = lex(
            "#!/bin/bash\n#SBATCH -N 2\nset -e\nfor f in a b; do\n  srun -n 1 ./x \"$f\" &\ndone\nwait\nif [ -f out ]; then rm -f out; fi\n",
        );
        assert_eq!(script.shebang.as_deref(), Some("#!/bin/bash"));
        assert_eq!(names(&script), ["set", "srun", "wait", "[", "rm"]);
        let srun = &script.commands[1];
        assert_eq!(srun.loop_depth, 1);
        assert!(srun.background);
        assert_eq!(srun.args(), ["-n", "1", "./x", "$f"]);
        assert_eq!(srun.line, 5);
        assert!(script.commands[3].in_condition);
        assert!(script.commands[4].in_branch);
    }

    #[test]
    fn substitutions_heredocs_redirects_and_groups() {
        let script = lex(
            "jobid=$(sbatch --parsable job.sh)\ncat > in.txt <<'EOF'\nsrun not-a-command\nEOF\n( step1; step2 ) &\nprog >out.log 2>&1\n",
        );
        let sbatch = script
            .commands
            .iter()
            .find(|command| command.name() == Some("sbatch"))
            .expect("nested sbatch");
        assert!(sbatch.in_substitution);
        let cat = script
            .commands
            .iter()
            .find(|command| command.name() == Some("cat"))
            .expect("cat");
        assert_eq!(cat.redirects[0].0, ">");
        assert!(!names(&script).contains(&"not-a-command".to_string()));
        let steps = script
            .commands
            .iter()
            .filter(|command| matches!(command.name(), Some("step1" | "step2")))
            .collect::<Vec<_>>();
        assert!(steps.iter().all(|command| command.background));
        let prog = script.commands.last().expect("prog");
        assert_eq!(prog.redirects[0], (">".to_string(), "out.log".to_string()));
    }

    #[test]
    fn continuations_and_malformed_input() {
        let script = lex("srun -n 4 \\\n  ./app\nsrun ./b \\ \n");
        assert_eq!(script.commands[0].args(), ["-n", "4", "./app"]);
        assert_eq!(script.broken_continuations, [3]);
        // Unbalanced input never panics.
        for text in [
            "echo \"unterminated",
            "$(((",
            "cat <<EOF\nno end",
            "}}}))) done fi",
        ] {
            let _ = lex(text);
        }
    }
}
