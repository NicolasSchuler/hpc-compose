"""Pure, bounded lexical hints for repository artifacts, never shell evaluation.

These are provisional artifact labels and context suggestions. They do not establish
that a file was submitted, that a command runs, or that a script has a defect. This
module has no filesystem, subprocess, or network access.
"""

from __future__ import annotations

import posixpath
import re
import shlex
from pathlib import PurePosixPath

MAX_ITEMS = 200
MAX_REFERENCE_LENGTH = 512
MAX_LOGICAL_COMMAND_CHARACTERS = 8192
MAX_LOGICAL_COMMAND_LINES = 32
SHELL_EXTENSIONS = {".sh", ".bash", ".slurm", ".sbatch"}
BATCH_EXTENSIONS = {".slurm", ".sbatch"}
DOCUMENT_EXTENSIONS = {
    ".md",
    ".mdx",
    ".markdown",
    ".rst",
    ".txt",
    ".adoc",
    ".html",
    ".ipynb",
}
TEMPLATE_EXTENSIONS = {".in", ".j2", ".jinja", ".jinja2", ".tmpl", ".template"}
SHELL_NAMES = {"sh", "bash", "dash", "ksh", "zsh", "ash"}
LAUNCHERS = {"srun", "mpirun", "mpiexec", "ibrun", "jsrun", "aprun", "lrun"}
CONTAINERS = {
    "apptainer",
    "singularity",
    "enroot",
    "shifter",
    "sarus",
    "docker",
    "podman",
}
TUTORIAL_PARTS = {
    "doc",
    "docs",
    "tutorial",
    "tutorials",
    "example",
    "examples",
    "sample",
    "samples",
    "lesson",
    "lessons",
    "workshop",
    "workshops",
}
CONFIG_OPTIONS = {"--config", "--config-file", "--configuration", "--settings"}
SBATCH_VALUE_OPTIONS = {
    "--account",
    "--acctg-freq",
    "--array",
    "--batch",
    "--bb",
    "--bbf",
    "--begin",
    "--chdir",
    "--cluster-constraint",
    "--clusters",
    "--comment",
    "--constraint",
    "--container",
    "--container-id",
    "--core-spec",
    "--cores-per-socket",
    "--cpu-freq",
    "--cpus-per-gpu",
    "--cpus-per-task",
    "--deadline",
    "--delay-boot",
    "--dependency",
    "--distribution",
    "--error",
    "--exclude",
    "--export",
    "--export-file",
    "--extra",
    "--extra-node-info",
    "--gid",
    "--gpu-bind",
    "--gpu-freq",
    "--gpus",
    "--gpus-per-node",
    "--gpus-per-socket",
    "--gpus-per-task",
    "--gres",
    "--gres-flags",
    "--hint",
    "--input",
    "--job-name",
    "--licenses",
    "--mail-type",
    "--mail-user",
    "--mcs-label",
    "--mem",
    "--mem-bind",
    "--mem-per-cpu",
    "--mem-per-gpu",
    "--mincpus",
    "--network",
    "--nice",
    "--nodefile",
    "--nodelist",
    "--nodes",
    "--ntasks",
    "--ntasks-per-core",
    "--ntasks-per-gpu",
    "--ntasks-per-node",
    "--ntasks-per-socket",
    "--output",
    "--partition",
    "--prefer",
    "--priority",
    "--profile",
    "--qos",
    "--reservation",
    "--signal",
    "--sockets-per-node",
    "--switches",
    "--thread-spec",
    "--threads-per-core",
    "--time",
    "--time-min",
    "--tmp",
    "--tres-bind",
    "--tres-per-task",
    "--uid",
    "--wait-all-nodes",
    "--wckey",
    "--wrap",
}
SBATCH_FLAG_OPTIONS = {
    "--contiguous",
    "--exclusive",
    "--get-user-env",
    "--help",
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
    "--usage",
    "--use-min-nodes",
    "--verbose",
    "--version",
    "--wait",
}
SBATCH_SHORT_VALUE = set("AabcdDeGiJLMmNnopqStwx")
SBATCH_SHORT_FLAG = set("HhOQrsVvW")
GENERATOR_EXTENSIONS = {".py", ".pl", ".rb", ".r", ".jl", ".js", ".ts"}
UNCERTAINTY = (
    "Lexical reference only; execution and runtime working directory are unknown."
)


def _tokens(value: str) -> list[str]:
    # shlex retains escaped newlines as tokens. Shell continuation removes them,
    # except inside single quotes; perform only that lexical transformation.
    joined = []
    quote = None
    index = 0
    while index < len(value):
        char = value[index]
        if char == "\\" and quote != "'" and index + 1 < len(value):
            following = value[index + 1]
            if following != "\n":
                joined.extend((char, following))
            index += 2
            continue
        if char == quote:
            quote = None
        elif char in "\"'" and quote is None:
            quote = char
        joined.append(char)
        index += 1
    lexer = shlex.shlex("".join(joined), posix=True, punctuation_chars=";&|()<>")
    lexer.whitespace_split = True
    return list(lexer)


def _here_documents(value: str) -> list[tuple[str, bool]]:
    """Find unquoted here-document operators; delimiters are never expanded."""
    found = []
    quote = None
    index = 0
    while index < len(value):
        char = value[index]
        if char == "\\" and quote != "'":
            index += 2
            continue
        if quote:
            if char == quote:
                quote = None
        elif char in "\"'":
            quote = char
        elif char == "#" and (index == 0 or value[index - 1].isspace()):
            newline = value.find("\n", index)
            if newline == -1:
                break
            index = newline
        elif value.startswith("<<<", index):
            index += 3
            continue
        elif value.startswith("<<", index):
            index += 2
            strip_tabs = value[index : index + 1] == "-"
            index += int(strip_tabs)
            while index < len(value) and value[index] in " \t":
                index += 1
            start = index
            word_quote = None
            while index < len(value):
                char = value[index]
                if char == "\\" and word_quote != "'":
                    index += 2
                    continue
                if word_quote:
                    if char == word_quote:
                        word_quote = None
                elif char in "\"'":
                    word_quote = char
                elif char.isspace() or char in ";|&<>()":
                    break
                index += 1
            try:
                word = shlex.split(value[start:index])
            except ValueError:
                word = []
            if len(word) == 1 and word[0]:
                found.append((word[0], strip_tabs))
            continue
        index += 1
    return found


def _command_segments(tokens: list[str]) -> list[list[str]]:
    """Recognize simple command positions without resolving shell control flow."""
    segments = [[]]
    for token in tokens:
        if token and all(char in ";&|()" for char in token):
            segments.append([])
        else:
            segments[-1].append(token)
    commands = []
    for segment in segments:
        while segment:
            head = segment[0]
            if head in {
                "if",
                "then",
                "elif",
                "else",
                "do",
                "!",
                "{",
                "command",
                "exec",
                "env",
            } or re.match(r"^[A-Za-z_][A-Za-z_0-9]*=", head):
                segment = segment[1:]
            else:
                break
        if segment:
            commands.append(segment)
    return commands


def _submission_target(arguments: list[str]) -> tuple[str | None, str | None]:
    """Return only targets whose position does not depend on unknown option arity."""
    index = 0
    while index < len(arguments):
        token = arguments[index]
        if token in {"<", "<<", "<<<", ">", ">>", "&>", "2>"}:
            return None, "Submission input uses redirection or a here-document."
        if token == "--":
            return (
                (arguments[index + 1], None)
                if index + 1 < len(arguments)
                else (None, None)
            )
        if token.startswith("--wrap=") or token == "--wrap":
            return None, "Submission uses --wrap inline command text."
        if token.startswith("--"):
            option = token.split("=", 1)[0]
            if option not in SBATCH_VALUE_OPTIONS | SBATCH_FLAG_OPTIONS:
                return (
                    None,
                    "Unknown sbatch option arity prevents a literal target inference.",
                )
            if "=" not in token and option in SBATCH_VALUE_OPTIONS:
                index += 1
                if index == len(arguments):
                    return None, "An sbatch option value is missing."
        elif token.startswith("-") and token != "-":
            options = token[1:]
            while options:
                option, options = options[0], options[1:]
                if option in SBATCH_SHORT_VALUE:
                    if not options:
                        index += 1
                        if index == len(arguments):
                            return None, "An sbatch option value is missing."
                    break
                if option not in SBATCH_SHORT_FLAG:
                    return (
                        None,
                        "Unknown sbatch option arity prevents a literal target inference.",
                    )
        else:
            return token, None
        index += 1
    return None, None


def characterize(path: str, data: bytes) -> dict:
    """Return bounded JSON-compatible observations for one repository artifact.

    ``directive_lines`` includes textual occurrences; only the additional
    ``top_level_directive_lines`` contains plausible shell-header directives.
    Even those are not proof that Slurm consumes them. Locations are one-based;
    continued commands use the first physical line of the logical command.
    """
    pure_path = PurePosixPath(path)
    extension = pure_path.suffix.lower() or "<none>"
    facts = {
        "extension": extension,
        "size_bytes": len(data),
        "directive_lines": [],
        "top_level_directive_lines": [],
        "embedded_directive_lines": [],
        "late_directive_lines": [],
        "uncertain_directive_lines": [],
        "launcher_references": [],
        "container_references": [],
        "submission_lines": [],
        "here_document_lines": [],
    }
    evidence: list[dict] = []
    dependencies: list[dict] = []
    truncated: dict[str, int] = {}
    result = {
        "classifications": [],
        "provisional": True,
        "evidence": evidence,
        "provenance": {"tutorial": False, "generated": False},
        "facts": facts,
        "dependencies": dependencies,
        "truncation": truncated,
        "limitations": [
            "Lexical heuristics do not establish execution, submission, correctness, or defects.",
            "No shell AST, variable expansion, includes, imports, or runtime working directory are evaluated.",
        ],
    }

    def append(values: list, value, key: str) -> None:
        if len(values) < MAX_ITEMS:
            values.append(value)
        else:
            truncated[key] = truncated.get(key, 0) + 1

    def fact(key: str, value) -> None:
        append(facts[key], value, f"facts.{key}")

    def observe(kind: str, line: int | None = None, token: str | None = None) -> None:
        item = {"kind": kind}
        if line is not None:
            item["line"] = line
        if token is not None:
            item["token"] = token[:MAX_REFERENCE_LENGTH]
        append(evidence, item, "evidence")

    def dependency(
        kind: str, reference: str, line: int, uncertainty: str = UNCERTAINTY
    ) -> None:
        item = {
            "kind": kind,
            "reference": reference[:MAX_REFERENCE_LENGTH],
            "line": line,
            "uncertainty": uncertainty,
        }
        if len(reference) > MAX_REFERENCE_LENGTH:
            item["reference_truncated"] = True
            truncated["dependency_reference_characters"] = (
                truncated.get("dependency_reference_characters", 0)
                + len(reference)
                - MAX_REFERENCE_LENGTH
            )
        append(dependencies, item, "dependencies")

    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        observe("non_utf8_content")
        result["classifications"] = ["other_or_uncertain"]
        return result
    if "\x00" in text or any(
        ord(char) < 32 and char not in "\t\n\r\f" for char in text
    ):
        observe("binary_or_control_character_content")
        result["classifications"] = ["other_or_uncertain"]
        return result
    lines = text.splitlines()
    lexical_stopped = False

    def stop_lexical_parsing(number: int, logical_start: int) -> None:
        nonlocal lexical_stopped
        lexical_stopped = True
        facts["lexical_parsing_stopped_line"] = number
        truncated["shell_parsing_lines"] = len(lines) - logical_start + 1
        observe("shell_lexical_work_limit", number)
        result["limitations"].append(
            f"Shell lexical parsing stopped at line {number}: a logical command exceeded "
            f"{MAX_LOGICAL_COMMAND_CHARACTERS} characters or {MAX_LOGICAL_COMMAND_LINES} lines. "
            "Remaining text supplies only simple directive observations; command and directive context is unknown."
        )

    lower_parts = {part.lower() for part in pure_path.parts}
    document = extension in DOCUMENT_EXTENSIONS or pure_path.name.lower().split(".")[
        0
    ] in {"readme", "readme-slurm"}
    tutorial = bool(lower_parts & TUTORIAL_PARTS)
    template = extension in TEMPLATE_EXTENSIONS or bool(
        lower_parts & {"template", "templates"}
    )
    # Exclude nested opener characters so malformed repeated delimiters cannot
    # make an unanchored match rescan the entire remaining line at each opener.
    if re.search(r"\{\{[^{}\n]*\}\}|\{%[^{}\n]*%\}|@[A-Z][A-Z_0-9]*@", text):
        template = True
        observe("template_placeholder")
    if extension in TEMPLATE_EXTENSIONS:
        observe("template_extension", token=extension)
    generated = False
    for number, line in enumerate(lines[:40], 1):
        comment = line.lstrip().startswith(("#", "//", "/*", "*", "<!--", ";"))
        if line.strip() and not comment:
            break
        lower_line = line.lower()
        edit_marker = lower_line.find("do not edit")
        generated_marker = bool(
            re.search(
                r"(?:automatically generated|auto[- ]generated|generated (?:by|from))",
                lower_line,
            )
        ) or (
            edit_marker != -1
            and lower_line.find("generat", edit_marker + len("do not edit")) != -1
        )
        if comment and generated_marker:
            generated = True
            observe("generated_content_marker", number)
            break
    result["provenance"] = {"tutorial": tutorial or document, "generated": generated}
    if tutorial:
        observe("tutorial_path")
    if document:
        observe("documentation_path")

    shebang_shell = False
    non_shell_shebang = False
    if lines and lines[0].startswith("#!"):
        if len(lines[0]) + 1 > MAX_LOGICAL_COMMAND_CHARACTERS:
            stop_lexical_parsing(1, 1)
            interpreters = []
        else:
            try:
                interpreters = _tokens(lines[0][2:])
            except ValueError:
                interpreters = []
        interpreter = posixpath.basename(interpreters[0]) if interpreters else None
        if interpreter == "env":
            interpreter = next(
                (
                    posixpath.basename(value)
                    for value in interpreters[1:]
                    if not value.startswith("-") and "=" not in value
                ),
                None,
            )
        shebang_shell = interpreter in SHELL_NAMES
        non_shell_shebang = bool(interpreter) and not shebang_shell
        observe(
            "shell_shebang" if shebang_shell else "other_shebang",
            1,
            interpreter,
        )
    shell_like = not non_shell_shebang and (
        shebang_shell or extension in SHELL_EXTENSIONS or extension == "<none>"
    )
    directive_pattern = re.compile(r"^\s*#SBATCH(?:\s|$)")
    textual_directive_pattern = re.compile(r"#SBATCH\b")
    has_directive = any(textual_directive_pattern.search(line) for line in lines)
    if not shell_like and not document and not template and has_directive:
        first = next((line.strip() for line in lines if line.strip()), "")
        shell_like = first.startswith("#SBATCH") and bool(
            re.search(r"(?m)^[ \t]*(?:srun|mpirun|mpiexec)\s", text)
        )
    slurm_text = bool(re.search(r"\b(?:sbatch|srun|SBATCH)\b", text))
    generator = (
        template
        or generated
        or ((extension in GENERATOR_EXTENSIONS or non_shell_shebang) and has_directive)
    )
    submission = False
    header_open = True
    meaningful_shell_content = False
    pending = ""
    pending_line = 1
    pending_lines = 0
    here_documents: list[tuple[str, bool]] = []
    here_batch_content = False

    def inspect_command(tokens: list[str], number: int, context: str) -> None:
        nonlocal submission, generator, meaningful_shell_content
        commands = _command_segments(tokens)
        for command in commands:
            if not command:
                continue
            name = posixpath.basename(command[0])
            if context == "shell":
                meaningful_shell_content = True
            if name == "sbatch":
                fact("submission_lines", number)
                observe(
                    "submission_command"
                    if context == "shell"
                    else "embedded_submission_command",
                    number,
                    "sbatch",
                )
                if context == "shell":
                    submission = True
                target, uncertainty = _submission_target(command[1:])
                if target is not None:
                    dependency(
                        "sbatch_target",
                        target,
                        number,
                        UNCERTAINTY
                        if context == "shell"
                        else "Embedded example or template reference; execution and runtime working directory are unknown.",
                    )
                elif uncertainty:
                    observe("submission_target_unresolved", number)
                    dependency("sbatch_target", "", number, uncertainty)
                else:
                    dependency(
                        "sbatch_target",
                        "",
                        number,
                        "No script target observed; sbatch may consume standard input, which is not resolved.",
                    )
            if name in {"source", "."} and len(command) > 1:
                dependency("source", command[1], number)
            if name in SHELL_NAMES and len(command) > 1:
                arguments = command[1:]
                # Shell flags have varied arities. Only uncomplicated script invocations
                # are used; -c/-s and other option-dependent forms remain unexpanded.
                if arguments[0] == "--" and len(arguments) > 1:
                    dependency("shell_script", arguments[1], number)
                elif not arguments[0].startswith("-"):
                    dependency("shell_script", arguments[0], number)
            elif command[0].startswith(("./", "../")):
                dependency("invoked_file", command[0], number)
            if (
                re.fullmatch(r"python(?:\d+(?:\.\d+)?)?|Rscript|perl|ruby|julia", name)
                and len(command) > 1
                and not command[1].startswith("-")
            ):
                dependency("script_reference", command[1], number)
        for index, token in enumerate(tokens):
            name = posixpath.basename(token)
            if name in LAUNCHERS:
                fact(
                    "launcher_references",
                    {"name": name, "line": number, "context": context},
                )
                observe("launcher_reference", number, name)
            if name in CONTAINERS:
                fact(
                    "container_references",
                    {"name": name, "line": number, "context": context},
                )
                observe("container_reference", number, name)
            option, separator, value = token.partition("=")
            if option in CONFIG_OPTIONS:
                reference = (
                    value
                    if separator
                    else (tokens[index + 1] if index + 1 < len(tokens) else "")
                )
                if reference:
                    dependency("config_reference", reference, number)
            if option in {"--container-image", "--image"} and (
                option == "--container-image"
                or any(posixpath.basename(item) in CONTAINERS for item in tokens)
            ):
                reference = (
                    value
                    if separator
                    else (tokens[index + 1] if index + 1 < len(tokens) else "")
                )
                if reference:
                    dependency("container_image", reference, number)
                if option == "--container-image":
                    fact(
                        "container_references",
                        {"name": "pyxis_option", "line": number, "context": context},
                    )
            elif re.search(r"\.(?:sif|simg|sqsh|squashfs)$", token) or token.startswith(
                ("docker://", "oras://", "library://", "shub://")
            ):
                dependency("container_image", token, number)
            if (
                token in {">", ">>"}
                and index + 1 < len(tokens)
                and PurePosixPath(tokens[index + 1]).suffix.lower() in BATCH_EXTENSIONS
            ):
                dependency("generated_output", tokens[index + 1], number)
                generator = True

    for number, line in enumerate(lines, 1):
        directive = bool(directive_pattern.match(line))
        textual_directive = bool(textual_directive_pattern.search(line))
        if textual_directive:
            fact("directive_lines", number)
        if lexical_stopped:
            if textual_directive:
                fact("uncertain_directive_lines", number)
                observe("directive_after_lexical_limit", number, "#SBATCH")
            continue
        if here_documents:
            delimiter, strip_tabs = here_documents[0]
            if (line.lstrip("\t") if strip_tabs else line) == delimiter:
                here_documents.pop(0)
            elif textual_directive:
                fact("embedded_directive_lines", number)
                observe("here_document_directive", number, "#SBATCH")
                here_batch_content = True
            else:
                if len(line) + 1 > MAX_LOGICAL_COMMAND_CHARACTERS:
                    stop_lexical_parsing(number, number)
                    continue
                try:
                    body_tokens = _tokens(line)
                except ValueError:
                    body_tokens = []
                inspect_command(body_tokens, number, "here_document")
            continue
        if textual_directive and not directive:
            fact("embedded_directive_lines", number)
            observe("inline_or_quoted_directive", number, "#SBATCH")
        if directive:
            if document or template or not shell_like or pending:
                fact("embedded_directive_lines", number)
                observe("embedded_directive", number, "#SBATCH")
            elif header_open:
                fact("top_level_directive_lines", number)
                observe("candidate_header_directive", number, "#SBATCH")
            else:
                fact("late_directive_lines", number)
                observe("directive_after_shell_content", number, "#SBATCH")
            if not pending:
                continue
        if not pending and (not line.strip() or line.lstrip().startswith("#")):
            continue
        if document and not pending:
            line = line.strip().removeprefix("$ ")
            # Prose is not shell grammar: an apostrophe in a paragraph must not
            # swallow later fenced examples as an unfinished shell quotation.
            names = {
                "sbatch",
                "source",
                "cat",
                ".",
                *SHELL_NAMES,
                *LAUNCHERS,
                *CONTAINERS,
            }
            first_word = line.split(maxsplit=1)[0] if line else ""
            if first_word not in names:
                continue
        if not pending:
            pending_line = number
        if (
            len(pending) + len(line) + 1 > MAX_LOGICAL_COMMAND_CHARACTERS
            or pending_lines + 1 > MAX_LOGICAL_COMMAND_LINES
        ):
            stop_lexical_parsing(number, pending_line)
            continue
        pending += line + "\n"
        pending_lines += 1
        if line.endswith("\\") and (len(line) - len(line.rstrip("\\"))) % 2:
            continue
        try:
            tokens = _tokens(pending)
        except ValueError:
            continue
        logical_line = pending
        pending = ""
        pending_lines = 0
        if not tokens:
            continue
        if shell_like and not document and not template:
            header_open = False
        context = (
            "documentation"
            if document
            else "template"
            if template
            else "shell"
            if shell_like
            else "non_shell_text"
        )
        if context != "non_shell_text":
            inspect_command(tokens, pending_line, context)
        for delimiter, strip_tabs in _here_documents(logical_line):
            here_documents.append((delimiter, strip_tabs))
            fact("here_document_lines", pending_line)
            observe("here_document", pending_line)
    if here_batch_content:
        generator = True
    if pending and not lexical_stopped:
        observe("unparsed_shell_quotation", pending_line)
        result["limitations"].append(
            "An unfinished or unsupported quotation prevented some lexical extraction."
        )
    if here_documents and not lexical_stopped:
        observe("unterminated_here_document")
    # Non-shell source is deliberately not treated as executable shell. Explicit
    # subprocess syntax is recorded as a possible submission wrapper, without
    # interpreting string formatting or reconstructing its arguments.
    if (
        not shell_like
        and not document
        and not lexical_stopped
        and re.search(
            r"(?:subprocess\.(?:run|call|Popen|check_call|check_output)|os\.system)\s*\([^\n]*[\"']sbatch(?:[\"'\s])",
            text,
        )
    ):
        submission = True
        observe("non_shell_submission_api")
        result["limitations"].append(
            "Non-shell submission arguments and data flow are not reconstructed."
        )
    classes = result["classifications"]
    if facts["top_level_directive_lines"] or (
        extension in BATCH_EXTENSIONS
        and shell_like
        and meaningful_shell_content
        and (shebang_shell or facts["launcher_references"])
        and not generator
        and not document
    ):
        classes.append("candidate_batch_script")
    if submission:
        classes.append("submission_wrapper")
    if generator:
        classes.append("template_or_generator")
    if (document or tutorial) and slurm_text:
        classes.append("documentation_tutorial_snippet")
    if not classes:
        classes.append("other_or_uncertain")
    return result


def resolve_dependencies(
    path: str, dependencies: list[dict], tree_paths: set[str]
) -> list[dict]:
    """Suggest literal tree paths, never resolve runtime shell semantics.

    The supplied tree is a name inventory, not proof of file content or symlink
    targets. At most root-relative and script-directory-relative matches are
    suggested. Callers retain ``characterize``'s truncation metadata.
    """
    results = []
    for dependency in dependencies[:MAX_ITEMS]:
        row = dict(dependency)
        reference = row.get("reference", "")
        row["candidate_paths"] = []
        original = str(row.get("uncertainty", "")).strip()
        reason = ""
        if not isinstance(reference, str) or not reference:
            resolution, reason = (
                "unresolved_input",
                "No literal file reference is available.",
            )
        elif row.get("reference_truncated") or len(reference) > MAX_REFERENCE_LENGTH:
            resolution, reason = (
                "unresolved_truncated",
                "The reference exceeds the retained reference bound.",
            )
        elif reference.startswith("/") or re.match(r"^[A-Za-z]:[\\/]", reference):
            resolution, reason = (
                "unresolved_absolute",
                "Absolute paths are outside repository-relative context resolution.",
            )
        elif re.match(r"^[A-Za-z][A-Za-z0-9+.-]*://", reference) or re.match(
            r"^[^/\s]+:", reference
        ):
            resolution, reason = (
                "unresolved_external",
                "External references are not fetched or mapped into the repository.",
            )
        elif any(char in reference for char in "$`*?[]{}~\\<>;|&()") or any(
            ord(char) < 32 for char in reference
        ):
            resolution, reason = (
                "unresolved_computed",
                "Expansion, globbing, escaping, or computed syntax is not evaluated.",
            )
        elif row.get("kind") == "container_image" and not re.search(
            r"\.(?:sif|simg|sqsh|squashfs)$", reference
        ):
            resolution, reason = (
                "unresolved_external",
                "Container image names may refer to a registry or runtime store.",
            )
        else:
            possibilities = {
                posixpath.normpath(reference),
                posixpath.normpath(posixpath.join(posixpath.dirname(path), reference)),
            }
            row["candidate_paths"] = sorted(
                candidate
                for candidate in possibilities
                if candidate not in {".", ".."}
                and not candidate.startswith(("../", "/"))
                and candidate in tree_paths
            )
            if row.get("kind") == "source" and "/" not in reference:
                resolution, reason = (
                    "unresolved_path_search",
                    "A bare source name may be searched through PATH; PATH and shell settings are unknown.",
                )
            elif len(row["candidate_paths"]) > 1:
                resolution, reason = (
                    "unresolved_ambiguous",
                    "Both repository-root and script-directory interpretations exist.",
                )
            elif row["candidate_paths"]:
                resolution, reason = (
                    "suggested_literal",
                    "A matching repository tree path is only a context candidate.",
                )
            else:
                resolution, reason = (
                    "unresolved_missing",
                    "Neither repository-root nor script-directory interpretation matches the supplied tree.",
                )
        row["resolution"] = resolution
        row["uncertainty"] = " ".join(
            part
            for part in (
                original,
                reason,
                "Runtime working directory is unknown; no dependency is proven to execute.",
            )
            if part
        )
        results.append(row)
    if len(dependencies) > MAX_ITEMS and results:
        results[-1]["resolution_truncated_dependencies"] = len(dependencies) - MAX_ITEMS
    return results
