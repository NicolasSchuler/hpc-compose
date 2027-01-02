use super::*;
use crate::dotenv::DotenvLineErrorKind;

#[derive(Clone, Copy)]
enum Expected<'a, T> {
    Ok(T),
    Err(&'a str),
}

#[test]
fn braced_expression_table_preserves_resolution_and_reference_scanning() {
    struct Case {
        label: &'static str,
        input: &'static str,
        vars: &'static [(&'static str, &'static str)],
        interpolation: Expected<'static, &'static str>,
        references: Expected<'static, &'static [&'static str]>,
    }

    const SET_EMPTY_NESTED: &[(&str, &str)] =
        &[("SET", "value"), ("EMPTY", ""), ("NESTED", "nested")];
    const SET_EMPTY: &[(&str, &str)] = &[("SET", "value"), ("EMPTY", "")];
    const NO_VARS: &[(&str, &str)] = &[];
    const SET_REF: &[&str] = &["SET"];
    const EMPTY_REF: &[&str] = &["EMPTY"];
    const UNSET_REF: &[&str] = &["UNSET"];
    const EMPTY_NESTED_REFS: &[&str] = &["EMPTY", "NESTED"];
    const UNSET_NESTED_REFS: &[&str] = &["UNSET", "NESTED"];

    let cases = [
        Case {
            label: "direct set",
            input: "${SET}",
            vars: SET_EMPTY,
            interpolation: Expected::Ok("value"),
            references: Expected::Ok(SET_REF),
        },
        Case {
            label: "direct empty",
            input: "${EMPTY}",
            vars: SET_EMPTY,
            interpolation: Expected::Ok(""),
            references: Expected::Ok(EMPTY_REF),
        },
        Case {
            label: "direct unset",
            input: "${UNSET}",
            vars: NO_VARS,
            interpolation: Expected::Err("missing variable 'UNSET'"),
            references: Expected::Ok(UNSET_REF),
        },
        Case {
            label: "colon question set skips malformed message",
            input: "${SET:?${}}",
            vars: SET_EMPTY,
            interpolation: Expected::Ok("value"),
            references: Expected::Ok(SET_REF),
        },
        Case {
            label: "colon question empty traverses nested message",
            input: "${EMPTY:?empty ${NESTED:-fallback}}",
            vars: SET_EMPTY_NESTED,
            interpolation: Expected::Err("'EMPTY' is required: empty nested"),
            references: Expected::Ok(EMPTY_NESTED_REFS),
        },
        Case {
            label: "colon question unset traverses nested message default",
            input: "${UNSET:?unset ${NESTED:-fallback}}",
            vars: SET_EMPTY,
            interpolation: Expected::Err("'UNSET' is required: unset fallback"),
            references: Expected::Ok(UNSET_NESTED_REFS),
        },
        Case {
            label: "colon dash set skips malformed default",
            input: "${SET:-${}}",
            vars: SET_EMPTY,
            interpolation: Expected::Ok("value"),
            references: Expected::Ok(SET_REF),
        },
        Case {
            label: "colon dash empty traverses nested default",
            input: "${EMPTY:-empty ${NESTED:-fallback}}",
            vars: SET_EMPTY_NESTED,
            interpolation: Expected::Ok("empty nested"),
            references: Expected::Ok(EMPTY_NESTED_REFS),
        },
        Case {
            label: "colon dash unset traverses nested default",
            input: "${UNSET:-unset ${NESTED:-fallback}}",
            vars: SET_EMPTY,
            interpolation: Expected::Ok("unset fallback"),
            references: Expected::Ok(UNSET_NESTED_REFS),
        },
        Case {
            label: "question set skips malformed message",
            input: "${SET?${}}",
            vars: SET_EMPTY,
            interpolation: Expected::Ok("value"),
            references: Expected::Ok(SET_REF),
        },
        Case {
            label: "question empty skips malformed message",
            input: "${EMPTY?${}}",
            vars: SET_EMPTY,
            interpolation: Expected::Ok(""),
            references: Expected::Ok(EMPTY_REF),
        },
        Case {
            label: "question unset traverses nested message default",
            input: "${UNSET?unset ${NESTED:-fallback}}",
            vars: SET_EMPTY,
            interpolation: Expected::Err("'UNSET' is required: unset fallback"),
            references: Expected::Ok(UNSET_NESTED_REFS),
        },
        Case {
            label: "dash set skips malformed default",
            input: "${SET-${}}",
            vars: SET_EMPTY,
            interpolation: Expected::Ok("value"),
            references: Expected::Ok(SET_REF),
        },
        Case {
            label: "dash empty skips malformed default",
            input: "${EMPTY-${}}",
            vars: SET_EMPTY,
            interpolation: Expected::Ok(""),
            references: Expected::Ok(EMPTY_REF),
        },
        Case {
            label: "dash unset traverses nested default",
            input: "${UNSET-unset ${NESTED:-fallback}}",
            vars: SET_EMPTY,
            interpolation: Expected::Ok("unset fallback"),
            references: Expected::Ok(UNSET_NESTED_REFS),
        },
        Case {
            label: "empty expression",
            input: "${}",
            vars: NO_VARS,
            interpolation: Expected::Err("invalid variable expression in '${}'"),
            references: Expected::Err("invalid variable expression in '${}'"),
        },
        Case {
            label: "invalid name",
            input: "${1BAD}",
            vars: NO_VARS,
            interpolation: Expected::Err("invalid variable expression in '${1BAD}'"),
            references: Expected::Err("invalid variable expression in '${1BAD}'"),
        },
        Case {
            label: "unsupported operator",
            input: "${SET:+alternate}",
            vars: SET_EMPTY,
            interpolation: Expected::Err(
                "invalid variable expression '${SET:+alternate}' in '${SET:+alternate}'",
            ),
            references: Expected::Err(
                "invalid variable expression '${SET:+alternate}' in '${SET:+alternate}'",
            ),
        },
        Case {
            label: "unterminated expression",
            input: "${SET",
            vars: SET_EMPTY,
            interpolation: Expected::Err("unterminated variable expression in '${SET'"),
            references: Expected::Err("unterminated variable expression in '${SET'"),
        },
        Case {
            label: "unterminated expression after multibyte text",
            input: "é${SET",
            vars: SET_EMPTY,
            interpolation: Expected::Err("unterminated variable expression in '${SET'"),
            references: Expected::Err("unterminated variable expression in '${SET'"),
        },
        Case {
            label: "invalid name after multibyte text in a selected fallback",
            input: "${UNSET:-🧪${1BAD}}",
            vars: NO_VARS,
            interpolation: Expected::Err("invalid variable expression in '${1BAD}'"),
            references: Expected::Err("invalid variable expression in '${1BAD}'"),
        },
        Case {
            label: "adjacent Unicode and nested default",
            input: "é${UNSET:-猫${NESTED}}🎉",
            vars: SET_EMPTY_NESTED,
            interpolation: Expected::Ok("é猫nested🎉"),
            references: Expected::Ok(UNSET_NESTED_REFS),
        },
        Case {
            label: "unterminated nested expression",
            input: "${SET:-${NESTED}",
            vars: SET_EMPTY_NESTED,
            interpolation: Expected::Err("unterminated variable expression in '${SET:-${NESTED}'"),
            references: Expected::Err("unterminated variable expression in '${SET:-${NESTED}'"),
        },
        Case {
            label: "taken malformed nested default",
            input: "${UNSET:-${}}",
            vars: NO_VARS,
            interpolation: Expected::Err("invalid variable expression in '${}'"),
            references: Expected::Err("invalid variable expression in '${}'"),
        },
    ];

    for case in cases {
        let values = case
            .vars
            .iter()
            .map(|&(key, value)| (key.to_string(), value.to_string()))
            .collect::<BTreeMap<_, _>>();

        let vars = InterpolationVars::new(&values);
        match case.interpolation {
            Expected::Ok(expected) => assert_eq!(
                interpolate_string(case.input, &vars)
                    .unwrap_or_else(|error| panic!("{}: {error}", case.label)),
                expected,
                "{} interpolation",
                case.label
            ),
            Expected::Err(expected) => assert_eq!(
                interpolate_string(case.input, &vars)
                    .expect_err(case.label)
                    .to_string(),
                expected,
                "{} interpolation error",
                case.label
            ),
        }

        let result = referenced_variables_in_string(case.input, &values);
        match case.references {
            Expected::Ok(expected) => {
                let references = result.unwrap_or_else(|error| panic!("{}: {error}", case.label));
                assert_eq!(
                    references,
                    expected
                        .iter()
                        .map(|name| (*name).to_string())
                        .collect::<BTreeSet<_>>(),
                    "{} references",
                    case.label
                );
            }
            Expected::Err(expected) => assert_eq!(
                result.expect_err(case.label).to_string(),
                expected,
                "{} reference error",
                case.label
            ),
        }
    }
}

#[test]
fn dotenv_loader_handles_quotes_exports_missing_and_parse_errors() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    assert!(
        load_dotenv_vars(tmpdir.path())
            .expect("missing dotenv")
            .is_empty()
    );

    fs::write(
        tmpdir.path().join(".env"),
        "\n# comment\nexport DOUBLE=\"two words\"\nSINGLE='one word'\nPLAIN=value\nEMPTY=\n",
    )
    .expect("dotenv");
    let vars = load_dotenv_vars(tmpdir.path()).expect("load dotenv");
    assert_eq!(vars.get("DOUBLE").map(String::as_str), Some("two words"));
    assert_eq!(vars.get("SINGLE").map(String::as_str), Some("one word"));
    assert_eq!(vars.get("PLAIN").map(String::as_str), Some("value"));
    assert_eq!(vars.get("EMPTY").map(String::as_str), Some(""));

    fs::write(tmpdir.path().join(".env"), "BROKEN\n").expect("broken dotenv");
    assert!(
        load_dotenv_vars(tmpdir.path())
            .expect_err("missing equals")
            .to_string()
            .contains("must use KEY=VALUE syntax")
    );

    fs::write(tmpdir.path().join(".env"), "=nope\n").expect("empty key dotenv");
    assert!(
        load_dotenv_vars(tmpdir.path())
            .expect_err("empty key")
            .to_string()
            .contains("empty variable name")
    );
}

#[test]
fn parse_env_file_reuses_dotenv_line_grammar() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = tmpdir.path().join("service.env");

    fs::write(&path, "# comment\nexport A=one\nB='two words'\n").expect("write env file");
    let vars = match parse_env_file(&path) {
        Ok(vars) => vars,
        Err(_) => panic!("expected a parseable env file"),
    };
    assert_eq!(vars.get("A").map(String::as_str), Some("one"));
    assert_eq!(vars.get("B").map(String::as_str), Some("two words"));

    fs::write(&path, "GOOD=1\nBROKEN\n").expect("write malformed env file");
    match parse_env_file(&path) {
        Err(ParseEnvFileError::Line(error)) => {
            assert_eq!(error.line, 2);
            assert_eq!(error.kind, DotenvLineErrorKind::MissingEquals);
        }
        other => panic!("expected a malformed-line error, got {:?}", other.is_ok()),
    }
}

#[test]
fn dotenv_parser_preserves_edge_grammar_and_last_value_wins() {
    let vars = parse_dotenv_lines(concat!(
        "  # comment with leading whitespace\n",
        " export EMPTY =   \n",
        "DUPLICATE=first\n",
        " DUPLICATE = second \n",
        "DOUBLE=\"two words\"\n",
        "SINGLE='one word'\n",
        "EMPTY_DOUBLE=\"\"\n",
        "EMPTY_SINGLE=''\n",
        "UNMATCHED_SINGLE='left\n",
        "UNMATCHED_DOUBLE=\"right\n",
        "MISMATCHED_SINGLE='left\"\n",
        "MISMATCHED_DOUBLE=\"right'\n",
    ))
    .expect("dotenv grammar");

    assert_eq!(vars.get("EMPTY").map(String::as_str), Some(""));
    assert_eq!(vars.get("DUPLICATE").map(String::as_str), Some("second"));
    assert_eq!(vars.get("DOUBLE").map(String::as_str), Some("two words"));
    assert_eq!(vars.get("SINGLE").map(String::as_str), Some("one word"));
    assert_eq!(vars.get("EMPTY_DOUBLE").map(String::as_str), Some(""));
    assert_eq!(vars.get("EMPTY_SINGLE").map(String::as_str), Some(""));
    assert_eq!(
        vars.get("UNMATCHED_SINGLE").map(String::as_str),
        Some("'left")
    );
    assert_eq!(
        vars.get("UNMATCHED_DOUBLE").map(String::as_str),
        Some("\"right")
    );
    assert_eq!(
        vars.get("MISMATCHED_SINGLE").map(String::as_str),
        Some("'left\"")
    );
    assert_eq!(
        vars.get("MISMATCHED_DOUBLE").map(String::as_str),
        Some("\"right'")
    );
}

#[test]
fn dotenv_loader_reports_exact_line_and_reason() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = tmpdir.path().join(".env");

    fs::write(&path, "GOOD=1\n# comment\nBROKEN\n").expect("dotenv");
    assert_eq!(
        load_dotenv_vars(tmpdir.path())
            .expect_err("missing equals")
            .to_string(),
        format!(
            "failed to parse {}: line 3 must use KEY=VALUE syntax",
            path.display()
        )
    );

    fs::write(&path, "GOOD=1\n\n = value\n").expect("dotenv");
    assert_eq!(
        load_dotenv_vars(tmpdir.path())
            .expect_err("empty key")
            .to_string(),
        format!(
            "failed to parse {}: line 3 has an empty variable name",
            path.display()
        )
    );
}

#[test]
fn parse_env_file_missing_file_is_a_plain_io_error() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let missing = tmpdir.path().join("does-not-exist.env");
    match parse_env_file(&missing) {
        Err(ParseEnvFileError::Io(error)) => {
            assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
        }
        other => panic!("expected an I/O error, got {:?}", other.is_ok()),
    }
}

#[test]
fn interpolate_string_covers_required_defaults_escapes_and_errors() {
    let values = BTreeMap::from([
        ("FOO".to_string(), "value".to_string()),
        ("EMPTY".to_string(), String::new()),
        ("INNER".to_string(), "inner".to_string()),
    ]);
    let vars = InterpolationVars::new(&values);

    assert_eq!(
        interpolate_string("pre-$FOO-${FOO}-$$", &vars).expect("basic interpolation"),
        "pre-value-value-$"
    );
    assert_eq!(
        interpolate_string("${EMPTY:-fallback}", &vars).expect("colon default"),
        "fallback"
    );
    assert_eq!(
        interpolate_string("${EMPTY-fallback}", &vars).expect("dash default"),
        ""
    );
    assert_eq!(
        interpolate_string("${MISSING:-${INNER:-fallback}}", &vars).expect("nested default"),
        "inner"
    );
    assert_eq!(
        interpolate_string("literal $9 and $$FOO", &vars).expect("literal dollars"),
        "literal $9 and $FOO"
    );
    assert_eq!(
        interpolate_string("${FOO?bad}", &vars).expect("required var satisfied"),
        "value"
    );

    for input in ["$MISSING", "${MISSING}", "${}", "${1BAD}", "${FOO"] {
        assert!(
            interpolate_string(input, &vars).is_err(),
            "{input} should be rejected"
        );
    }
}

#[test]
fn ascii_identifier_policy_preserves_interpolation_scanning() {
    for &(name, expected) in crate::domain::ASCII_IDENTIFIER_NAME_CASES {
        let mut chars = name.chars();
        let actual = chars.next().is_some_and(|first| {
            ascii_identifier_start(first) && chars.all(ascii_identifier_continue)
        });
        assert_eq!(actual, expected, "name {name:?}");
    }

    let values = BTreeMap::from([
        ("_".to_string(), "under".to_string()),
        ("A".to_string(), "a".to_string()),
        ("A0".to_string(), "a0".to_string()),
        ("A_B9".to_string(), "token".to_string()),
    ]);
    let vars = InterpolationVars::new(&values);
    let input = "$_/$A.$A0:$A_B9 $9 $é $- $";
    assert_eq!(
        interpolate_string(input, &vars).expect("bare interpolation"),
        "under/a.a0:token $9 $é $- $"
    );

    let referenced = referenced_variables_in_string(input, &values).expect("bare reference scan");
    assert_eq!(
        referenced,
        BTreeSet::from([
            "_".to_string(),
            "A".to_string(),
            "A0".to_string(),
            "A_B9".to_string(),
        ])
    );
}

#[test]
fn interpolate_string_required_colon_question_errors_on_unset_or_empty() {
    let values = BTreeMap::from([
        ("FOO".to_string(), "value".to_string()),
        ("EMPTY".to_string(), String::new()),
        ("INNER".to_string(), "inner".to_string()),
    ]);
    let vars = InterpolationVars::new(&values);

    assert_eq!(
        interpolate_string("${FOO:?bad}", &vars).expect("set variable passes"),
        "value"
    );
    assert_eq!(
        interpolate_string("${EMPTY:?bad}", &vars)
            .expect_err("empty rejected")
            .to_string(),
        "'EMPTY' is required: bad"
    );
    assert!(interpolate_string("${MISSING:?bad}", &vars).is_err());
    assert_eq!(
        interpolate_string("${MISSING:?}", &vars)
            .expect_err("unset rejected")
            .to_string(),
        "'MISSING' is required but not set"
    );
    assert_eq!(
        interpolate_string("${EMPTY:?}", &vars)
            .expect_err("empty rejected")
            .to_string(),
        "'EMPTY' is required but empty"
    );
    assert_eq!(
        interpolate_string("${MISSING:?need ${INNER}}", &vars)
            .expect_err("message is interpolated")
            .to_string(),
        "'MISSING' is required: need inner"
    );
    assert_eq!(
        interpolate_string("${MISSING:?need ${ALSO_MISSING:-fallback-msg}}", &vars)
            .expect_err("message default is interpolated")
            .to_string(),
        "'MISSING' is required: need fallback-msg"
    );
}

#[test]
fn interpolate_string_required_bare_question_allows_empty_but_not_unset() {
    let values = BTreeMap::from([
        ("FOO".to_string(), "value".to_string()),
        ("EMPTY".to_string(), String::new()),
    ]);
    let vars = InterpolationVars::new(&values);

    assert_eq!(
        interpolate_string("${FOO?bad}", &vars).expect("set variable passes"),
        "value"
    );
    assert_eq!(
        interpolate_string("${EMPTY?bad}", &vars).expect("empty passes for bare ?"),
        ""
    );
    assert!(interpolate_string("${MISSING?bad}", &vars).is_err());
    assert_eq!(
        interpolate_string("${MISSING?}", &vars)
            .expect_err("unset rejected")
            .to_string(),
        "'MISSING' is required but not set"
    );
}

#[test]
fn interpolate_string_required_operators_do_not_collide_with_default_operators() {
    let values = BTreeMap::from([("EMPTY".to_string(), String::new())]);
    let vars = InterpolationVars::new(&values);

    assert_eq!(
        interpolate_string("${EMPTY:-?}", &vars).expect("colon-dash default keeps '?'"),
        "?"
    );
    assert_eq!(
        interpolate_string("${MISSING:?-}", &vars)
            .expect_err("colon-question rejected")
            .to_string(),
        "'MISSING' is required: -"
    );
    assert_eq!(
        interpolate_string("${MISSING?-}", &vars)
            .expect_err("bare question rejected")
            .to_string(),
        "'MISSING' is required: -"
    );
}

#[test]
fn contains_interpolation_reference_distinguishes_live_refs_from_escapes() {
    assert!(contains_interpolation_reference("$FOO"));
    assert!(contains_interpolation_reference("prefix ${BAR:-1} suffix"));
    assert!(contains_interpolation_reference("$_UNDERSCORE"));
    assert!(contains_interpolation_reference("$$ESCAPED then $REAL"));
    assert!(contains_interpolation_reference("$$ESCAPED then ${REAL}"));
    assert!(!contains_interpolation_reference("echo $$FOO $${BAR}"));
    assert!(!contains_interpolation_reference("echo $1 $$ $ plain"));
    assert!(!contains_interpolation_reference(""));
}
