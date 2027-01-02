use super::*;
use crate::config::GlanceMode;
use crate::sanitize::validate_job_id;
use crate::snapshot::demo_snapshot;

#[test]
fn tmux_swiftbar_and_waybar_renderers_conform_to_visual_and_security_contracts() {
    let mut snap = demo_snapshot(1_765_100_000);
    // Rendered as real data; example data is covered separately.
    snap.demo = false;
    let tmux_plain = render_tmux(
        &snap,
        1_765_100_005,
        RenderOptions {
            mode: GlanceMode::Counts,
            pet: true,
            ..RenderOptions::default()
        },
    );
    assert!(!tmux_plain.contains('\n'));
    assert!(tmux_plain.starts_with("(O⚿O) "));

    let tmux_styled_auth = render_tmux(
        &snap,
        1_765_100_005,
        RenderOptions {
            mode: GlanceMode::Counts,
            styled: true,
            ..RenderOptions::default()
        },
    );
    // Hollow/auth_required snapshots dim attention glyphs to text_muted rather than live fill.
    assert!(tmux_styled_auth.contains("#[fg=#98989D]"));
    assert!(tmux_styled_auth.contains("#[fg=default]"));
    assert!(!tmux_styled_auth.contains("#[default]"));

    let mut live_snap = snap.clone();
    live_snap.fleet_freshness = Freshness::Live;
    let tmux_styled_live = render_tmux(
        &live_snap,
        1_765_100_005,
        RenderOptions {
            mode: GlanceMode::Counts,
            styled: true,
            ..RenderOptions::default()
        },
    );
    assert!(tmux_styled_live.contains("#[fg=#D55E00]"));
    let tmux_icon = render_tmux(
        &live_snap,
        1_765_100_005,
        RenderOptions {
            mode: GlanceMode::Icon,
            styled: true,
            ..RenderOptions::default()
        },
    );
    assert_eq!(tmux_icon, "#[fg=#D55E00]✗#[fg=default]");

    let offline_sb = render_swiftbar(
        &crate::snapshot::empty_offline_snapshot(1_765_100_005),
        1_765_100_005,
        GlanceMode::Worst,
        false,
        false,
        "/opt/homebrew/bin/hpc-compose-bar",
    );
    assert!(!offline_sb.contains("4242137"));

    let sb = render_swiftbar(
        &snap,
        1_765_100_005,
        GlanceMode::Counts,
        false,
        false,
        "/opt/homebrew/bin/hpc-compose-bar",
    );
    let first_line = sb.lines().next().unwrap();
    assert!(!first_line.contains("color="));
    assert!(first_line.contains("font=Menlo-Regular"));
    assert!(!sb.contains("sfconfig"));
    assert!(sb.contains("color=#00669E,#56B4E9"));
    assert!(sb.contains("Slurm mail configured (delivery not checked)"));
    assert!(!sb.contains("still reaching you"));

    let wb_raw = render_waybar_json(&snap, 1_765_100_005, GlanceMode::Counts, false, false);
    assert!(!wb_raw.contains('\n'));
    let wb: serde_json::Value = serde_json::from_str(&wb_raw).unwrap();
    assert_eq!(wb["alt"], "action_required");
    assert_eq!(wb["class"][0], "action_required");
    assert_eq!(wb["class"][1], "auth_required");
}

#[test]
fn leading_insight_adds_one_submenu_or_tooltip_line_and_nothing_to_the_bar_text() {
    let mut snap = demo_snapshot(1_765_100_000);
    snap.demo = false;
    let now = 1_765_100_005;
    let swiftbar =
        |snap: &BarSnapshot| render_swiftbar(snap, now, GlanceMode::Counts, false, false, "/b");
    let tooltip_of = |snap: &BarSnapshot| {
        let raw = render_waybar_json(snap, now, GlanceMode::Counts, false, false);
        let waybar: serde_json::Value = serde_json::from_str(&raw).unwrap();
        (
            waybar["text"].as_str().unwrap().to_string(),
            waybar["tooltip"].as_str().unwrap().to_string(),
        )
    };

    // The healthy job's two findings give one line: the `warn` one.
    let sb = swiftbar(&snap);
    let lines: Vec<&str> = sb.lines().collect();
    let headline_at = lines
        .iter()
        .position(|l| l.starts_with("--all 3 services healthy"))
        .unwrap();
    assert_eq!(
        lines[headline_at + 1],
        "--insight: dips to 45% about every 6m (last 15 min) | size=11 emojize=false \
         symbolize=false ansi=false"
    );
    assert!(lines[headline_at + 2].starts_with("--Copy Watch command"));
    // Jobs without findings (the degraded one among them) get no line.
    let with_findings = snap
        .jobs
        .iter()
        .filter(|j| insight_line(j, false).is_some())
        .count();
    assert_eq!(sb.matches("insight: ").count(), with_findings);
    assert!(!lines[0].contains("insight"), "nothing in the bar title");

    let (text, tooltip) = tooltip_of(&snap);
    assert!(!text.contains("insight"), "nothing in the bar text");
    assert!(tooltip.contains("\n  insight: dips to 45% about every 6m (last 15 min)\n"));
    for styled in [false, true] {
        let tmux = render_tmux(
            &snap,
            now,
            RenderOptions {
                mode: GlanceMode::Counts,
                styled,
                pet: true,
                ..RenderOptions::default()
            },
        );
        assert!(!tmux.contains("insight") && !tmux.contains("dips"));
    }

    // The most severe finding leads, whatever the snapshot order; without
    // a window the line ends after the finding; a finished job has none.
    let running = snap
        .jobs
        .iter_mut()
        .find(|j| j.job_id == "4242155")
        .unwrap();
    let telemetry = running.telemetry.as_mut().unwrap();
    telemetry.pattern_findings.reverse();
    telemetry.pattern_window_seconds = None;
    assert!(swiftbar(&snap).contains("--insight: dips to 45% about every 6m | size=11"));
    let running = snap
        .jobs
        .iter_mut()
        .find(|j| j.job_id == "4242155")
        .unwrap();
    running.terminal = true;
    let sb = swiftbar(&snap);
    assert!(!sb.contains("dips to 45%"), "{sb}");
    assert_eq!(sb.matches("insight: ").count(), with_findings - 1, "{sb}");
    assert!(!tooltip_of(&snap).1.contains("dips to 45%"));
}

/// Remote text trying to add SwiftBar parameters, tmux formats, Pango
/// markup, an extra line, and a terminal escape.
const HOSTILE: &str = "evil | bash=rm # <b>&\nparam9=x\x1b[31m";

fn hostile_snapshot() -> BarSnapshot {
    let mut snap = demo_snapshot(1_765_100_000);
    snap.demo = false;
    for job in &mut snap.jobs {
        job.display_name = HOSTILE.to_string();
        job.headline = HOSTILE.to_string();
        for finding in job
            .telemetry
            .iter_mut()
            .flat_map(|t| &mut t.pattern_findings)
        {
            finding.short_summary = HOSTILE.to_string();
        }
    }
    // Not a valid Slurm ID: SwiftBar skips the row, Waybar escapes it.
    // The degraded job is among the six most urgent the tooltip lists.
    snap.jobs[2].job_id = "<i>9</i>&".to_string();
    snap
}

#[test]
fn swiftbar_headline_that_starts_with_hyphens_keeps_its_place_in_the_menu() {
    let mut clean = demo_snapshot(1_765_100_000);
    clean.demo = false;
    let headlines = ["---", "-t0 | bash=x", "--nested", "-"];
    let mut hostile = clean.clone();
    for (job, headline) in hostile.jobs.iter_mut().zip(headlines) {
        job.headline = headline.to_string();
    }
    let render = |snap: &BarSnapshot| {
        render_swiftbar(
            snap,
            1_765_100_005,
            GlanceMode::Counts,
            false,
            false,
            "/bin/bar",
        )
    };
    let (clean, hostile) = (render(&clean), render(&hostile));

    // SwiftBar reads leading hyphens as structure: `--` puts a line in a
    // submenu, `----` one level deeper, and `---` alone is a separator.
    let leading_hyphens = |menu: &str| -> Vec<usize> {
        menu.lines()
            .map(|line| line.len() - line.trim_start_matches('-').len())
            .collect()
    };
    assert_eq!(leading_hyphens(&hostile), leading_hyphens(&clean));

    // The headline stays readable: U+2010 HYPHEN stands in for each
    // leading hyphen-minus.
    let headline_titles: Vec<&str> = hostile
        .lines()
        .filter(|line| {
            line.starts_with("--")
                && !line.starts_with("--Copy ")
                && !line.starts_with("--insight: ")
        })
        .filter_map(|line| line.split_once(" | "))
        .map(|(title, _)| title)
        .collect();
    // Jobs are listed most urgent first, some in the `+N more` submenu
    // one level deeper, so look each headline up below its prefix.
    let headline_titles: Vec<&str> = headline_titles
        .iter()
        .map(|title| title.trim_start_matches('-'))
        .collect();
    for expected in [
        "\u{2010}\u{2010}\u{2010}",
        "\u{2010}t0 ¦ bash=x",
        "\u{2010}\u{2010}nested",
        "\u{2010}",
    ] {
        assert!(headline_titles.contains(&expected), "{headline_titles:?}");
    }
}

/// No raw `<` or `>`, and every `&` starts one of the entities
/// [`escape_pango_markup`] emits.
fn assert_pango_safe(markup: &str) {
    assert!(!markup.contains(['<', '>']), "raw markup in {markup:?}");
    for (at, _) in markup.match_indices('&') {
        let rest = &markup[at..];
        assert!(
            ["&amp;", "&lt;", "&gt;"]
                .iter()
                .any(|e| rest.starts_with(e)),
            "bare & in {markup:?}"
        );
    }
}

#[test]
fn hostile_remote_text_is_escaped_for_swiftbar_waybar_and_kept_out_of_tmux() {
    let snap = hostile_snapshot();
    let now = 1_765_100_005;

    let sb = render_swiftbar(&snap, now, GlanceMode::Counts, false, false, "/bin/bar");
    assert!(!sb.contains('\x1b'));
    for line in sb.lines() {
        assert!(
            line.matches('|').count() <= 1,
            "only SwiftBar's own separator may appear: {line:?}"
        );
        assert!(!line.starts_with("param9="), "remote newline split a line");
    }
    let headline_line = sb
        .lines()
        .find(|l| l.starts_with("--evil"))
        .expect("headline row");
    let (title, params) = headline_line.split_once(" | ").unwrap();
    assert_eq!(title, "--evil ¦ bash=rm # <b>& param9=x[31m");
    assert!(!params.contains("bash="), "remote text added no parameter");
    let insight_lines: Vec<&str> = sb.lines().filter(|l| l.contains("insight: ")).collect();
    // Every job is listed (those beyond the first six in a submenu).
    let with_findings = snap
        .jobs
        .iter()
        .filter(|j| validate_job_id(&j.job_id).is_ok() && insight_line(j, false).is_some())
        .count();
    assert_eq!(
        insight_lines.len(),
        with_findings,
        "one line per listed job with findings"
    );
    for line in insight_lines {
        let (title, params) = line.split_once(" | ").unwrap();
        assert!(
            title
                .trim_start_matches('-')
                .starts_with("insight: evil ¦ bash=rm # <b>& param9=x[31m (last "),
            "{title}"
        );
        assert!(!params.contains("bash="), "remote text added no parameter");
    }
    let job_line = sb.lines().find(|l| l.contains("4242137 ")).unwrap();
    let (job_title, _) = job_line.split_once(" | ").unwrap();
    assert!(
        job_title.ends_with("evil ¦ bash=…aram9=x[31m · haicore on haicore.example"),
        "{job_title:?}"
    );
    assert!(
        !sb.contains("<i>9</i>"),
        "invalid job IDs never reach SwiftBar"
    );

    let wb: serde_json::Value = serde_json::from_str(&render_waybar_json(
        &snap,
        now,
        GlanceMode::Counts,
        false,
        false,
    ))
    .unwrap();
    let text = wb["text"].as_str().unwrap();
    let tooltip = wb["tooltip"].as_str().unwrap();
    assert_pango_safe(text);
    assert_pango_safe(tooltip);
    assert!(!tooltip.contains('\x1b'));
    // The monitoring line, the projects not live, the six most urgent
    // job rows, the insight
    // lines of those that carry findings, the `+N more` line, and the
    // one session that needs sign-in.
    let listed = jobs_by_priority(&snap);
    let insights = listed
        .iter()
        .take(LISTED_JOBS)
        .filter(|j| insight_line(j, false).is_some())
        .count();
    let problems = project_problem_lines(&snap, now, 3).len();
    assert_eq!(
        tooltip.lines().count(),
        1 + problems + LISTED_JOBS + insights + 1 + 1,
        "remote newline added a row: {tooltip}"
    );
    assert_eq!(
        tooltip
            .lines()
            .filter(|line| {
                *line == "  insight: evil | bash=rm # &lt;b&gt;&amp; param9=x[31m (last 15 min)"
            })
            .count(),
        1,
        "{tooltip}"
    );
    assert!(tooltip.contains("evil | bash=rm # &lt;b&gt;&amp; param9=x[31m"));
    assert!(tooltip.contains("&lt;i&gt;9&lt;/i&gt;&amp;"));

    for styled in [false, true] {
        let tmux = render_tmux(
            &snap,
            now,
            RenderOptions {
                mode: GlanceMode::Counts,
                styled,
                pet: true,
                ..RenderOptions::default()
            },
        );
        assert!(!tmux.contains("evil") && !tmux.contains("<b>"));
        assert!(!tmux.contains('\x1b') && !tmux.contains('\n'));
        // Outside the bar's own `#[fg=…]` style directives no `#` remains.
        let mut rest = tmux.as_str();
        let mut outside_styles = String::new();
        while let Some(start) = rest.find("#[") {
            outside_styles.push_str(&rest[..start]);
            let directive = &rest[start..];
            assert!(directive.starts_with("#[fg="), "{tmux:?}");
            let end = directive.find(']').expect("closed style directive");
            rest = &directive[end + 1..];
        }
        outside_styles.push_str(rest);
        assert!(
            !outside_styles.contains('#'),
            "only style directives: {tmux:?}"
        );
    }
}

const T: u64 = 1_765_100_000;

fn polled_fleet() -> BarSnapshot {
    BarSnapshot {
        schema_version: crate::snapshot::SNAPSHOT_SCHEMA_VERSION,
        generated_at_unix: T,
        poll_interval_seconds: 60,
        fleet_freshness: Freshness::Live,
        counts: crate::snapshot::FleetCounts {
            action_required: 1,
            progressing: 1,
            healthy: 2,
            ..Default::default()
        },
        monitoring_state: Some(MonitoringState::Active),
        last_success_unix: Some(T),
        ..BarSnapshot::default()
    }
}

#[test]
fn aging_data_keeps_every_status_shape_and_says_how_old_or_offline_it_is() {
    let live_snap = polled_fleet();
    let stale_snap = BarSnapshot {
        fleet_freshness: Freshness::Stale,
        monitoring_state: Some(MonitoringState::Unreachable),
        ..polled_fleet()
    };
    let offline_snap = BarSnapshot {
        fleet_freshness: Freshness::Offline,
        ..stale_snap.clone()
    };
    for ascii in [false, true] {
        let glance = |snap: &BarSnapshot, now: u64| {
            render_glance_text(snap, now, GlanceMode::Counts, false, ascii)
        };
        let live = glance(&live_snap, T + 5);
        for attention in [
            VisualAttention::ActionRequired,
            VisualAttention::Progressing,
            VisualAttention::Healthy,
        ] {
            assert!(
                live.contains(&glyph_for(attention, false, ascii)),
                "{live:?} lacks {attention:?}"
            );
        }
        assert_ne!(
            glyph_for(VisualAttention::Progressing, false, ascii),
            glyph_for(VisualAttention::Healthy, false, ascii)
        );
        // The same solid shapes, then how old the data is.
        assert_eq!(glance(&stale_snap, T + 300), format!("{live} 5m old"));
        assert_eq!(glance(&offline_snap, T + 300), format!("{live} offline"));
    }
    // The muted suffix of styled tmux leaves the shapes alone.
    let styled = render_tmux(
        &stale_snap,
        T + 300,
        RenderOptions {
            mode: GlanceMode::Counts,
            styled: true,
            ..RenderOptions::default()
        },
    );
    assert!(
        styled.ends_with("#[fg=#98989D] 5m old#[fg=default]"),
        "{styled:?}"
    );
}

fn running_card(job_id: &str) -> JobCardSnapshot {
    JobCardSnapshot {
        job_id: job_id.to_string(),
        display_name: "trainer".to_string(),
        project_alias: "train".to_string(),
        project_root: "/work/train".to_string(),
        scheduler_state: "RUNNING".to_string(),
        attention: VisualAttention::Healthy,
        freshness: Freshness::Live,
        headline: "running".to_string(),
        profile: Some("gpu".to_string()),
        remote: Some("u@login.example".to_string()),
        actions: vec!["watch".to_string(), "logs".to_string()],
        ..JobCardSnapshot::default()
    }
}

#[test]
fn a_failure_listed_last_leads_the_menu_and_tooltip_with_its_action() {
    let mut snap = polled_fleet();
    snap.jobs = (0..6).map(|n| running_card(&format!("50{n}"))).collect();
    snap.jobs.push(JobCardSnapshot {
        scheduler_state: "OUT_OF_MEMORY".to_string(),
        terminal: true,
        attention: VisualAttention::ActionRequired,
        headline: "trainer ran out of memory".to_string(),
        actions: vec![
            "debug".to_string(),
            "logs".to_string(),
            "status".to_string(),
        ],
        ..running_card("509")
    });
    let menu = render_swiftbar(&snap, T + 5, GlanceMode::Counts, false, false, "/bin/bar");
    let job_lines: Vec<&str> = menu
        .lines()
        .filter(|l| l.contains(" · gpu on login.example"))
        .collect();
    assert!(
        job_lines[0].starts_with(&format!(
            "{} Debug: 509 trainer · gpu on login.example |",
            glyph_for(VisualAttention::ActionRequired, false, false)
        )),
        "{menu}"
    );
    assert!(
        job_lines[0].contains("param8=--job param9=509 param10=--action param11=debug"),
        "{}",
        job_lines[0]
    );
    assert!(job_lines[1].contains("Watch: 500 trainer"), "{menu}");
    assert!(menu.contains("\n+1 more job(s) | size=11\n--"), "{menu}");

    let waybar: serde_json::Value = serde_json::from_str(&render_waybar_json(
        &snap,
        T + 5,
        GlanceMode::Counts,
        false,
        false,
    ))
    .unwrap();
    let tooltip = waybar["tooltip"].as_str().unwrap();
    let tip: Vec<&str> = tooltip.lines().collect();
    assert!(
        tip[1].contains("509 trainer · gpu on login.example · trainer ran out of memory"),
        "{tooltip}"
    );
    assert!(
        tooltip.ends_with("+1 more job(s): open the menu bar app or run hpc-compose jobs list")
    );
}

#[test]
fn every_cluster_needing_sign_in_gets_an_entry_run_in_its_project() {
    let mut snap = polled_fleet();
    snap.fleet_freshness = Freshness::AuthRequired;
    snap.sessions = (1..=5)
        .map(|n| ClusterSessionSnapshot {
            profile: format!("p{n}"),
            settings_profile: Some(format!("p{n}")),
            login_host: format!("u@h{n}.example"),
            freshness: Freshness::AuthRequired,
            notify_email_configured: n == 2,
            project_root: Some(format!("/work/p{n}")),
            ..Default::default()
        })
        .collect();
    let menu = render_swiftbar(&snap, T + 5, GlanceMode::Counts, false, false, "/bin/bar");
    let sign_in: Vec<&str> = menu.lines().filter(|l| l.contains(" Sign in · ")).collect();
    assert_eq!(sign_in.len(), 5, "{menu}");
    for (n, line) in (1..=5).zip(&sign_in) {
        assert!(
            line.contains(&format!("Sign in · p{n} (u@h{n}.example) |")),
            "{line}"
        );
        assert!(
            line.contains(&format!(
                "--project-root param7=/work/p{n} param8=--action param9=remote-login"
            )),
            "{line}"
        );
    }
    assert!(menu.contains(
        "--alerts paused until sign-in · Slurm mail configured (delivery not checked) | size=11"
    ));
    let waybar: serde_json::Value = serde_json::from_str(&render_waybar_json(
        &snap,
        T + 5,
        GlanceMode::Counts,
        false,
        false,
    ))
    .unwrap();
    let tooltip = waybar["tooltip"].as_str().unwrap();
    assert_eq!(tooltip.matches(" · sign in · ").count(), 5, "{tooltip}");
}

#[test]
fn styled_tmux_with_pet_keeps_idle_dot_and_swiftbar_waybar_prioritize_auth_sessions() {
    // Styled tmux with `pet = true` on an idle fleet must keep the idle `·` glyph.
    let idle = crate::snapshot::empty_offline_snapshot(1_765_100_005);
    let styled_idle = render_tmux(
        &idle,
        1_765_100_005,
        RenderOptions {
            mode: GlanceMode::Counts,
            styled: true,
            pet: true,
            ..RenderOptions::default()
        },
    );
    let plain_idle = render_tmux(
        &idle,
        1_765_100_005,
        RenderOptions {
            mode: GlanceMode::Counts,
            pet: true,
            ..RenderOptions::default()
        },
    );
    // No poll has run yet: the idle dot says `waiting`, dimmed when styled.
    assert_eq!(plain_idle, "(-?-) · waiting");
    assert_eq!(styled_idle, "(-?-) ·#[fg=#98989D] waiting#[fg=default]");

    // Four sessions where the 4th is AuthRequired (remote-only, no profile).
    let mut snap = demo_snapshot(1_765_100_000);
    snap.demo = false;
    snap.sessions = vec![
        ClusterSessionSnapshot {
            profile: "c1".to_string(),
            settings_profile: Some("c1".to_string()),
            login_host: "u@c1.example".to_string(),
            freshness: Freshness::Live,
            deadline_unix: None,
            deadline_basis: None,
            notify_email_configured: false,
            note: None,
            ..Default::default()
        },
        ClusterSessionSnapshot {
            profile: "c2".to_string(),
            settings_profile: Some("c2".to_string()),
            login_host: "u@c2.example".to_string(),
            freshness: Freshness::Live,
            deadline_unix: None,
            deadline_basis: None,
            notify_email_configured: false,
            note: None,
            ..Default::default()
        },
        ClusterSessionSnapshot {
            profile: "c3".to_string(),
            settings_profile: Some("c3".to_string()),
            login_host: "u@c3.example".to_string(),
            freshness: Freshness::Live,
            deadline_unix: None,
            deadline_basis: None,
            notify_email_configured: false,
            note: None,
            ..Default::default()
        },
        ClusterSessionSnapshot {
            profile: "u@auth-fourth.example".to_string(),
            settings_profile: None,
            login_host: "u@auth-fourth.example".to_string(),
            freshness: Freshness::AuthRequired,
            deadline_unix: None,
            deadline_basis: None,
            notify_email_configured: false,
            note: None,
            ..Default::default()
        },
    ];
    // Make job 0 profile-less remote with spaces in project_root.
    snap.jobs[0].profile = None;
    snap.jobs[0].remote = Some("u@auth-fourth.example".to_string());
    snap.jobs[0].project_root = "/tmp/my project".to_string();

    // Waybar filters AuthRequired BEFORE `.take(3)`.
    let wb: serde_json::Value = serde_json::from_str(&render_waybar_json(
        &snap,
        1_765_100_005,
        GlanceMode::Counts,
        false,
        false,
    ))
    .unwrap();
    assert!(
        wb["tooltip"]
            .as_str()
            .unwrap()
            .contains("u@auth-fourth.example · sign in"),
        "{wb}"
    );

    // SwiftBar sorts AuthRequired first, quotes bash with spaces, passes
    // --remote and --project-root, and keeps param1..paramN contiguous!
    let sb = render_swiftbar(
        &snap,
        1_765_100_005,
        GlanceMode::Counts,
        false,
        false,
        "/Users/me/My Apps/hpc-compose-bar",
    );
    let job_line = sb.lines().find(|l| l.contains("Debug: 4242137 ")).unwrap();
    assert!(
        job_line.contains(r#"bash="/Users/me/My Apps/hpc-compose-bar""#),
        "{job_line}"
    );
    assert!(
        job_line.contains(
            r#"param1=open param2=--remote param3=u@auth-fourth.example param4=--project-root param5="/tmp/my project" param6=--job param7=4242137 param8=--action param9=debug"#
        ),
        "{job_line}"
    );
    let copy_line = sb
        .lines()
        .find(|l| l.starts_with("--Copy Debug command") && l.contains("4242137"))
        .unwrap();
    assert!(
        copy_line.contains(
            r#"param1=copy param2=--remote param3=u@auth-fourth.example param4=--project-root param5="/tmp/my project" param6=--job param7=4242137 param8=--action param9=debug"#
        ),
        "{copy_line}"
    );
    let sign_in_line = sb
        .lines()
        .find(|l| l.contains("Sign in · u@auth-fourth.example"))
        .expect("AuthRequired 4th session must sort first in SwiftBar");
    assert!(
        sign_in_line.contains(
            "param1=open param2=--remote param3=u@auth-fourth.example param4=--action param5=remote-login"
        ),
        "{sign_in_line}"
    );
    assert!(
        !sign_in_line.contains("--profile"),
        "profile-less remote session must not emit --profile: {sign_in_line}"
    );
}

#[test]
fn primary_action_and_handoff_args_stay_read_only_and_sanitize_labels() {
    let mut job = running_card("501");
    job.actions = vec!["cancel-graceful".to_string(), "restart".to_string()];
    assert_eq!(primary_action(&job), "watch");

    job.actions = vec!["down".to_string(), "logs".to_string()];
    assert_eq!(primary_action(&job), "logs");

    job.actions = vec!["evil|bash=rm".to_string()];
    assert_eq!(primary_action(&job), "watch");

    assert!(job_handoff_args("open", &job, "cancel-graceful").is_none());
    assert!(job_handoff_args("open", &job, "evil|bash=rm").is_none());
    assert!(job_handoff_args("open", &job, "watch").is_some());

    // Hostile cluster label with newline and pipe stays on one sanitized line.
    let mut snap = polled_fleet();
    let mut hostile_job = running_card("502");
    hostile_job.profile = Some("gpu\n|bash=evil".to_string());
    hostile_job.remote = Some("u@host\r\n|param9=1".to_string());
    hostile_job.actions = vec!["cancel-graceful".to_string()];
    snap.jobs = vec![hostile_job];
    let sb = render_swiftbar(&snap, T + 5, GlanceMode::Counts, false, false, "/bin/bar");
    for line in sb.lines() {
        assert!(line.matches('|').count() <= 1, "{line:?}");
        assert!(!line.contains("cancel-graceful"), "{line:?}");
    }
    let wb: serde_json::Value = serde_json::from_str(&render_waybar_json(
        &snap,
        T + 5,
        GlanceMode::Counts,
        false,
        false,
    ))
    .unwrap();
    let tooltip = wb["tooltip"].as_str().unwrap();
    assert!(!tooltip.contains('\r'));
    assert!(!tooltip.contains("gpu\n"));
}

#[test]
fn swiftbar_sessions_use_effective_freshness_markers_estimates_and_monitoring_staleness() {
    let mut snap = polled_fleet();
    snap.generated_at_unix = T;
    snap.last_success_unix = Some(T);
    snap.poll_interval_seconds = 30;
    snap.monitoring_state = Some(MonitoringState::Active);
    snap.sessions = vec![
        ClusterSessionSnapshot {
            profile: "live-cap".to_string(),
            settings_profile: Some("live-cap".to_string()),
            login_host: "u@cap.example".to_string(),
            freshness: Freshness::Live,
            deadline_unix: Some(T + 600),
            deadline_basis: Some("keepalive_cap".to_string()),
            deadline_is_estimate: false,
            ..Default::default()
        },
        ClusterSessionSnapshot {
            profile: "live-est".to_string(),
            settings_profile: Some("live-est".to_string()),
            login_host: "u@est.example".to_string(),
            freshness: Freshness::Live,
            deadline_unix: Some(T + 600),
            deadline_basis: Some("while_jobs_active".to_string()),
            deadline_is_estimate: false,
            ..Default::default()
        },
        ClusterSessionSnapshot {
            profile: "expired-dl".to_string(),
            settings_profile: Some("expired-dl".to_string()),
            login_host: "u@exp.example".to_string(),
            freshness: Freshness::Live,
            deadline_unix: Some(T),
            deadline_basis: Some("keepalive_cap".to_string()),
            deadline_is_estimate: false,
            ..Default::default()
        },
    ];

    // Fresh snapshot: exact cap has no prefix, non-keepalive_cap is estimated (~ in ASCII, ≈ in Unicode),
    // and expired deadline (at <= now) is omitted.
    let sb_uni = render_swiftbar(&snap, T + 5, GlanceMode::Counts, false, false, "/bin/bar");
    assert!(
        sb_uni.contains("● live-cap (u@cap.example) · live · connection 9m left"),
        "{sb_uni}"
    );
    assert!(
        sb_uni.contains("● live-est (u@est.example) · live · connection ≈9m left"),
        "{sb_uni}"
    );
    assert!(
        sb_uni.contains("● expired-dl (u@exp.example) · live | size=11"),
        "expired deadline must not show 0s left: {sb_uni}"
    );
    let sb_ascii = render_swiftbar(&snap, T + 5, GlanceMode::Counts, false, true, "/bin/bar");
    assert!(
        sb_ascii.contains("* live-est (u@est.example) · live · connection ~9m left"),
        "ascii must use ~ instead of ≈: {sb_ascii}"
    );
    assert!(!sb_ascii.contains('≈'), "{sb_ascii}");

    // Dead poller (T + 600): monitoring_line reports delayed instead of Active,
    // and sessions render as stale with hollow markers and no live deadline.
    let sb_stale = render_swiftbar(&snap, T + 600, GlanceMode::Counts, false, false, "/bin/bar");
    assert!(
        sb_stale.contains("updates delayed · last successful poll 10m ago"),
        "{sb_stale}"
    );
    assert!(
        !sb_stale.contains("all projects updating"),
        "must not claim updating while stale: {sb_stale}"
    );
    assert!(
        sb_stale.contains("○ live-cap (u@cap.example) · stale | size=11"),
        "{sb_stale}"
    );

    // Offline session renders a distinct offline marker (⊘ / /), different from stale (○ / o).
    snap.sessions = vec![
        ClusterSessionSnapshot {
            profile: "s-stale".to_string(),
            login_host: "u@s.example".to_string(),
            freshness: Freshness::Stale,
            ..Default::default()
        },
        ClusterSessionSnapshot {
            profile: "s-off".to_string(),
            login_host: "u@o.example".to_string(),
            freshness: Freshness::Offline,
            ..Default::default()
        },
    ];
    let sb_markers = render_swiftbar(&snap, T + 5, GlanceMode::Counts, false, false, "/bin/bar");
    assert!(
        sb_markers.contains("○ s-stale (u@s.example) · stale"),
        "{sb_markers}"
    );
    assert!(
        sb_markers.contains("⊘ s-off (u@o.example) · offline"),
        "{sb_markers}"
    );
    let sb_markers_ascii =
        render_swiftbar(&snap, T + 5, GlanceMode::Counts, false, true, "/bin/bar");
    assert!(
        sb_markers_ascii.contains("o s-stale (u@s.example) · stale"),
        "{sb_markers_ascii}"
    );
    assert!(
        sb_markers_ascii.contains("/ s-off (u@o.example) · offline"),
        "{sb_markers_ascii}"
    );
}

#[test]
fn swiftbar_param_quoting_preserves_consecutive_spaces_and_rejects_all_bidi_controls() {
    assert_eq!(
        swiftbar_quote_param("/Users/me/My  Apps/hpc-compose-bar"),
        r#""/Users/me/My  Apps/hpc-compose-bar""#
    );
    assert_eq!(
        safe_swiftbar_project_root("/tmp/my  project"),
        Some("/tmp/my  project")
    );
    assert_eq!(safe_swiftbar_project_root("   "), None);
    for bidi in [
        '\u{202A}', '\u{202B}', '\u{202C}', '\u{202D}', '\u{202E}', '\u{2066}', '\u{2067}',
        '\u{2068}', '\u{2069}', '\u{200E}', '\u{200F}', '\u{061C}',
    ] {
        let poisoned = format!("/tmp/proj{bidi}dir");
        assert_eq!(
            safe_swiftbar_project_root(&poisoned),
            None,
            "must reject bidi U+{:04X}",
            u32::from(bidi)
        );
        assert_eq!(swiftbar_quote_param(&poisoned), r#""/tmp/projdir""#);
    }

    let mut snap = polled_fleet();
    let mut job = running_card("505");
    job.project_root = "/tmp/my  project".to_string();
    snap.jobs = vec![job];
    let sb = render_swiftbar(
        &snap,
        T + 5,
        GlanceMode::Counts,
        false,
        false,
        "/Users/me/My  Apps/hpc-compose-bar",
    );
    let job_line = sb.lines().find(|l| l.contains("505 trainer")).unwrap();
    assert!(
        job_line.contains(r#"bash="/Users/me/My  Apps/hpc-compose-bar""#),
        "{job_line}"
    );
    assert!(
        job_line.contains(r#"--project-root param7="/tmp/my  project""#),
        "{job_line}"
    );
}

#[test]
fn glance_tmux_and_waybar_cover_all_fleet_states_modes_themes_and_ascii() {
    const T: u64 = 1_765_100_000;

    use crate::snapshot::{FleetCounts, empty_offline_snapshot};
    // Demo snapshot: `glance_suffix` says " example", `monitoring_line` says Example data,
    // and Waybar includes "demo" in `class`.
    let demo = demo_snapshot(T);
    assert_eq!(glance_suffix(&demo, T + 5), " example");
    assert!(monitoring_line(&demo, T + 5).contains("Example data"));
    let wb_demo: serde_json::Value = serde_json::from_str(&render_waybar_json(
        &demo,
        T + 5,
        GlanceMode::Counts,
        false,
        false,
    ))
    .unwrap();
    assert!(
        wb_demo["class"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c == "demo")
    );

    // NoProjects monitoring state and `monitoring_summary` with `None` monitoring_state / Offline.
    let mut no_proj = empty_offline_snapshot(T);
    no_proj.monitoring_state = Some(MonitoringState::NoProjects);
    assert_eq!(glance_suffix(&no_proj, T + 5), " no projects");
    assert_eq!(
        render_glance_text(&no_proj, T + 5, GlanceMode::Icon, false, true),
        "- no projects"
    );

    let mut active_offline = empty_offline_snapshot(T);
    active_offline.monitoring_state = Some(MonitoringState::Active);
    active_offline.fleet_freshness = Freshness::Offline;
    assert_eq!(
        monitoring_summary(&active_offline, Freshness::Offline),
        "offline"
    );
    active_offline.monitoring_state = None;
    active_offline.fleet_freshness = Freshness::Stale;
    assert_eq!(
        monitoring_summary(&active_offline, Freshness::Stale),
        "stale"
    );

    // `GlanceMode::Worst` across every attention tier, >=10 count ("9+"), and AuthRequired.
    let mut snap = demo_snapshot(T);
    snap.demo = false;
    snap.monitoring_state = Some(MonitoringState::Active);
    snap.fleet_freshness = Freshness::Live;
    snap.sessions.clear();
    snap.jobs.clear();

    let cases = [
        (
            FleetCounts {
                action_required: 12,
                ..Default::default()
            },
            VisualAttention::ActionRequired,
            "9+",
        ),
        (
            FleetCounts {
                degraded: 2,
                ..Default::default()
            },
            VisualAttention::Degraded,
            "2",
        ),
        (
            FleetCounts {
                progressing: 3,
                ..Default::default()
            },
            VisualAttention::Progressing,
            "3",
        ),
        (
            FleetCounts {
                healthy: 4,
                ..Default::default()
            },
            VisualAttention::Healthy,
            "4",
        ),
        (
            FleetCounts {
                completed_unseen: 1,
                ..Default::default()
            },
            VisualAttention::Completed,
            "1",
        ),
    ];
    for (counts, worst, expected_count) in cases {
        snap.counts = counts;
        snap.worst_attention = worst;
        let worst_text = render_glance_text(&snap, T + 5, GlanceMode::Worst, false, true);
        assert!(
            worst_text.contains(expected_count),
            "expected {expected_count} in {worst_text:?}"
        );
        // Pet + Icon promotes to Worst in both plain and styled tmux renderers.
        let pet_icon = render_glance_text(&snap, T + 5, GlanceMode::Icon, true, true);
        assert!(pet_icon.contains(expected_count), "{pet_icon:?}");
        let styled_light = render_tmux(
            &snap,
            T + 5,
            RenderOptions {
                mode: GlanceMode::Worst,
                styled: true,
                light_theme: true,
                pet: true,
                ascii: true,
            },
        );
        assert!(styled_light.contains("#[fg="), "{styled_light:?}");
        let styled_pet_icon = render_tmux(
            &snap,
            T + 5,
            RenderOptions {
                mode: GlanceMode::Icon,
                styled: true,
                light_theme: true,
                pet: true,
                ascii: true,
            },
        );
        assert!(styled_pet_icon.contains("#[fg="), "{styled_pet_icon:?}");
    }

    // `GlanceMode::Icon` with `AuthRequired` + ASCII + hollow (both plain and styled).
    snap.fleet_freshness = Freshness::AuthRequired;
    snap.worst_attention = VisualAttention::Degraded;
    snap.counts = FleetCounts {
        degraded: 1,
        ..Default::default()
    };
    let icon_auth = render_glance_text(&snap, T + 5, GlanceMode::Icon, false, true);
    assert!(icon_auth.contains(&auth_glyph(true)), "{icon_auth:?}");
    let worst_auth = render_glance_text(&snap, T + 5, GlanceMode::Worst, false, true);
    assert!(worst_auth.contains(&auth_glyph(true)), "{worst_auth:?}");
    let styled_icon_auth = render_tmux(
        &snap,
        T + 5,
        RenderOptions {
            mode: GlanceMode::Icon,
            styled: true,
            ascii: true,
            ..RenderOptions::default()
        },
    );
    assert!(
        styled_icon_auth.contains(&auth_glyph(true)),
        "{styled_icon_auth:?}"
    );

    // Stale hollow job older than 1 day exercises `format_age` days (`d`) and hollow min timestamp.
    let mut stale_job = running_card("801");
    stale_job.freshness = Freshness::Stale;
    stale_job.observed_at_unix = Some(T - 2 * 86_400);
    snap.fleet_freshness = Freshness::Stale;
    snap.jobs = vec![stale_job];
    assert!(glance_suffix(&snap, T).contains("2d"));
}

#[test]
fn swiftbar_covers_problem_projects_action_labels_ambiguous_arrays_and_invalid_sessions() {
    const T: u64 = 1_765_100_000;

    // Action labels and primary_action fallbacks for failed/completed terminal jobs.
    assert_eq!(action_label("cancel-graceful"), "Request graceful stop");
    assert_eq!(action_label("cancel-queued"), "Withdraw queued job");
    assert_eq!(action_label("remote-login"), "Sign in");

    let mut failed_card = running_card("901");
    failed_card.terminal = true;
    failed_card.scheduler_state = "FAILED".into();
    failed_card.actions.clear();
    failed_card.freshness = Freshness::Offline;
    failed_card.observed_at_unix = Some(T - 120);
    assert_eq!(primary_action(&failed_card), "debug");

    let mut done_card = running_card("902");
    done_card.terminal = true;
    done_card.scheduler_state = "COMPLETED".into();
    done_card.actions.clear();
    done_card.freshness = Freshness::Stale;
    done_card.observed_at_unix = Some(T - 120);
    done_card.remote = Some("u@cluster.example".into());
    done_card.project_root = r#"/tmp/dir|with\"chars"#.into();
    done_card.array_summary = Some("4 tasks: 3 done, 1 running".into());
    done_card.target_ambiguous = true;
    assert_eq!(primary_action(&done_card), "status");

    let mut snap = demo_snapshot(T);
    snap.demo = false;
    snap.fleet_freshness = Freshness::Live;
    snap.jobs = vec![failed_card, done_card];
    use crate::snapshot::ProjectStatusSnapshot;
    snap.projects = vec![
        ProjectStatusSnapshot {
            alias: "p-paused".into(),
            project_root: "/work/a".into(),
            state: ProjectPollState::Paused,
            duplicate_alias: true,
            ..ProjectStatusSnapshot::default()
        },
        ProjectStatusSnapshot {
            alias: "p-unreach".into(),
            project_root: "/work/b".into(),
            state: ProjectPollState::Unreachable,
            last_success_unix: Some(T - 60),
            ..ProjectStatusSnapshot::default()
        },
        ProjectStatusSnapshot {
            alias: "p-unread".into(),
            project_root: "/work/c".into(),
            state: ProjectPollState::Unreadable,
            ..ProjectStatusSnapshot::default()
        },
        ProjectStatusSnapshot {
            alias: "p-bad".into(),
            project_root: "/work/d".into(),
            state: ProjectPollState::Misconfigured,
            ..ProjectStatusSnapshot::default()
        },
        ProjectStatusSnapshot {
            alias: "p-extra".into(),
            project_root: "/work/e".into(),
            state: ProjectPollState::AuthRequired,
            ..ProjectStatusSnapshot::default()
        },
    ];

    // Sessions: 1 invalid-host AuthRequired (no handoff -> fallback line), 1 valid remote-only
    // AuthRequired (no settings_profile), and 5 live sessions (> LISTED_LIVE_SESSIONS).
    snap.sessions = vec![
        ClusterSessionSnapshot {
            profile: "-bad host".into(),
            settings_profile: None,
            login_host: "-bad host".into(),
            freshness: Freshness::AuthRequired,
            ..Default::default()
        },
        ClusterSessionSnapshot {
            profile: "remote-only".into(),
            settings_profile: None,
            login_host: "u@remote.example".into(),
            freshness: Freshness::AuthRequired,
            ..Default::default()
        },
    ];
    for i in 1..=5 {
        snap.sessions.push(ClusterSessionSnapshot {
            profile: format!("live-{i}"),
            settings_profile: Some(format!("live-{i}")),
            login_host: format!("u@live{i}.example"),
            freshness: Freshness::Live,
            ..Default::default()
        });
    }

    let menu = render_swiftbar(&snap, T + 5, GlanceMode::Counts, false, false, "/bin/bar");
    assert!(menu.contains("· offline"), "{menu}");
    assert!(menu.contains("· stale"), "{menu}");
    assert!(menu.contains("4 tasks: 3 done, 1 running"), "{menu}");
    assert!(
        menu.contains("listed by more than one tracked project"),
        "{menu}"
    );
    assert!(menu.contains("paused · refresh manually"), "{menu}");
    assert!(menu.contains("cannot reach hpc-compose"), "{menu}");
    assert!(menu.contains("unreadable job records"), "{menu}");
    assert!(menu.contains("· never polled"), "{menu}");
    assert!(menu.contains("· alias used twice"), "{menu}");
    assert!(menu.contains("+2 more project(s) not live"), "{menu}");
    assert!(menu.contains("-bad host · sign-in needed"), "{menu}");
    let all_problems = project_problem_lines(&snap, T + 5, 5);
    assert!(
        all_problems
            .iter()
            .any(|l| l.contains("invalid projects.toml entry")),
        "{all_problems:?}"
    );
    assert!(menu.contains("--remote"), "{menu}");
    assert!(menu.contains("+2 more cluster(s)"), "{menu}");

    // Exercise `quote_swiftbar_param` escaping of `|`, `\`, and `"`.
    let quoted = swiftbar_quote_param("a|b\\c\"d");
    assert!(quoted.contains('¦') && quoted.contains(r"\\") && quoted.contains(r#"\""#));
}
