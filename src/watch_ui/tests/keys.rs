//! Keyboard and mouse event mapping tests.

use super::fixtures::*;

// ---------------------------------------------------------------------------
// Keys
// ---------------------------------------------------------------------------

#[test]
fn control_chords_never_fire_plain_letter_actions() {
    let normal_mode = |code, modifiers| map_key_event(key(code, modifiers), InputMode::Normal);
    assert_eq!(
        normal_mode(KeyCode::Char('c'), KeyModifiers::CONTROL),
        Some(normal(WatchKey::Interrupt))
    );
    assert_eq!(
        normal_mode(KeyCode::Char('l'), KeyModifiers::CONTROL),
        Some(normal(WatchKey::Redraw)),
        "Ctrl-L redraws instead of printing the logs hint"
    );
    assert_eq!(
        normal_mode(KeyCode::Char('r'), KeyModifiers::CONTROL),
        None,
        "Ctrl-R must not restart a service"
    );
    assert_eq!(normal_mode(KeyCode::Char('u'), KeyModifiers::CONTROL), None);
    assert_eq!(normal_mode(KeyCode::Char('q'), KeyModifiers::ALT), None);
    assert_eq!(
        map_key_event(
            key(KeyCode::Char('u'), KeyModifiers::CONTROL),
            InputMode::LogSearch
        ),
        Some(search(SearchKey::Clear))
    );
    // Key releases (kitty keyboard protocol) are ignored.
    assert_eq!(
        map_key_event(
            KeyEvent::new_with_kind(
                KeyCode::Char('q'),
                KeyModifiers::NONE,
                KeyEventKind::Release
            ),
            InputMode::Normal
        ),
        None
    );
}

#[test]
fn plain_keys_map_to_watch_actions() {
    let cases = [
        (KeyCode::Char('q'), WatchKey::Quit),
        (KeyCode::Char('j'), WatchKey::Down),
        (KeyCode::Up, WatchKey::Up),
        (KeyCode::Char('g'), WatchKey::First),
        (KeyCode::Char('G'), WatchKey::Last),
        (KeyCode::Home, WatchKey::Home),
        (KeyCode::End, WatchKey::End),
        (KeyCode::Tab, WatchKey::FocusNext),
        (KeyCode::BackTab, WatchKey::FocusNext),
        (KeyCode::PageUp, WatchKey::PageUp),
        (KeyCode::Char(' '), WatchKey::TogglePause),
        (KeyCode::Char('a'), WatchKey::ToggleAllLogs),
        (KeyCode::Char('d'), WatchKey::CopyDebug),
        (KeyCode::Char('L'), WatchKey::OpenPager),
        (KeyCode::Char('f'), WatchKey::LogSearch),
        (KeyCode::Char('/'), WatchKey::Search),
        (KeyCode::Char('n'), WatchKey::MatchOlder),
        (KeyCode::Char('N'), WatchKey::MatchNewer),
        (KeyCode::Char('e'), WatchKey::ErrorOlder),
        (KeyCode::Char('E'), WatchKey::ErrorNewer),
        (KeyCode::Char('r'), WatchKey::Restart),
        (KeyCode::Char('z'), WatchKey::Zoom),
        (KeyCode::Char('m'), WatchKey::ToggleMouse),
        (KeyCode::Char('?'), WatchKey::Help),
        (KeyCode::Char('t'), WatchKey::CycleTelemetryWindow),
        (KeyCode::Enter, WatchKey::ShowDetail),
        (KeyCode::Esc, WatchKey::Escape),
    ];
    for (code, expected) in cases {
        assert_eq!(
            map_key_event(key(code, KeyModifiers::NONE), InputMode::Normal),
            Some(normal(expected)),
            "{code:?}"
        );
    }
    assert_eq!(
        map_key_event(
            key(KeyCode::Char('b'), KeyModifiers::NONE),
            InputMode::Normal
        ),
        None
    );
}

#[test]
fn text_entry_modes_treat_action_letters_as_query_text() {
    for mode in [InputMode::Search, InputMode::LogSearch] {
        assert_eq!(
            map_key_event(key(KeyCode::Char('q'), KeyModifiers::NONE), mode),
            Some(search(SearchKey::Char('q')))
        );
        assert_eq!(
            map_key_event(key(KeyCode::Char('Q'), KeyModifiers::SHIFT), mode),
            Some(search(SearchKey::Char('Q')))
        );
        assert_eq!(
            map_key_event(key(KeyCode::Enter, KeyModifiers::NONE), mode),
            Some(search(SearchKey::Submit))
        );
        assert_eq!(
            map_key_event(key(KeyCode::Esc, KeyModifiers::NONE), mode),
            Some(search(SearchKey::Cancel))
        );
    }
}

#[test]
fn mouse_wheel_scrolls_three_rows() {
    assert_eq!(
        map_mouse_event(MouseEventKind::ScrollUp),
        Some(normal(WatchKey::ScrollUp))
    );
    assert_eq!(
        map_mouse_event(MouseEventKind::ScrollDown),
        Some(normal(WatchKey::ScrollDown))
    );
    assert_eq!(map_mouse_event(MouseEventKind::Moved), None);
    assert_eq!(MOUSE_SCROLL_ROWS, 3);
}
