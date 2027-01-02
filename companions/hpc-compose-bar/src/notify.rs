//! Ledger-first deduplicated notification dispatcher. An alert can reach
//! five concrete sinks:
//! 1. Native macOS notifications (`terminal-notifier` argv / parameterized `osascript`)
//! 2. The terminal multiplexer (`tmux display-message`)
//! 3. Linux desktop notifications (`notify-send` argv)
//! 4. Laptop-outbound `ntfy` push via `curl` (`X-Tag` dedup, zero HTTP crate)
//! 5. Custom local shell hook (argv-only + structured env & JSON stdin, never `sh -c`)
//!
//! The macOS app is a sixth destination that this module does not call: every
//! alert a dispatch releases to the sinks is reported in
//! [`DispatchReport::released_alerts`], a poll records those in
//! `banner_alerts` of `snapshot.json` (see
//! [`dispatch_and_record_poll_alerts`]), and the app posts its native banners
//! from that list alone. The app's banners therefore follow the same rules
//! as the sinks below: quiet hours, the flap guard, the quiet recovery, the
//! array rate limit, burst coalescing, and the later delivery of held-back
//! alerts.
//!
//! Every sink receives neutral text (no control characters, see
//! [`crate::sanitize::sanitize_remote_text`]) as plain arguments, and each host
//! gets what it needs to read remote text as text and nothing else:
//! `tmux display-message` expands `#` formats and `%` time conversions
//! ([`crate::sanitize::escape_tmux_text`]), `notify-send` servers render Pango
//! markup ([`crate::sanitize::escape_pango_markup`]), both get an
//! end-of-options marker so a title such as `--help` is not an option,
//! `terminal-notifier` values carry its backslash escape, and the ntfy body
//! is sent with `--data-raw` so a leading `@` never names a file.
//!
//! Alerts are edge-triggered: one transition, one event. An alert that
//! reports a lasting state (a recovery included: the job runs normally
//! again) and is held back by the flap guard or by quiet hours therefore
//! stays in the ledger and is delivered once the suppression has lapsed, if
//! the state still holds (see [`dispatch_alerts`]).

mod dispatch;
mod ledger;
mod schedule;
mod sinks;
mod snooze;
#[cfg(test)]
mod tests;
mod types;

pub use dispatch::{
    dispatch_alerts, dispatch_and_record_poll_alerts, dispatch_and_record_poll_alerts_with_lock,
    dispatch_poll_alerts,
};
pub use schedule::{is_quiet_minute, local_minute_of_day};
pub use snooze::record_snooze_annotation;
pub use types::{
    AlertEvent, DispatchContext, DispatchReport, FLAP_COOLDOWN_SECONDS, LEDGER_RETENTION_SECONDS,
    ObservedStates, PollAlertContext, SinkBinaries, SinkTimeouts,
    alert_event_from_session_transition, alert_event_from_transition, compute_dedup_key,
    sinks_for_poll,
};
