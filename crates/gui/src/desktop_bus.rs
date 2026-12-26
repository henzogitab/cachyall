//! Small session-bus helpers for Plasma: task manager progress and screen lock notifications.
//! Uses the `dbus` crate already pulled in by the tray, so nothing new is linked.
use dbus::arg::{PropMap, Variant};
use dbus::blocking::Connection;
use dbus::channel::Sender as _;
use dbus::message::{MatchRule, Message};
use std::sync::mpsc;
use std::time::Duration;

const LAUNCHER_URL: &str = "application://org.catchyall.CatchyAll.desktop";
const LAUNCHER_PATH: &str = "/com/canonical/unity/launcherentry/catchyall";

fn progress_signal(percent: Option<i32>) -> Message {
    let progress = f64::from(percent.unwrap_or(0).clamp(0, 100)) / 100.0;
    let mut props = PropMap::new();
    props.insert("progress".into(), Variant(Box::new(progress)));
    props.insert(
        "progress-visible".into(),
        Variant(Box::new(percent.is_some())),
    );
    Message::new_signal(LAUNCHER_PATH, "com.canonical.Unity.LauncherEntry", "Update")
        .expect("static D-Bus names are valid")
        .append2(LAUNCHER_URL, props)
}

/// Publishes the overall progress (`None` hides the bar). One connection is kept open for the
/// whole session: desktops drop the progress as soon as its sender leaves the bus.
pub fn spawn_taskbar_progress() -> mpsc::Sender<Option<i32>> {
    let (tx, rx) = mpsc::channel::<Option<i32>>();
    std::thread::spawn(move || {
        let Ok(conn) = Connection::new_session() else {
            return;
        };
        while let Ok(percent) = rx.recv() {
            if conn.send(progress_signal(percent)).is_err() {
                return;
            }
            conn.channel().flush();
        }
    });
    tx
}

/// Calls `on_lock` whenever the desktop session is locked. The thread sleeps on the bus socket.
pub fn spawn_screen_lock_watcher(on_lock: impl Fn() + Send + 'static) {
    std::thread::spawn(move || {
        let Ok(conn) = Connection::new_session() else {
            return;
        };
        let rule = MatchRule::new_signal("org.freedesktop.ScreenSaver", "ActiveChanged");
        let watching = conn.add_match(rule, move |(active,): (bool,), _, _| {
            if active {
                on_lock();
            }
            true
        });
        if watching.is_err() {
            return;
        }
        while conn.process(Duration::from_secs(3600)).is_ok() {}
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn progress_signal_has_launcher_entry_arguments() {
        let msg = progress_signal(Some(42));
        let (url, props): (String, PropMap) = msg.read2().unwrap();
        assert_eq!(url, LAUNCHER_URL);
        assert_eq!(dbus::arg::prop_cast::<f64>(&props, "progress"), Some(&0.42));
        assert_eq!(
            dbus::arg::prop_cast::<bool>(&props, "progress-visible"),
            Some(&true)
        );
    }
}
