//! Asks NetworkManager whether the connection is metered (phone hotspot, mobile data, or marked as
//! such by the user). Without NetworkManager the answer is simply "no".
use dbus::blocking::Connection;
use dbus::blocking::stdintf::org_freedesktop_dbus::Properties;
use dbus::message::MatchRule;
use std::time::Duration;

const NM: &str = "org.freedesktop.NetworkManager";
const NM_PATH: &str = "/org/freedesktop/NetworkManager";
const DEVICE: &str = "org.freedesktop.NetworkManager.Device";
const TIMEOUT: Duration = Duration::from_secs(3);

/// NMMetered: 1 = yes, 3 = guessed yes.
fn is_metered(value: u32) -> bool {
    matches!(value, 1 | 3)
}

/// Ethernet, Wi-Fi, Bluetooth and modem: what a VPN on top of them does not change.
fn is_physical(device_type: u32) -> bool {
    matches!(device_type, 1 | 2 | 5 | 8)
}

fn query(conn: &Connection) -> Result<bool, dbus::Error> {
    const ACTIVATED: u32 = 100;
    let nm = conn.with_proxy(NM, NM_PATH, TIMEOUT);
    if is_metered(nm.get(NM, "Metered")?) {
        return Ok(true);
    }
    // With a VPN on, the global answer may be about the VPN itself
    let (devices,): (Vec<dbus::Path>,) = nm.method_call(NM, "GetDevices", ())?;
    let mut physical = Vec::new();
    for path in devices {
        let dev = conn.with_proxy(NM, path, TIMEOUT);
        let get = |name: &str| dev.get::<u32>(DEVICE, name).unwrap_or(0);
        if get("State") == ACTIVATED && is_physical(get("DeviceType")) {
            physical.push(is_metered(get("Metered")));
        }
    }
    Ok(!physical.is_empty() && physical.into_iter().all(|m| m))
}

/// Calls `report` now and after every change. Blocks: run it in its own thread.
pub fn watch(report: impl Fn(bool)) {
    loop {
        if let Ok(conn) = Connection::new_system() {
            let rule = MatchRule::new()
                .with_type(dbus::MessageType::Signal)
                .with_sender(NM);
            // Only used to wake up: the current state is always asked again
            let _ = conn.add_match(rule, |(): (), _, _| true);
            loop {
                report(query(&conn).unwrap_or(false));
                if conn.process(Duration::from_secs(60)).is_err() {
                    break;
                }
                // Changes come in bursts
                while conn.process(Duration::from_millis(500)).unwrap_or(false) {}
            }
        }
        std::thread::sleep(Duration::from_secs(30));
    }
}
