//! The few things needed about dates, asked directly to the system.
use std::time::{SystemTime, UNIX_EPOCH};

/// Milliseconds since 1970.
pub fn now_ms() -> i64 {
    let elapsed = SystemTime::now().duration_since(UNIX_EPOCH);
    elapsed.map_or(0, |d| d.as_millis() as i64)
}

/// Hour of the day (0-23) in the local time zone.
pub fn local_hour() -> u8 {
    let now = (now_ms() / 1000) as libc::time_t;
    let mut local: libc::tm = unsafe { std::mem::zeroed() };
    // SAFETY: both pointers are valid; `tzset` follows a change of time zone while running
    unsafe {
        tzset();
        libc::localtime_r(&now, &mut local);
    }
    local.tm_hour as u8
}

unsafe extern "C" {
    fn tzset();
}

#[cfg(test)]
mod tests {
    #[test]
    fn same_time_as_the_system() {
        let date = |format: &str| {
            let out = std::process::Command::new("date").arg(format).output();
            String::from_utf8(out.unwrap().stdout).unwrap()
        };
        let secs: i64 = date("+%s").trim().parse().unwrap();
        assert!((super::now_ms() / 1000 - secs).abs() <= 2);
        let hour: u8 = date("+%H").trim().parse().unwrap();
        assert!([hour, (hour + 23) % 24].contains(&super::local_hour()));
    }
}
