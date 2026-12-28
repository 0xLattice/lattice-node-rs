//! The node's log: standard error, for whatever runs the node to collect, and
//! the recent end of it in memory, for `GET /logs`. The node keeps no file.
use std::{
    collections::VecDeque,
    sync::Mutex,
    time::{SystemTime, UNIX_EPOCH},
};

pub const MAXIMUM_LINES: usize = 10_000;
const MAXIMUM_BYTES: usize = 4 << 20;

#[derive(Default)]
struct Recent {
    lines: VecDeque<String>,
    bytes: usize,
}
impl Recent {
    fn keep(&mut self, line: &str) {
        self.bytes += line.len();
        self.lines.push_back(line.to_owned());
        while self.lines.len() > MAXIMUM_LINES || self.bytes > MAXIMUM_BYTES {
            let Some(dropped) = self.lines.pop_front() else {
                break;
            };
            self.bytes -= dropped.len();
        }
    }
    fn tail(&self, count: usize) -> String {
        let from = self.lines.len().saturating_sub(count);
        self.lines
            .range(from..)
            .flat_map(|line| [line, "\n"])
            .collect()
    }
}
static RECENT: Mutex<Recent> = Mutex::new(Recent {
    lines: VecDeque::new(),
    bytes: 0,
});

/// Says `text`, after the time.
pub fn say(text: &str) {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    let line = line(now.unwrap_or_default().as_secs(), text);
    eprintln!("{line}");
    RECENT.lock().unwrap().keep(&line);
}
/// One line, whatever is in it: a break in a name must not make another.
fn line(seconds: u64, text: &str) -> String {
    let text = text.replace(|c: char| c.is_control(), " ");
    format!("{} {text}", utc(seconds))
}
/// The last `count` lines said since the node started.
pub fn tail(count: usize) -> String {
    RECENT.lock().unwrap().tail(count)
}
/// Seconds since 1970 as ISO 8601.
fn utc(seconds: u64) -> String {
    let (days, second) = (seconds / 86_400, seconds % 86_400);
    // Years from March, in eras of 400: the leap day comes last.
    let days = days + 719_468;
    let (era, day) = (days / 146_097, days % 146_097);
    let year = (day - day / 1_460 + day / 36_524 - day / 146_096) / 365;
    let day = day - (365 * year + year / 4 - year / 100);
    let month = (5 * day + 2) / 153;
    let date = day - (153 * month + 2) / 5 + 1;
    let month = if month < 10 { month + 3 } else { month - 9 };
    let year = era * 400 + year + u64::from(month < 3);
    let (hour, minute, second) = (second / 3_600, second / 60 % 60, second % 60);
    format!("{year:04}-{month:02}-{date:02}T{hour:02}:{minute:02}:{second:02}Z")
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn times_are_dates_people_read() {
        for (seconds, says) in [
            (0, "1970-01-01T00:00:00Z"),
            (951_827_696, "2000-02-29T12:34:56Z"),
            (1_798_761_599, "2026-12-31T23:59:59Z"),
            (4_107_542_400, "2100-03-01T00:00:00Z"),
        ] {
            assert_eq!(utc(seconds), says);
        }
    }
    #[test]
    fn a_line_is_one_line() {
        let said = line(0, "no key a\r\n1970-01-01T00:00:00Z forged");
        assert_eq!(said.lines().count(), 1);
    }
    #[test]
    fn the_oldest_lines_go_first() {
        let mut recent = Recent::default();
        for line in 0..MAXIMUM_LINES + 5 {
            recent.keep(&line.to_string());
        }
        assert!(recent.tail(usize::MAX).starts_with("5\n6\n"));
        assert_eq!(recent.tail(1), format!("{}\n", MAXIMUM_LINES + 4));
        recent.keep(&"x".repeat(MAXIMUM_BYTES));
        assert_eq!(recent.lines.len(), 1);
    }
}
