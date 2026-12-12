use chrono::{DateTime, Duration, Utc};
use regex::Regex;
use std::sync::LazyLock;

static HANDLE_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[a-zA-Z0-9_]{3,20}$").expect("valid handle regex"));

pub fn is_valid_handle_syntax(handle: &str) -> bool {
    HANDLE_RE.is_match(handle)
}

pub fn normalize_handle_input(raw: &str) -> String {
    raw.trim().trim_start_matches('@').to_string()
}

pub fn format_at_handle(handle: Option<&str>) -> String {
    match handle {
        Some(h) if !h.trim().is_empty() => {
            let trimmed = h.trim().trim_start_matches('@');
            format!("@{trimmed}")
        }
        _ => "@anonymous".to_string(),
    }
}

pub fn compute_initials(handle: &str) -> String {
    let cleaned = handle.trim().trim_start_matches('@');
    if cleaned.is_empty() {
        return "?".to_string();
    }
    let parts: Vec<&str> = cleaned.split('_').filter(|p| !p.is_empty()).collect();
    if parts.len() >= 2 {
        let a = parts[0].chars().next().unwrap_or('?');
        let b = parts[1].chars().next().unwrap_or('?');
        return format!("{a}{b}").to_uppercase();
    }
    cleaned
        .chars()
        .take(2)
        .collect::<String>()
        .to_uppercase()
}

pub fn format_time_ago(ts: DateTime<Utc>) -> String {
    let diff = Utc::now().signed_duration_since(ts);
    if diff < Duration::minutes(1) {
        "Just now".to_string()
    } else if diff < Duration::hours(1) {
        format!("{}m ago", diff.num_minutes())
    } else if diff < Duration::days(1) {
        format!("{}h ago", diff.num_hours())
    } else if diff < Duration::days(7) {
        format!("{}d ago", diff.num_days())
    } else {
        ts.format("%b %-d").to_string()
    }
}

pub fn format_expires_in(expires_at: Option<DateTime<Utc>>) -> Option<String> {
    let exp = expires_at?;
    let diff = exp.signed_duration_since(Utc::now());
    if diff <= Duration::zero() {
        return Some("Expired".to_string());
    }
    let total_mins = diff.num_minutes();
    let hours = total_mins / 60;
    let mins = total_mins % 60;
    if hours > 0 {
        Some(format!("{hours}h {mins:02}m"))
    } else {
        Some(format!("{mins}m"))
    }
}

pub fn format_duration_label(seconds: i32) -> String {
    let clamped = seconds.max(0);
    let m = clamped / 60;
    let s = clamped % 60;
    format!("{m}:{s:02}")
}

/// Computes a Reddit-style hot ranking score using score and epoch seconds.
pub fn compute_hot_score(score: i32, created_at: DateTime<Utc>) -> f64 {
    let order = (score.abs().max(1) as f64).log10();
    let sign = if score > 0 {
        1.0
    } else if score < 0 {
        -1.0
    } else {
        0.0
    };
    let epoch_start = 1_700_000_000.0_f64;
    let seconds = created_at.timestamp() as f64 - epoch_start;
    sign * order + seconds / 45_000.0
}

/// Extracts the uppercase roll number from a student email (everything after the first 2 characters before `@`).
/// Example: `ar25ecb0b08@student.nitw.ac.in` -> `25ECB0B08`.
pub fn extract_roll_no_from_email(email: &str) -> String {
    let local = email.split('@').next().unwrap_or("").trim();
    local.chars().skip(2).collect::<String>().to_uppercase()
}

#[cfg(test)]
mod tests {
    use super::extract_roll_no_from_email;

    #[test]
    fn extracts_uppercase_roll_after_first_two_chars() {
        assert_eq!(
            extract_roll_no_from_email("ar25ecb0b08@student.nitw.ac.in"),
            "25ECB0B08"
        );
        assert_eq!(
            extract_roll_no_from_email("cs23b1004@student.nitw.ac.in"),
            "23B1004"
        );
        assert_eq!(extract_roll_no_from_email("ab@student.nitw.ac.in"), "");
    }
}
