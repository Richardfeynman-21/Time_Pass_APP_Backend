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

pub fn resolve_public_avatar_emoji(is_anon: bool, raw: Option<&str>) -> Option<String> {
    if is_anon {
        None
    } else {
        raw.map(str::trim)
            .filter(|e| !e.is_empty())
            .map(str::to_string)
    }
}

pub fn format_gender_badge(raw: Option<&str>) -> (String, &'static str) {
    let label = raw
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| "Student".to_string());

    let symbol = match label.to_lowercase().as_str() {
        "female" => "♀",
        "male" => "♂",
        _ => "⚧",
    };

    (label, symbol)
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

    #[test]
    fn resolves_public_avatar_emoji_with_anon_masking() {
        use super::resolve_public_avatar_emoji;
        assert_eq!(resolve_public_avatar_emoji(true, Some("☕")), None);
        assert_eq!(resolve_public_avatar_emoji(false, Some("  ")), None);
        assert_eq!(resolve_public_avatar_emoji(false, None), None);
        assert_eq!(
            resolve_public_avatar_emoji(false, Some(" 🌙 ")),
            Some("🌙".to_string())
        );
    }

    #[test]
    fn formats_gender_label_and_symbol() {
        use super::format_gender_badge;
        assert_eq!(format_gender_badge(Some("Female")), ("Female".to_string(), "♀"));
        assert_eq!(format_gender_badge(Some(" male ")), ("male".to_string(), "♂"));
        assert_eq!(format_gender_badge(Some("Other")), ("Other".to_string(), "⚧"));
        assert_eq!(format_gender_badge(None), ("Student".to_string(), "⚧"));
        assert_eq!(format_gender_badge(Some("  ")), ("Student".to_string(), "⚧"));
    }
}
