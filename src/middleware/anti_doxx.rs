use regex::Regex;
use std::sync::LazyLock;

use crate::error::{AppError, AppResult};

// Matches contiguous 8+ digit runs or separator-joined digit sequences (e.g. +91 98765-43210).
static PHONE_SPAN_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?x)
        \d{8,}
        |
        (?:\+\s*)?(?:\(\s*\+?\d+\s*\)|\d+)(?:[\s.\-_/\u{2013}\u{2014}]+(?:\(\s*\d+\s*\)|\d+)|\(\s*\d+\s*\))+
    ")
    .expect("valid phone span regex")
});

// Email addresses
static EMAIL_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)\b[a-z0-9._%+\-]+@[a-z0-9.\-]+\.[a-z]{2,}\b").expect("valid email regex")
});

// NITW roll / registration patterns (no lookarounds — verified further in Rust code)
// 1. Standard NITW roll numbers: 22CYE0007, 23BTB0A03, 24CSB0B12, or spaced variants 23 CS 045
// 2. NITW student email local-parts / legacy roll prefixes: ar25ecb0b08, cs23b1004
static NITW_ROLL_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?i)\b(?:\d{2}\s*[a-z]{2,4}\s*[a-z0-9]{2,12}|[a-z]{1,4}\s*\d{2}\s*[a-z]{2,4}\s*[a-z0-9]{2,6})\b",
    )
    .expect("valid nitw roll regex")
});

static EXPLICIT_ROLL_PREFIX_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)\b(?:roll|reg(?:istration)?)\s*(?:no\.?|num\.?|number|id)?\s*[:#\-]?\s*([a-z0-9]{3,16})\b")
        .expect("valid explicit roll prefix regex")
});

static STANDALONE_REG_NUM_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\b\d{6,8}\b").expect("valid registration number regex"));

fn contains_phone_number(text: &str) -> bool {
    for mat in PHONE_SPAN_RE.find_iter(text) {
        let digits: String = mat.as_str().chars().filter(|c| c.is_ascii_digit()).collect();
        // Indian 10-digit mobile numbers, +91 numbers, or any 8+ digit phone-like sequence
        if digits.len() >= 8 {
            return true;
        }
        if digits.len() == 10 && matches!(digits.chars().next(), Some('6'..='9')) {
            return true;
        }
    }
    false
}

fn contains_nitw_roll_or_reg(text: &str) -> bool {
    for mat in NITW_ROLL_RE.find_iter(text) {
        let token = mat.as_str();
        let has_digit = token.chars().any(|c| c.is_ascii_digit());
        let has_alpha = token.chars().any(|c| c.is_ascii_alphabetic());
        if has_digit && has_alpha {
            // Avoid blocking benign year+word combos like "2026 fest" or "24 hours" by requiring
            // either a digit after letters (e.g. 23CSB0A12, ar25ecb08) or >= 3 digits total.
            let digit_count = token.chars().filter(|c| c.is_ascii_digit()).count();
            let compact: String = token.chars().filter(|c| !c.is_whitespace()).collect();
            let last_is_digit = compact.chars().last().is_some_and(|c| c.is_ascii_digit());
            if digit_count >= 3 || (last_is_digit && compact.len() >= 6) {
                return true;
            }
        }
    }

    for caps in EXPLICIT_ROLL_PREFIX_RE.captures_iter(text) {
        if let Some(val) = caps.get(1) {
            if val.as_str().chars().any(|c| c.is_ascii_digit()) {
                return true;
            }
        }
    }

    STANDALONE_REG_NUM_RE.is_match(text)
}

/// Scans text for phone numbers, email addresses, and NITW roll/registration numbers.
pub fn validate_no_doxx(text: &str, field: Option<&str>) -> AppResult<()> {
    if EMAIL_RE.is_match(text) {
        return Err(AppError::doxx(
            field,
            "Email addresses are blocked for privacy.",
        ));
    }
    if contains_phone_number(text) {
        return Err(AppError::doxx(
            field,
            "Phone numbers are blocked for privacy.",
        ));
    }
    if contains_nitw_roll_or_reg(text) {
        return Err(AppError::doxx(
            field,
            "Student roll or registration numbers are blocked for privacy.",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allows_clean_confession_and_clues() {
        assert!(validate_no_doxx(
            "Saw you at 1.8K hostel mess wearing a green hoodie near CSE block.",
            Some("body")
        )
        .is_ok());
        assert!(validate_no_doxx("1.8K", Some("custom_clues")).is_ok());
        assert!(validate_no_doxx("CSE '26", Some("branch_clue")).is_ok());
        assert!(validate_no_doxx("@night_owl_0870?", Some("guess_text")).is_ok());
    }

    #[test]
    fn blocks_indian_phone_numbers() {
        assert!(validate_no_doxx("Call me at +91 98765 43210", None).is_err());
        assert!(validate_no_doxx("Ping 98765-43210 after 9pm", None).is_err());
        assert!(validate_no_doxx("Number is 9123456789", None).is_err());
        assert!(validate_no_doxx("+91-9876543210", None).is_err());
    }

    #[test]
    fn blocks_emails() {
        assert!(validate_no_doxx("Mail ar25ecb0b08@student.nitw.ac.in", None).is_err());
        assert!(validate_no_doxx("reach out to someone.special@gmail.com", None).is_err());
    }

    #[test]
    fn blocks_nitw_rolls_and_registration_numbers() {
        assert!(validate_no_doxx("It is 23BTB0A03 for sure", None).is_err());
        assert!(validate_no_doxx("22CYE0007 from chem", None).is_err());
        assert!(validate_no_doxx("ar25ecb0b08 is the one", None).is_err());
        assert!(validate_no_doxx("Roll no: 24CS012", None).is_err());
        assert!(validate_no_doxx("Reg no 1234567", None).is_err());
    }
}
