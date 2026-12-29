use std::fmt::Display;

/// Blank means absent, empty, or whitespace-only after string conversion.
pub fn is_blank<T: Display>(text: Option<T>) -> bool {
    match text {
        None => true,
        Some(value) => value.to_string().trim().is_empty(),
    }
}

pub fn is_not_blank<T: Display>(text: Option<T>) -> bool {
    !is_blank(text)
}

#[cfg(test)]
mod tests {
    use super::*;
    use bigdecimal::BigDecimal;
    use std::str::FromStr;

    #[test]
    fn blank_checks_cover_none_strings_numbers_and_whitespace() {
        assert!(is_blank::<&str>(None));
        assert!(is_blank(Some("")));
        assert!(is_blank(Some("   \t\n")));
        assert!(!is_blank(Some(12)));
        assert!(!is_blank(Some(" a ")));
        assert!(!is_blank(Some(0.0_f64)));
        assert!(!is_blank(Some(BigDecimal::from_str("1.5").unwrap())));
        assert!(!is_blank(Some(0)));
        assert!(is_not_blank(Some("x")));
        assert!(!is_not_blank::<&str>(None));
    }
}
