use ng_model::Value;

use super::super::error::DataError;
use super::encryptor::{Encryptor, value_to_python_string};

fn digit_segments(value: &str) -> Vec<String> {
    let mut segments = Vec::new();
    let mut current = String::new();
    let mut current_is_digit: Option<bool> = None;
    for ch in value.chars() {
        let is_digit = ch.is_ascii_digit();
        if current_is_digit != Some(is_digit) && !current.is_empty() {
            segments.push(std::mem::take(&mut current));
        }
        current.push(ch);
        current_is_digit = Some(is_digit);
    }
    if !current.is_empty() {
        segments.push(current);
    }
    segments
}

fn is_decimal_segment(segment: &str) -> bool {
    !segment.is_empty() && segment.chars().all(|ch| ch.is_ascii_digit())
}

pub struct MailMasker;

impl Encryptor for MailMasker {
    fn accept(&self, method: &str) -> bool {
        method.eq_ignore_ascii_case("MASK-MAIL")
    }

    fn is_encrypted(&self, value: &Value) -> bool {
        matches!(value, Value::String(text) if text.starts_with("*****@"))
    }

    fn do_encrypt(&self, value: &Value) -> Result<Value, DataError> {
        let text = value_to_python_string(value);
        match text.find('@') {
            Some(position) if position > 0 => {
                Ok(Value::String(format!("*****{}", &text[position..])))
            }
            _ => Ok(Value::String(text)),
        }
    }

    fn do_decrypt(&self, value: &Value) -> Result<Value, DataError> {
        Ok(value.clone())
    }

    fn key_type(&self) -> &str {
        "MASK-MAIL"
    }
}

pub struct CenterMasker {
    digits: usize,
    method: &'static str,
}

impl CenterMasker {
    pub fn new(digits: usize) -> Result<Self, DataError> {
        let method = match digits {
            3 => "MASK-CENTER-3",
            5 => "MASK-CENTER-5",
            _ => {
                return Err(DataError::cipher(format!(
                    "only 3 or 5 digits center mask is supported, got {digits}"
                )));
            }
        };
        Ok(Self { digits, method })
    }

    fn mask_as_normal(value: &str, length: usize, digits: usize) -> String {
        let remains = length.saturating_sub(digits);
        if remains % 2 == 1 {
            let pad_count = remains / 2;
            format!(
                "{}{}{}",
                &value[..pad_count + 1],
                "*".repeat(digits),
                &value[length - pad_count..]
            )
        } else {
            let pad_count = remains / 2;
            format!(
                "{}{}{}",
                &value[..pad_count],
                "*".repeat(digits),
                &value[length - pad_count..]
            )
        }
    }

    fn replace_from_left(segment: &str, remain: usize) -> (usize, String) {
        let count = segment.chars().count();
        if count >= remain {
            let chars: Vec<char> = segment.chars().collect();
            let rest: String = chars[remain..].iter().collect();
            (0, format!("{}{}", "*".repeat(remain), rest))
        } else {
            (remain - count, "*".repeat(count))
        }
    }

    fn replace_from_right(segment: &str, remain: usize) -> (usize, String) {
        let count = segment.chars().count();
        if count >= remain {
            let chars: Vec<char> = segment.chars().collect();
            let head: String = chars[..count - remain].iter().collect();
            (0, format!("{}{}", head, "*".repeat(remain)))
        } else {
            (remain - count, "*".repeat(count))
        }
    }
}

impl Encryptor for CenterMasker {
    fn accept(&self, method: &str) -> bool {
        method.eq_ignore_ascii_case(self.method)
    }

    fn is_encrypted(&self, _value: &Value) -> bool {
        false
    }

    fn do_encrypt(&self, value: &Value) -> Result<Value, DataError> {
        let text = value_to_python_string(value);
        let length = text.chars().count();
        if length <= self.digits {
            return Ok(Value::String("*".repeat(length)));
        }
        let segments = digit_segments(&text);
        let decimal_char_count: usize = segments
            .iter()
            .filter(|segment| is_decimal_segment(segment))
            .map(|segment| segment.chars().count())
            .sum();
        if decimal_char_count < self.digits {
            return Ok(Value::String(Self::mask_as_normal(
                &text,
                length,
                self.digits,
            )));
        }
        let decimal_count = segments
            .iter()
            .filter(|segment| is_decimal_segment(segment))
            .count();
        if decimal_count == 1 {
            let masked = segments
                .iter()
                .map(|segment| {
                    if is_decimal_segment(segment) {
                        let chars: Vec<char> = segment.chars().collect();
                        let rest: String = chars[self.digits.min(chars.len())..].iter().collect();
                        format!("{}{}", "*".repeat(self.digits), rest)
                    } else {
                        segment.clone()
                    }
                })
                .collect::<String>();
            return Ok(Value::String(masked));
        }
        let central_index = (decimal_count + 2) / 2;
        let mut replaced_segments = Vec::with_capacity(segments.len());
        let mut segment_index = 0usize;
        let mut current_index = central_index;
        let mut remain = self.digits;
        for segment in &segments {
            if is_decimal_segment(segment) {
                segment_index += 1;
                if segment_index == current_index {
                    let (new_remain, replaced) = Self::replace_from_left(segment, remain);
                    remain = new_remain;
                    replaced_segments.push(replaced);
                    if remain != 0 {
                        current_index += 1;
                    }
                    continue;
                }
            }
            replaced_segments.push(segment.clone());
        }
        if remain == 0 {
            return Ok(Value::String(replaced_segments.concat()));
        }
        let mut current_index = central_index.saturating_sub(1);
        while current_index > 0 {
            let segments_before = std::mem::take(&mut replaced_segments);
            let mut segment_index = 0usize;
            for segment in segments_before {
                if is_decimal_segment(&segment) {
                    segment_index += 1;
                    if segment_index == current_index {
                        let (new_remain, replaced) = Self::replace_from_right(&segment, remain);
                        remain = new_remain;
                        replaced_segments.push(replaced);
                        if remain != 0 {
                            current_index = current_index.saturating_sub(1);
                        } else {
                            current_index = 0;
                        }
                        continue;
                    }
                }
                replaced_segments.push(segment);
            }
        }
        Ok(Value::String(replaced_segments.concat()))
    }

    fn do_decrypt(&self, value: &Value) -> Result<Value, DataError> {
        Ok(value.clone())
    }

    fn key_type(&self) -> &str {
        self.method
    }
}

pub struct LastMasker {
    digits: usize,
    method: &'static str,
}

impl LastMasker {
    pub fn new(digits: usize) -> Result<Self, DataError> {
        let method = match digits {
            3 => "MASK-LAST-3",
            6 => "MASK-LAST-6",
            _ => {
                return Err(DataError::cipher(format!(
                    "only 3 or 6 digits last mask is supported, got {digits}"
                )));
            }
        };
        Ok(Self { digits, method })
    }
}

impl Encryptor for LastMasker {
    fn accept(&self, method: &str) -> bool {
        method.eq_ignore_ascii_case(self.method)
    }

    fn is_encrypted(&self, _value: &Value) -> bool {
        false
    }

    fn do_encrypt(&self, value: &Value) -> Result<Value, DataError> {
        let text = value_to_python_string(value);
        let length = text.chars().count();
        if length <= self.digits {
            return Ok(Value::String("*".repeat(length)));
        }
        let decimal_count = text.chars().filter(|ch| ch.is_ascii_digit()).count();
        if decimal_count < self.digits {
            let head: String = text.chars().take(length - self.digits).collect();
            return Ok(Value::String(format!(
                "{}{}",
                head,
                "*".repeat(self.digits)
            )));
        }
        let mut masked = 0usize;
        let mut output: Vec<char> = Vec::with_capacity(length);
        for ch in text.chars().rev() {
            if masked < 3 && ch.is_ascii_digit() {
                masked += 1;
                output.push('*');
            } else {
                output.push(ch);
            }
        }
        output.reverse();
        Ok(Value::String(output.into_iter().collect()))
    }

    fn do_decrypt(&self, value: &Value) -> Result<Value, DataError> {
        Ok(value.clone())
    }

    fn key_type(&self) -> &str {
        self.method
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn encrypt_text(encryptor: &dyn Encryptor, text: &str) -> String {
        encryptor
            .encrypt(&Value::String(text.to_string()))
            .unwrap()
            .as_str()
            .unwrap()
            .to_string()
    }

    #[test]
    fn digit_segment_helpers_split_on_digit_boundaries() {
        assert!(digit_segments("").is_empty());
        assert_eq!(digit_segments("abc"), vec!["abc".to_string()]);
        assert_eq!(digit_segments("123"), vec!["123".to_string()]);
        assert_eq!(
            digit_segments("a12b"),
            vec!["a".to_string(), "12".to_string(), "b".to_string()]
        );
        assert_eq!(
            digit_segments("12a34"),
            vec!["12".to_string(), "a".to_string(), "34".to_string()]
        );
        assert_eq!(digit_segments(".."), vec!["..".to_string()]);

        assert!(is_decimal_segment("123"));
        assert!(is_decimal_segment("0"));
        assert!(!is_decimal_segment(""));
        assert!(!is_decimal_segment("12a"));
        assert!(!is_decimal_segment("--"));
    }

    #[test]
    fn mail_masker_keeps_domain_and_rejects_values_without_local_part() {
        let masker = MailMasker;
        assert!(masker.accept("mask-mail"));
        assert!(!masker.accept("MASK-LAST-3"));
        assert_eq!(masker.key_type(), "MASK-MAIL");
        assert!(masker.is_encrypted(&Value::String("*****@example.com".into())));
        assert!(!masker.is_encrypted(&Value::String("alice@example.com".into())));
        assert!(!masker.is_encrypted(&Value::Int(1)));

        assert_eq!(
            encrypt_text(&masker, "alice@example.com"),
            "*****@example.com"
        );
        assert_eq!(encrypt_text(&masker, "@example.com"), "@example.com");
        assert_eq!(encrypt_text(&masker, "no-at-sign"), "no-at-sign");
        assert_eq!(
            masker.encrypt(&Value::Int(42)).unwrap(),
            Value::String("42".into())
        );
        assert_eq!(
            masker.decrypt(&Value::String("*****@example.com".into())).unwrap(),
            Value::String("*****@example.com".into())
        );
        assert_eq!(
            masker.do_decrypt(&Value::String("x".into())).unwrap(),
            Value::String("x".into())
        );
    }

    #[test]
    fn center_masker_constructor_and_simple_cases() {
        let error = CenterMasker::new(4).err().unwrap();
        assert!(error.to_string().contains("only 3 or 5 digits"));

        let three = CenterMasker::new(3).unwrap();
        assert_eq!(three.key_type(), "MASK-CENTER-3");
        assert!(three.accept("mask-center-3"));
        assert!(!three.accept("MASK-CENTER-5"));
        assert!(!three.is_encrypted(&Value::String("***1".into())));
        assert_eq!(
            three.do_decrypt(&Value::String("***1".into())).unwrap(),
            Value::String("***1".into())
        );

        let five = CenterMasker::new(5).unwrap();
        assert_eq!(five.key_type(), "MASK-CENTER-5");
        assert!(five.accept("MASK-CENTER-5"));
        assert_eq!(
            five.encrypt(&Value::Int(123456)).unwrap(),
            Value::String("*****6".into())
        );

        // Length not greater than masked digits: mask everything.
        assert_eq!(encrypt_text(&three, "12"), "**");
        assert_eq!(encrypt_text(&three, "1"), "*");
        // Not enough decimal characters: mask as normal string (odd and even remains).
        assert_eq!(encrypt_text(&three, "ab12cd"), "ab***d");
        assert_eq!(encrypt_text(&three, "a12bc"), "a***c");
        assert_eq!(encrypt_text(&three, "abcde"), "a***e");
        // Single decimal segment.
        assert_eq!(encrypt_text(&three, "13800138000"), "***00138000");
        assert_eq!(
            encrypt_text(&three, "abc13800138000xyz"),
            "abc***00138000xyz"
        );
        assert_eq!(
            three.encrypt(&Value::Int(12345)).unwrap(),
            Value::String("***45".into())
        );
    }

    #[test]
    fn center_masker_masks_across_multiple_decimal_segments() {
        let three = CenterMasker::new(3).unwrap();
        let five = CenterMasker::new(5).unwrap();

        // Central segment alone satisfies the remaining count.
        assert_eq!(encrypt_text(&three, "12ab3456cd"), "12ab***6cd");
        // Central segment is short and the next decimal segment finishes it.
        assert_eq!(encrypt_text(&three, "1a2b3456cd"), "1a*b**56cd");
        // Second pass replaces from the right with a reduced remaining count.
        assert_eq!(encrypt_text(&three, "12a3b"), "**a*b");
        // Second pass walks backwards through several segments.
        assert_eq!(encrypt_text(&five, "1a2b34c5d"), "*a*b**c*d");
        // Second pass fills the first decimal segment and stops.
        assert_eq!(encrypt_text(&three, "1a2b3c4d"), "1a*b*c*d");
        // Central short segment followed by masking the next segment then left pass.
        assert_eq!(encrypt_text(&five, "12ab3456cd"), "1*ab****cd");
    }

    #[test]
    fn last_masker_constructor_and_masking_rules() {
        let error = LastMasker::new(4).err().unwrap();
        assert!(error.to_string().contains("only 3 or 6 digits"));

        let three = LastMasker::new(3).unwrap();
        assert_eq!(three.key_type(), "MASK-LAST-3");
        assert!(three.accept("mask-last-3"));
        assert!(!three.accept("MASK-LAST-6"));
        assert!(!three.is_encrypted(&Value::String("123".into())));
        assert_eq!(
            three.do_decrypt(&Value::String("123".into())).unwrap(),
            Value::String("123".into())
        );

        let six = LastMasker::new(6).unwrap();
        assert_eq!(six.key_type(), "MASK-LAST-6");
        assert!(six.accept("MASK-LAST-6"));

        // Whole value is short enough to be fully masked.
        assert_eq!(encrypt_text(&three, "12"), "**");
        assert_eq!(encrypt_text(&six, "123456"), "******");
        // Not enough decimal characters: mask trailing characters.
        assert_eq!(encrypt_text(&three, "12ab"), "1***");
        assert_eq!(encrypt_text(&six, "12abcde"), "1******");
        // Enough decimal characters: mask the last three decimal characters.
        assert_eq!(encrypt_text(&three, "13800138000"), "13800138***");
        assert_eq!(encrypt_text(&six, "13800138000"), "13800138***");
        assert_eq!(
            encrypt_text(&six, "110101199001011234"),
            "110101199001011***"
        );
        assert_eq!(encrypt_text(&three, "12a34b56c"), "12a3*b**c");
        assert_eq!(
            three.encrypt(&Value::Int(12345)).unwrap(),
            Value::String("12***".into())
        );
    }
}
