use crate::model::Value;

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
