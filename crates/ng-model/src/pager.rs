use std::error::Error;
use std::fmt::{Display, Formatter};

use serde::{Deserialize, Serialize};

/// Validation error for [`Pageable`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PageableError {
    InvalidPageNumber,
    InvalidPageSize,
}

impl Display for PageableError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidPageNumber => f.write_str("page number must be greater than zero"),
            Self::InvalidPageSize => f.write_str("page size must be greater than zero"),
        }
    }
}

impl Error for PageableError {}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Pageable {
    pub page_number: u64,
    pub page_size: u64,
}

impl Default for Pageable {
    fn default() -> Self {
        Self {
            page_number: 1,
            page_size: 10,
        }
    }
}

impl Pageable {
    pub fn new(page_number: u64, page_size: u64) -> Self {
        Self {
            page_number,
            page_size,
        }
    }

    pub fn validate(&self) -> Result<(), PageableError> {
        if self.page_number == 0 {
            return Err(PageableError::InvalidPageNumber);
        }
        if self.page_size == 0 {
            return Err(PageableError::InvalidPageSize);
        }
        Ok(())
    }
}

/// Clamps a requested page number into the valid range.
pub fn compute_page(count: u64, page_size: u64, requested_page: u64) -> (u64, u64) {
    if count == 0 || page_size == 0 {
        return (1, 0);
    }
    let max_page = count.div_ceil(page_size);
    let page_number = requested_page.max(1).min(max_page);
    (page_number, max_page)
}

pub fn page_offset(page_size: u64, page_number: u64) -> u64 {
    page_size.saturating_mul(page_number.saturating_sub(1))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn pageable_defaults_validation_and_serde() {
        let default_pageable = Pageable::default();
        assert_eq!(default_pageable, Pageable::new(1, 10));
        assert!(default_pageable.validate().is_ok());

        let bad_number = Pageable::new(0, 10);
        assert_eq!(
            bad_number.validate().unwrap_err(),
            PageableError::InvalidPageNumber
        );
        let bad_size = Pageable::new(1, 0);
        assert_eq!(
            bad_size.validate().unwrap_err(),
            PageableError::InvalidPageSize
        );
        assert!(Pageable::new(2, 25).validate().is_ok());

        let encoded = serde_json::to_value(default_pageable).unwrap();
        assert_eq!(encoded, json!({"pageNumber": 1, "pageSize": 10}));
        let decoded: Pageable = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, default_pageable);
    }

    #[test]
    fn pageable_error_messages() {
        let number_error: &dyn Error = &PageableError::InvalidPageNumber;
        assert_eq!(
            number_error.to_string(),
            "page number must be greater than zero"
        );
        assert_eq!(
            PageableError::InvalidPageSize.to_string(),
            "page size must be greater than zero"
        );
    }

    #[test]
    fn compute_page_and_offset_cover_boundaries() {
        assert_eq!(compute_page(0, 10, 1), (1, 0));
        assert_eq!(compute_page(10, 0, 1), (1, 0));
        assert_eq!(compute_page(25, 10, 0), (1, 3));
        assert_eq!(compute_page(25, 10, 1), (1, 3));
        assert_eq!(compute_page(25, 10, 2), (2, 3));
        assert_eq!(compute_page(25, 10, 5), (3, 3));
        assert_eq!(compute_page(20, 10, 2), (2, 2));

        assert_eq!(page_offset(10, 1), 0);
        assert_eq!(page_offset(10, 2), 10);
        assert_eq!(page_offset(10, 0), 0);
        assert_eq!(page_offset(u64::MAX, 3), u64::MAX);
    }
}
