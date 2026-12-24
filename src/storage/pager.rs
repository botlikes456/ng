use serde::{Deserialize, Serialize};

use super::error::StorageError;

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

    pub fn validate(&self) -> Result<(), StorageError> {
        if self.page_number == 0 {
            return Err(StorageError::invalid_criteria(
                "page number must be greater than zero",
            ));
        }
        if self.page_size == 0 {
            return Err(StorageError::invalid_criteria(
                "page size must be greater than zero",
            ));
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
