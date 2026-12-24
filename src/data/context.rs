use std::sync::{Arc, RwLock};

use chrono::{NaiveDateTime, Timelike};
use serde::{Deserialize, Serialize};

use crate::model::{TenantId, UserId};

use super::encryption::EncryptionService;
use super::internal_id::{IdGenerator, SnowflakeIdGenerator};

/// Minimal principal context. It is intentionally not backed by an authentication system.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Principal {
    #[serde(default)]
    pub tenant_id: TenantId,
    #[serde(default)]
    pub user_id: Option<UserId>,
    #[serde(default)]
    pub user_name: Option<String>,
    #[serde(default)]
    pub role: Option<String>,
}

impl Principal {
    pub fn new(tenant_id: impl Into<TenantId>) -> Self {
        Self {
            tenant_id: tenant_id.into(),
            user_id: None,
            user_name: None,
            role: None,
        }
    }

    pub fn with_user(mut self, user_id: impl Into<UserId>, user_name: impl Into<String>) -> Self {
        self.user_id = Some(user_id.into());
        self.user_name = Some(user_name.into());
        self
    }

    pub fn actor_id(&self) -> Option<String> {
        self.user_id.as_ref().map(|id| id.to_string())
    }
}

pub trait Clock: Send + Sync {
    fn now(&self) -> NaiveDateTime;
}

#[derive(Clone, Debug, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> NaiveDateTime {
        let now = chrono::Local::now().naive_local();
        now.with_nanosecond(0).unwrap_or(now)
    }
}

#[derive(Debug)]
pub struct FixedClock {
    now: RwLock<NaiveDateTime>,
}

impl FixedClock {
    pub fn new(now: NaiveDateTime) -> Self {
        Self {
            now: RwLock::new(now),
        }
    }

    pub fn set(&self, now: NaiveDateTime) {
        let mut guard = self.now.write().expect("fixed clock lock poisoned");
        *guard = now;
    }

    pub fn advance_seconds(&self, seconds: i64) {
        let mut guard = self.now.write().expect("fixed clock lock poisoned");
        *guard += chrono::Duration::seconds(seconds);
    }
}

impl Clock for FixedClock {
    fn now(&self) -> NaiveDateTime {
        *self.now.read().expect("fixed clock lock poisoned")
    }
}

#[derive(Clone)]
pub struct DataContext {
    pub principal: Principal,
    pub encryption: Arc<EncryptionService>,
    pub ids: Arc<dyn IdGenerator>,
    pub clock: Arc<dyn Clock>,
}

impl DataContext {
    pub fn new(principal: Principal) -> Self {
        let ids = SnowflakeIdGenerator::new(0, 0)
            .map(|generator| Arc::new(generator) as Arc<dyn IdGenerator>)
            .unwrap_or_else(|_| Arc::new(super::internal_id::SequenceIdGenerator::new(1)));
        Self {
            principal,
            encryption: Arc::new(EncryptionService::default()),
            ids,
            clock: Arc::new(SystemClock),
        }
    }

    pub fn with_encryption(mut self, encryption: Arc<EncryptionService>) -> Self {
        self.encryption = encryption;
        self
    }

    pub fn with_ids(mut self, ids: Arc<dyn IdGenerator>) -> Self {
        self.ids = ids;
        self
    }

    pub fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = clock;
        self
    }

    pub fn with_principal(mut self, principal: Principal) -> Self {
        self.principal = principal;
        self
    }

    pub fn tenant_id(&self) -> &TenantId {
        &self.principal.tenant_id
    }
}

impl Default for DataContext {
    fn default() -> Self {
        Self::new(Principal::default())
    }
}
