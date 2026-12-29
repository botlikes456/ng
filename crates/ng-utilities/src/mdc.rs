use std::cell::RefCell;
use std::collections::HashMap;
use std::future::Future;

use tokio::task_local;

task_local! {
    static TASK_MDC: RefCell<HashMap<String, String>>;
}

thread_local! {
    static THREAD_MDC: RefCell<HashMap<String, String>> = RefCell::new(HashMap::new());
}

fn update_task_mdc(f: impl FnOnce(&mut HashMap<String, String>)) -> Option<()> {
    TASK_MDC
        .try_with(|cell| {
            f(&mut cell.borrow_mut());
        })
        .ok()
}

fn update_thread_mdc(f: impl FnOnce(&mut HashMap<String, String>)) {
    THREAD_MDC.with(|cell| {
        f(&mut cell.borrow_mut());
    });
}

pub fn mdc_put(key: &str, value: &str) {
    let update = |map: &mut HashMap<String, String>| {
        map.insert(key.to_string(), value.to_string());
    };
    if update_task_mdc(update).is_none() {
        update_thread_mdc(update);
    }
}

pub fn mdc_get(key: &str) -> Option<String> {
    match TASK_MDC.try_with(|cell| cell.borrow().get(key).cloned()) {
        Ok(value) => value,
        Err(_) => THREAD_MDC.with(|cell| cell.borrow().get(key).cloned()),
    }
}

pub fn mdc_remove(key: &str) {
    let update = |map: &mut HashMap<String, String>| {
        map.remove(key);
    };
    if update_task_mdc(update).is_none() {
        update_thread_mdc(update);
    }
}

pub fn mdc_clear() {
    let update = |map: &mut HashMap<String, String>| {
        map.clear();
    };
    if update_task_mdc(update).is_none() {
        update_thread_mdc(update);
    }
}

/// Runs a future with a fresh task-local MDC context.
pub fn mdc_scope<F: Future>(future: F) -> impl Future<Output = F::Output> {
    TASK_MDC.scope(RefCell::new(HashMap::new()), future)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn thread_local_fallback_tracks_values() {
        mdc_clear();
        assert_eq!(mdc_get("tenant"), None);
        mdc_put("tenant", "t1");
        assert_eq!(mdc_get("tenant").as_deref(), Some("t1"));
        mdc_remove("tenant");
        assert_eq!(mdc_get("tenant"), None);
        mdc_put("a", "1");
        mdc_clear();
        assert_eq!(mdc_get("a"), None);
    }

    #[tokio::test]
    async fn task_scope_isolates_concurrent_contexts() {
        mdc_put("thread", "value");

        let first = mdc_scope(async {
            mdc_put("tenant", "t1");
            tokio::task::yield_now().await;
            (mdc_get("tenant"), mdc_get("thread"))
        });
        let second = mdc_scope(async {
            mdc_put("tenant", "t2");
            mdc_remove("missing");
            tokio::task::yield_now().await;
            mdc_get("tenant")
        });
        let (first, second) = tokio::join!(first, second);
        assert_eq!(first, (Some("t1".to_string()), None));
        assert_eq!(second, Some("t2".to_string()));

        let cleared = mdc_scope(async {
            mdc_put("x", "1");
            mdc_clear();
            mdc_get("x")
        })
        .await;
        assert_eq!(cleared, None);

        // Thread-local fallback remains untouched by task-scoped updates.
        assert_eq!(mdc_get("thread").as_deref(), Some("value"));
        mdc_clear();
    }
}
