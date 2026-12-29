// SPDX-License-Identifier: Apache-2.0

use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Debug)]
struct Counting {
    calls: Arc<AtomicUsize>,
    success: usize,
}

impl ProvideCredentials for Counting {
    fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
    where
        Self: 'a,
    {
        future::ProvideCredentials::new(async move {
            let attempt = self.calls.fetch_add(1, Ordering::SeqCst);
            tokio::task::yield_now().await;
            if attempt >= self.success {
                return Err(CredentialsError::not_loaded_no_source());
            }
            Ok(Credentials::new(
                "selected",
                "test",
                Some("token".into()),
                None,
                "test",
            ))
        })
    }
}

fn candidate(success: usize) -> (SharedCredentialsProvider, Arc<AtomicUsize>) {
    let calls = Arc::new(AtomicUsize::new(0));
    (
        SharedCredentialsProvider::new(Counting {
            calls: calls.clone(),
            success,
        }),
        calls,
    )
}

#[tokio::test]
async fn concurrent_first_use_selects_once_and_never_reselects_after_expiry() {
    let (missing, first) = candidate(0);
    let (selected, second) = candidate(1);
    let (other, last) = candidate(1);
    let identity = AwsIdentity::new(vec![missing, selected, other], IdentityError::Lookup);
    let (a, b) = tokio::join!(identity.credentials(), identity.credentials());
    assert_eq!(a.unwrap().access_key_id(), "selected");
    assert_eq!(b.unwrap().session_token(), Some("token"));
    assert_eq!(second.load(Ordering::SeqCst), 1);
    let set_expiry = async |time| {
        let mut state = identity.0.state.lock().await;
        *state.current.as_mut().unwrap().1.expiry_mut() = Some(time);
    };
    set_expiry(SystemTime::now() + Duration::from_secs(8)).await;
    assert_eq!(
        identity.credentials().await.unwrap().access_key_id(),
        "selected"
    );
    set_expiry(SystemTime::UNIX_EPOCH).await;
    assert_eq!(
        identity.credentials().await.unwrap_err(),
        IdentityError::Refresh
    );
    assert_eq!(first.load(Ordering::SeqCst), 1);
    assert_eq!(second.load(Ordering::SeqCst), 3);
    assert_eq!(last.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn canceling_one_waiter_does_not_restart_the_load() {
    let (source, calls) = candidate(1);
    let identity = AwsIdentity::new(vec![source], IdentityError::Lookup);
    {
        let mut waiting = Box::pin(identity.credentials());
        assert!(futures::poll!(waiting.as_mut()).is_pending());
    }
    assert!(identity.credentials().await.unwrap().expiry().is_none());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}
