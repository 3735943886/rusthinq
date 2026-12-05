#![cfg(feature = "bridge")]
use rusthinq_app::{
    lifecycle_storage::Storage,
    runtime::{CloudRemoval, Event, Runtime},
};
use rusthinq_lifecycle::{Action, Entry, Ledger, Step};
use rusthinq_server::{Config, Server};
use std::{
    future::Future,
    path::Path,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    sync::{broadcast, watch},
    time::timeout,
};

type Deregistering = Pin<Box<dyn Future<Output = Result<(), String>> + Send>>;
/// A bridge with a registration for `d` that LG must be told about.
struct Bridge<F> {
    quiesced: AtomicUsize,
    deregister: F,
}
impl<F: Fn(String) -> Deregistering + Send + Sync> CloudRemoval for Bridge<F> {
    fn quiesce(&self, device: &str, incarnation: Option<u64>) -> Result<bool, String> {
        assert_eq!((device, incarnation), ("d", Some(1)));
        self.quiesced.fetch_add(1, Ordering::SeqCst);
        Ok(true)
    }
    fn deregister(&self, device: String) -> Deregistering {
        (self.deregister)(device)
    }
}
fn bridge<F: Fn(String) -> Deregistering + Send + Sync>(deregister: F) -> Arc<Bridge<F>> {
    Arc::new(Bridge {
        quiesced: AtomicUsize::new(0),
        deregister,
    })
}
fn setup(path: &Path, bridge: Arc<dyn CloudRemoval>, deadline: Duration) -> (Runtime, Server) {
    let mut storage = Storage::open(path, 8).unwrap();
    storage
        .save(&Ledger {
            revision: 1,
            next_incarnation: 2,
            entries: vec![Entry {
                id: "d".into(),
                incarnation: 1,
                last_generation: 1,
            }],
        })
        .unwrap();
    let server = Server::new(Config {
        generation_floor: 1,
        ..Config::default()
    })
    .unwrap();
    let runtime = Runtime::new(storage, server.handle(), Duration::ZERO, 128)
        .unwrap()
        .with_bridge(bridge, deadline)
        .unwrap();
    (runtime, server)
}
async fn until(events: &mut broadcast::Receiver<Event>, predicate: impl Fn(&Event) -> bool) {
    timeout(Duration::from_secs(3), async {
        loop {
            if predicate(&events.recv().await.unwrap()) {
                return;
            }
        }
    })
    .await
    .unwrap();
}
fn saved_entries(path: &Path) -> usize {
    let value: serde_json::Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    value["entries"].as_array().unwrap().len()
}

#[tokio::test]
async fn deregistration_failure_preserves_device_and_explicit_retry_commits_removal() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("devices.json");
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let checkpoint = path.clone();
    let bridge = bridge(move |device| -> Deregistering {
        assert_eq!(device, "d");
        assert_eq!(saved_entries(&checkpoint), 1);
        let first = count.fetch_add(1, Ordering::SeqCst) == 0;
        Box::pin(async move {
            if first {
                Err("remote unavailable".into())
            } else {
                Ok(())
            }
        })
    });
    let (runtime, server) = setup(&path, bridge.clone(), Duration::from_secs(1));
    let handle = runtime.handle();
    let mut events = handle.subscribe();
    let (stop, stopped) = watch::channel(false);
    let task = tokio::spawn(runtime.run(stopped));
    handle.forget("d".into()).unwrap();
    until(&mut events, |event| {
        matches!(
            event,
            Event::Lifecycle(Action::ForgetFailed {
                step: Step::Deregister,
                ..
            })
        )
    })
    .await;
    assert_eq!(saved_entries(&path), 1);
    assert_eq!(handle.snapshot().len(), 1);
    handle.forget("d".into()).unwrap();
    until(&mut events, |event| {
        matches!(event, Event::Lifecycle(Action::Removed { .. }))
    })
    .await;
    assert_eq!(saved_entries(&path), 0);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(bridge.quiesced.load(Ordering::SeqCst), 2);
    server.shutdown().await;
    stop.send_replace(true);
    task.await.unwrap().unwrap();
}

struct Dropped(Arc<AtomicUsize>);
impl Drop for Dropped {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[tokio::test]
async fn deregistration_timeout_cancels_future_and_never_confirms_removal() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("devices.json");
    let dropped = Arc::new(AtomicUsize::new(0));
    let observer = dropped.clone();
    let bridge = bridge(move |_| -> Deregistering {
        let dropped = observer.clone();
        Box::pin(async move {
            let _guard = Dropped(dropped);
            std::future::pending::<Result<(), String>>().await
        })
    });
    let (runtime, server) = setup(&path, bridge, Duration::from_millis(20));
    let handle = runtime.handle();
    let mut events = handle.subscribe();
    let (stop, stopped) = watch::channel(false);
    let task = tokio::spawn(runtime.run(stopped));
    handle.forget("d".into()).unwrap();
    until(&mut events, |event| {
        matches!(
            event,
            Event::Lifecycle(Action::ForgetFailed {
                step: Step::Deregister,
                ..
            })
        )
    })
    .await;
    assert_eq!(dropped.load(Ordering::SeqCst), 1);
    assert_eq!(saved_entries(&path), 1);
    server.shutdown().await;
    stop.send_replace(true);
    task.await.unwrap().unwrap();
}
