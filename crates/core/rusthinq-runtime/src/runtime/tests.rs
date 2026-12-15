//! Table of semantics from `docs/sans-io-runtime.md`, against a host that records its calls
//! and hands out job results when told. Scripts are not run: outcomes are written here.
use super::*;
use crate::{Callbacks, DataEncoding};
use rusthinq_scripting::{Limits, Output};

#[derive(Default)]
struct Fake {
    sessions: Vec<SessionId>,
    jobs: VecDeque<Job>,
    /// Everything the runtime did, in order.
    log: Vec<String>,
    replies: BTreeMap<Token, Reply>,
    refuse_publish: bool,
    refuse_send: bool,
    refuse_jobs: bool,
    unwanted: bool,
    budget: (u64, u64),
    token: Token,
}
impl Fake {
    fn note(&mut self, line: impl Into<String>) {
        self.log.push(line.into());
    }
    fn take(&mut self) -> Vec<String> {
        std::mem::take(&mut self.log)
    }
}
fn name(job: &Job) -> String {
    match job {
        Job::Store(_) => "store".into(),
        Job::CloseAndWait { session, .. } => format!("close_and_wait {}", session.generation),
        Job::Deregister { .. } => "deregister".into(),
        Job::Prepare { driver, .. } => format!("prepare {} {}", driver.device, driver.model),
        Job::PrepareReload { driver, .. } => format!("prepare_reload {}", driver.device),
        Job::Attach { device, .. } => format!("attach {device}"),
        Job::Invoke {
            function, input, ..
        } => format!("invoke {function} {input}"),
        Job::Reload { .. } => "reload".into(),
        Job::Retire { .. } => "retire".into(),
    }
}
impl Host for Fake {
    fn sessions(&self) -> Vec<SessionId> {
        self.sessions.clone()
    }
    fn protocol(&self, id: &SessionId) -> Result<Protocol, Reject> {
        if self.sessions.contains(id) {
            Ok(Protocol::ThinQ2)
        } else {
            Err(Reject::StaleSession)
        }
    }
    fn send(&mut self, id: &SessionId, payload: &[u8]) -> Result<Token, Reject> {
        if self.refuse_send || !self.sessions.contains(id) {
            return Err(Reject::StaleSession);
        }
        self.note(format!("send {}", String::from_utf8_lossy(payload)));
        self.token += 1;
        Ok(1000 + self.token)
    }
    fn close(&mut self, id: &SessionId) {
        self.sessions.retain(|session| session != id);
        self.note(format!("close {} {}", id.device, id.generation));
    }
    fn generation_budget(&self) -> (u64, u64) {
        self.budget
    }
    fn extend_generations(&mut self, floor: u64, ceiling: u64) -> Result<(), Reject> {
        self.note(format!("extend {floor} {ceiling}"));
        self.budget.1 = ceiling;
        Ok(())
    }
    fn publish(&mut self, ctx: &Context, payload: String, retired: bool) -> Result<(), String> {
        // Live output only ever comes from the session the registry holds.
        assert!(
            retired
                || self.sessions.contains(&SessionId {
                    device: ctx.device.clone(),
                    generation: ctx.session.generation,
                }),
            "stale output {payload} of {ctx:?}"
        );
        if self.refuse_publish {
            return Err("sink".into());
        }
        self.note(format!(
            "publish {payload} {}{}",
            ctx.generation,
            if retired { " retired" } else { "" }
        ));
        Ok(())
    }
    fn emit(&mut self, event: Event) {
        let line = match event {
            Event::Rejected { device, reason } => format!("rejected {device}: {reason}"),
            Event::Lifecycle(action) => match action {
                Action::Online { id, .. } => format!("online {id}"),
                Action::Offline { id, .. } => format!("offline {id}"),
                Action::Removed { id, .. } => format!("removed {id}"),
                _ => return,
            },
            Event::ScriptExecuted { sequence, .. } => format!("executed {sequence}"),
            Event::ScriptStopped { .. } => "script_stopped".into(),
            Event::ScriptDelivery { .. } => "delivery".into(),
            Event::Lost { transport_events } => format!("lost {transport_events}"),
            Event::GenerationExtended { ceiling } => format!("extended {ceiling}"),
            Event::GenerationRefillFailed { .. } => "refill_failed".into(),
            Event::MetadataStored => "metadata_stored".into(),
            Event::Transport(TransportEvent::Data(_, data)) => {
                format!("data {}", String::from_utf8_lossy(&data))
            }
            _ => return,
        };
        self.note(line);
    }
    fn changed(&mut self, change: Change<'_>) {
        let line = match change {
            Change::Devices(_) => "~devices",
            Change::Durable(_) => "~durable",
            Change::Scripts(_) => "~scripts",
            Change::Retired(_) => "~retired",
            _ => return,
        };
        self.note(line);
    }
    fn start(&mut self, job: Job) -> Result<(), Refused> {
        if self.refuse_jobs {
            return Err(Refused::Other("full".into()));
        }
        self.note(format!("job {}", name(&job)));
        if let Job::CloseAndWait { session, .. } = &job {
            self.sessions.retain(|open| open != session);
        }
        if !matches!(job, Job::Attach { .. }) {
            self.jobs.push_back(job);
        }
        Ok(())
    }
    fn request_stop(&mut self, binding: u64) {
        self.note(format!("request_stop {binding}"));
    }
    fn wanted(&self, _: Token) -> bool {
        !self.unwanted
    }
    fn resolve(&mut self, request: Token, reply: Reply) {
        assert!(
            self.replies.insert(request, reply).is_none(),
            "request {request} resolved twice"
        );
    }
    fn quiesce(&mut self, id: &str, _: Option<u64>) -> Result<bool, String> {
        if id == "paired" {
            return Err("pending pairing outcome; unpair before forget".into());
        }
        Ok(id == "bridged")
    }
}
fn compiled() -> Box<Compiled> {
    Box::new(Compiled::new("", Limits::default(), true).unwrap())
}
/// The result a host would return for a job.
fn finish(job: Job) -> Input {
    let outcome = |generation| Outcome {
        generation,
        outputs: vec![],
        error: None,
    };
    match job {
        Job::Store(_) => Input::Stored(Ok(())),
        Job::CloseAndWait { step, .. } | Job::Deregister { step } => Input::Step {
            step,
            result: Ok(()),
        },
        Job::Prepare { session, driver } => Input::Prepared {
            device: driver.device,
            session,
            model: driver.model,
            result: Ok(compiled()),
        },
        Job::PrepareReload { request, .. } => Input::ReloadPrepared {
            request,
            result: Ok(compiled()),
        },
        Job::Invoke {
            sequence,
            generation,
            ..
        } => Input::Invoked {
            sequence,
            result: Ok(outcome(generation)),
        },
        Job::Reload {
            binding,
            generation,
            ..
        } => Input::Reloaded {
            binding,
            result: Ok(Reloaded {
                generation: generation + 1,
                state_kept: true,
            }),
        },
        Job::Retire { binding } => Input::Retired {
            binding,
            result: Ok(None),
        },
        Job::Attach { .. } => unreachable!("attach has no result"),
    }
}
struct Rig {
    runtime: Runtime,
    host: Fake,
    now: Now,
}
impl Rig {
    fn new() -> Self {
        Self::with(|_| {})
    }
    fn with(configure: impl FnOnce(&mut Config)) -> Self {
        let mut config = Config {
            grace: Duration::from_secs(10),
            event_capacity: 8,
            message_seed: 1,
            refill: None,
            scripts: Some(4),
            drivers: Some(BTreeMap::new()),
            consumer: true,
        };
        configure(&mut config);
        let now = Now::default();
        let store = Store::open(None, 4).unwrap();
        Self {
            runtime: Runtime::new(config, store, now).unwrap(),
            host: Fake {
                budget: (0, u64::MAX),
                ..Fake::default()
            },
            now,
        }
    }
    fn input(&mut self, input: Input) {
        self.runtime.input(&mut self.host, input, self.now);
    }
    fn advance(&mut self, time: Duration) {
        self.now.mono += time;
        self.input(Input::Tick);
    }
    fn session(&mut self, device: &str, generation: u64) -> SessionId {
        let id = SessionId {
            device: device.into(),
            generation,
        };
        self.host
            .sessions
            .retain(|session| session.device != device);
        self.host.sessions.push(id.clone());
        id
    }
    fn up(&mut self, device: &str, generation: u64) -> SessionId {
        let id = self.session(device, generation);
        self.input(Input::Transport(TransportEvent::Up(id.clone())));
        id
    }
    fn down(&mut self, id: &SessionId) {
        self.host.sessions.retain(|session| session != id);
        self.input(Input::Transport(TransportEvent::Down(
            id.clone(),
            rusthinq_broker::Disconnect::Eof,
        )));
    }
    fn ready(&mut self, id: &SessionId) {
        self.input(Input::Transport(TransportEvent::Ready(
            id.clone(),
            serde_json::json!({"kind": "MODEL"}),
        )));
    }
    fn data(&mut self, id: &SessionId, data: &str) {
        self.input(Input::Transport(TransportEvent::Data(
            id.clone(),
            data.into(),
        )));
    }
    /// Finish the first queued job of this kind.
    fn job(&mut self, prefix: &str) -> Job {
        let found = self
            .host
            .jobs
            .iter()
            .position(|job| name(job).starts_with(prefix))
            .unwrap_or_else(|| panic!("no job {prefix}"));
        self.host.jobs.remove(found).unwrap()
    }
    fn done(&mut self, prefix: &str) {
        let input = finish(self.job(prefix));
        self.input(input);
    }
    /// Finish everything, in order.
    fn drain(&mut self) {
        while let Some(job) = self.host.jobs.pop_front() {
            self.input(finish(job));
        }
    }
    fn invoked(&mut self, prefix: &str, outputs: Vec<Output>) {
        let Job::Invoke {
            sequence,
            generation,
            ..
        } = self.job(prefix)
        else {
            panic!("not a call")
        };
        self.input(Input::Invoked {
            sequence,
            result: Ok(Outcome {
                generation,
                outputs,
                error: None,
            }),
        });
    }
    /// A device with its driver attached and initialized, and nothing pending.
    fn attached(&mut self, device: &str, generation: u64) -> SessionId {
        let id = self.up(device, generation);
        self.ready(&id);
        self.drain();
        assert_eq!(self.key(device).generation, generation);
        assert!(self.runtime.scripts.generation(device).is_some());
        self.host.take();
        id
    }
    fn key(&self, device: &str) -> SessionKey {
        self.runtime.device(device).unwrap().session.unwrap()
    }
    fn request(&mut self, token: Token, request: Request) {
        self.input(Input::Request(token, request));
    }
    fn invoke(&mut self, token: Token, device: &str, input: &str) {
        let generation = self.runtime.scripts.generation(device).unwrap_or(1);
        let session = self.key(device);
        self.request(
            token,
            Request::Invoke {
                device: device.into(),
                session,
                generation,
                function: "call".into(),
                input: input.into(),
            },
        );
    }
    fn reload(&mut self, token: Token, device: &str) {
        let generation = self.runtime.scripts.generation(device).unwrap_or(1);
        let session = self.key(device);
        self.request(
            token,
            Request::PrepareReload {
                device: device.into(),
                session,
                generation,
            },
        );
    }
    fn at(log: &[String], line: &str) -> usize {
        log.iter()
            .position(|entry| entry.starts_with(line))
            .unwrap_or_else(|| panic!("no {line} in {log:#?}"))
    }
}
fn publish(text: &str) -> Output {
    Output::Publish(text.into())
}
fn timer(name: &str, after_ms: u64) -> Output {
    Output::Timer {
        name: name.into(),
        after_ms: Some(after_ms),
    }
}

// 1, 5
#[test]
fn state_precedes_output_and_initialization_precedes_input() {
    let mut rig = Rig::new();
    let id = rig.up("d", 1);
    let log = rig.host.take();
    assert!(Rig::at(&log, "~devices") < Rig::at(&log, "online d"));
    rig.ready(&id);
    rig.data(&id, "one");
    rig.data(&id, "two");
    rig.done("prepare");
    let log = rig.host.take();
    let order = [
        "job attach",
        "~scripts",
        "job invoke __init",
        "job invoke __data 6f6e65",
    ];
    for pair in order.windows(2) {
        assert!(Rig::at(&log, pair[0]) < Rig::at(&log, pair[1]), "{log:#?}");
    }
    assert!(Rig::at(&log, "job invoke __data 6f6e65") < Rig::at(&log, "job invoke __data 74776f"));
    let Job::Invoke { sequence, .. } = rig.job("invoke __init") else {
        unreachable!()
    };
    rig.input(Input::Invoked {
        sequence,
        result: Ok(Outcome {
            generation: 1,
            outputs: vec![publish("a")],
            error: Some(Error::Execution("late".into())),
        }),
    });
    let log = rig.host.take();
    assert_eq!(
        log,
        [
            "executed 1",
            "~scripts",
            "publish a 1",
            "rejected d: script: Execution(\"late\")",
        ]
    );
}

// 2
#[test]
fn a_replaced_session_is_noticed_before_its_event() {
    let mut rig = Rig::new();
    rig.attached("d", 1);
    rig.invoke(1, "d", "x");
    rig.session("d", 2);
    rig.invoked("invoke call", vec![publish("stale")]);
    let log = rig.host.take();
    assert!(
        !log.iter().any(|line| line.starts_with("publish")),
        "{log:#?}"
    );
    assert!(log.contains(&"rejected d: script: Stale".into()));
    assert_eq!(rig.key("d").generation, 2);
}
#[test]
fn stale_removing_and_excess_sessions_are_closed() {
    let mut rig = Rig::new();
    for (device, generation) in [("a", 1), ("b", 2), ("c", 3), ("d", 4)] {
        rig.up(device, generation);
    }
    rig.up("e", 5);
    assert!(rig.host.take().contains(&"close e 5".into()));
    rig.up("a", 6);
    let stale = SessionId {
        device: "a".into(),
        generation: 5,
    };
    rig.input(Input::Transport(TransportEvent::Up(stale)));
    assert!(rig.host.take().contains(&"close a 5".into()));
    rig.input(Input::Forget("b".into()));
    rig.host.take();
    rig.up("b", 7);
    assert!(rig.host.take().contains(&"close b 7".into()));
}

// 3, 4
#[test]
fn results_are_released_in_admission_order_per_device() {
    let mut rig = Rig::new();
    rig.attached("d", 1);
    rig.attached("e", 2);
    rig.invoke(1, "d", "one");
    rig.invoke(2, "d", "two");
    rig.invoke(3, "e", "other");
    rig.host.take();
    rig.invoked("invoke call two", vec![publish("2")]);
    assert!(rig.host.take().is_empty());
    rig.invoked("invoke call other", vec![publish("3")]);
    assert!(rig.host.take().contains(&"publish 3 1".into()));
    rig.invoked("invoke call one", vec![publish("1")]);
    let log = rig.host.take();
    assert!(Rig::at(&log, "publish 1") < Rig::at(&log, "publish 2"));
}
#[test]
fn a_held_result_keeps_its_place_in_the_budget() {
    let mut rig = Rig::new();
    rig.attached("d", 1);
    for call in 0..8 {
        rig.invoke(call, "d", &format!("c{call}"));
    }
    rig.invoked("invoke call c7", vec![]);
    rig.invoke(100, "d", "over");
    assert_eq!(rig.host.replies[&100], Reply::Invoke(Err(Error::Busy)));
    rig.invoked("invoke call c0", vec![]);
    rig.invoke(101, "d", "fits");
    assert!(matches!(rig.host.replies[&101], Reply::Invoke(Ok(_))));
}
#[test]
fn an_output_error_stops_the_rest_of_that_call() {
    let mut rig = Rig::new();
    rig.attached("d", 1);
    rig.invoke(1, "d", "x");
    rig.host.refuse_send = true;
    rig.invoked(
        "invoke call",
        vec![publish("a"), Output::Send("s".into()), publish("b")],
    );
    let log = rig.host.take();
    assert!(log.contains(&"publish a 1".into()));
    assert!(!log.contains(&"publish b 1".into()));
    rig.invoke(2, "d", "y");
    rig.host.refuse_publish = true;
    rig.invoked("invoke call", vec![publish("c"), timer("t", 1)]);
    assert_eq!(rig.runtime.next_deadline(), None);
}
#[test]
fn deliveries_are_bounded_and_reported_for_their_script() {
    let mut rig = Rig::new();
    rig.attached("d", 1);
    rig.invoke(1, "d", "x");
    rig.invoked(
        "invoke call",
        (0..9).map(|n| Output::Send(n.to_string())).collect(),
    );
    let log = rig.host.take();
    assert_eq!(log.iter().filter(|l| l.starts_with("send")).count(), 8);
    assert!(log.iter().any(|l| l.contains("delivery capacity exceeded")));
    for _ in 0..2 {
        rig.input(Input::Delivered {
            token: 1001,
            delivery: Delivery::Sent,
        });
    }
    assert_eq!(rig.host.take(), ["delivery"]);
}

// 6
#[test]
fn preparation_is_limited_retried_and_swept() {
    let mut rig = Rig::new();
    let ids: Vec<_> = [("a", 1), ("b", 2), ("c", 3)]
        .map(|(device, generation)| rig.up(device, generation))
        .into();
    for id in &ids {
        rig.ready(id);
    }
    let started = |rig: &mut Rig| {
        let log = rig.host.take();
        log.iter().filter(|l| l.starts_with("job prepare")).count()
    };
    assert_eq!(started(&mut rig), 2);
    let session = rig.key("a");
    rig.job("prepare a");
    rig.input(Input::Prepared {
        device: "a".into(),
        session,
        model: "MODEL".into(),
        result: Err(Error::Compile("no driver".into())),
    });
    // The third device is tried when a place is free; the failed one is not tried again.
    assert_eq!(started(&mut rig), 1);
    rig.data(&ids[0], "dropped");
    rig.ready(&ids[0]);
    assert_eq!(started(&mut rig), 0);
    let retry = |token| {
        (
            token,
            Request::RetryPreparation {
                device: "a".into(),
                session,
            },
        )
    };
    let (token, request) = retry(1);
    rig.request(token, request);
    assert_eq!(
        rig.host.replies[&1],
        Reply::RetryPreparation(Err(Error::Busy))
    );
    rig.done("prepare b");
    let (token, request) = retry(2);
    rig.request(token, request);
    assert_eq!(rig.host.replies[&2], Reply::RetryPreparation(Ok(())));
    rig.host.take();
    rig.done("prepare a");
    let log = rig.host.take();
    assert!(
        !log.iter().any(|l| l.starts_with("job invoke __data")),
        "{log:#?}"
    );
}
#[test]
fn a_prepared_driver_waits_for_the_pending_retirement() {
    let mut rig = Rig::new();
    rig.attached("d", 1);
    let id = rig.up("d", 2);
    rig.ready(&id);
    rig.done("prepare");
    let log = rig.host.take();
    assert!(Rig::at(&log, "request_stop") < Rig::at(&log, "job retire"));
    assert!(!log.contains(&"job attach d".into()));
    rig.done("retire");
    assert!(rig.host.take().contains(&"job attach d".into()));
}
#[test]
fn a_stale_preparation_attaches_nothing() {
    let mut rig = Rig::new();
    let id = rig.up("d", 1);
    rig.ready(&id);
    let old = finish(rig.job("prepare"));
    rig.up("d", 2);
    rig.host.take();
    rig.input(old);
    assert!(!rig.host.take().contains(&"job attach d".into()));
}

// 7
#[test]
fn a_reload_holds_every_other_input() {
    let mut rig = Rig::new();
    let id = rig.attached("d", 1);
    rig.reload(1, "d");
    rig.done("prepare_reload");
    assert_eq!(rig.host.take().last().unwrap(), "job reload");
    rig.data(&id, "held");
    rig.invoke(2, "d", "held");
    rig.up("e", 5);
    assert!(rig.host.take().is_empty());
    rig.done("reload");
    let log = rig.host.take();
    let order = ["job invoke __init", "job invoke __data", "data held"];
    for pair in order.windows(2) {
        assert!(Rig::at(&log, pair[0]) < Rig::at(&log, pair[1]), "{log:#?}");
    }
    assert!(log.contains(&"online e".into()));
    assert_eq!(rig.host.replies[&1], Reply::Reload(Ok(2)));
    // Captured the generation before the reload.
    assert_eq!(rig.host.replies[&2], Reply::Invoke(Err(Error::Stale)));
}
#[test]
fn a_supplied_reload_initializes_only_a_driver() {
    for initialize in [true, false] {
        let mut rig = Rig::new();
        rig.attached("d", 1);
        let session = rig.key("d");
        rig.request(
            1,
            Request::Reload {
                device: "d".into(),
                session,
                generation: 1,
                compiled: compiled(),
                initialize,
            },
        );
        rig.done("reload");
        assert_eq!(rig.host.replies[&1], Reply::Reload(Ok(2)));
        let log = rig.host.take();
        assert_eq!(log.contains(&"job invoke __init ".into()), initialize);
    }
}
#[test]
fn held_events_overflow_into_one_loss_and_a_reconcile() {
    let mut rig = Rig::new();
    let id = rig.attached("d", 1);
    rig.reload(1, "d");
    rig.done("prepare_reload");
    for _ in 0..10 {
        rig.data(&id, "x");
    }
    rig.session("e", 9);
    for token in 10..20 {
        rig.invoke(token, "d", "x");
    }
    assert_eq!(rig.host.replies[&18], Reply::Invoke(Err(Error::Busy)));
    rig.host.take();
    rig.done("reload");
    let log = rig.host.take();
    assert!(log.contains(&"lost 10".into()), "{log:#?}");
    assert!(!log.iter().any(|l| l.starts_with("data")));
    assert!(log.contains(&"online e".into()));
}
#[test]
fn a_stop_or_a_lost_session_during_a_reload_resolves_it() {
    let mut rig = Rig::new();
    rig.attached("d", 1);
    rig.reload(1, "d");
    rig.done("prepare_reload");
    rig.input(Input::Stop);
    rig.done("reload");
    assert_eq!(rig.host.replies[&1], Reply::Reload(Err(Error::Stopped)));
    rig.drain();
    assert!(rig.runtime.stopped());

    let mut rig = Rig::new();
    rig.attached("d", 1);
    rig.reload(1, "d");
    rig.done("prepare_reload");
    rig.session("d", 2);
    rig.done("reload");
    assert_eq!(rig.host.replies[&1], Reply::Reload(Err(Error::Stale)));
}

// 8
#[test]
fn timers_follow_the_session_and_the_generation() {
    let mut rig = Rig::new();
    rig.attached("d", 1);
    let arm = |rig: &mut Rig, token| {
        rig.invoke(token, "d", "arm");
        rig.invoked("invoke call arm", vec![timer("t", 500)]);
        rig.host.take();
    };
    arm(&mut rig, 1);
    assert!(rig.runtime.next_deadline().is_some());
    rig.advance(Duration::from_millis(499));
    assert!(!rig.host.take().iter().any(|l| l.contains("__timer")));
    rig.advance(Duration::from_millis(1));
    assert!(rig.host.take().contains(&"job invoke __timer t".into()));
    rig.drain();
    // Kept across a reload that keeps the state, dropped with the session.
    arm(&mut rig, 2);
    rig.reload(3, "d");
    rig.drain();
    rig.host.take();
    rig.advance(Duration::from_millis(500));
    assert!(rig.host.take().contains(&"job invoke __timer t".into()));
    rig.drain();
    arm(&mut rig, 4);
    rig.up("d", 2);
    assert_eq!(rig.runtime.next_deadline(), None);
}
#[test]
fn a_device_has_at_most_64_timers() {
    let mut rig = Rig::new();
    rig.attached("d", 1);
    rig.invoke(1, "d", "x");
    rig.invoked(
        "invoke call",
        (0..65).map(|n| timer(&n.to_string(), 5)).collect(),
    );
    assert!(
        rig.host
            .take()
            .iter()
            .any(|l| l.contains("timer capacity exceeded"))
    );
}

// 9
fn retire_with(rig: &mut Rig, outputs: Vec<Output>) {
    let Job::Retire { binding } = rig.job("retire") else {
        unreachable!()
    };
    rig.input(Input::Retired {
        binding,
        result: Ok(Some(Outcome {
            generation: 1,
            outputs,
            error: None,
        })),
    });
}
#[test]
fn drop_output_waits_for_the_offline_report() {
    let mut rig = Rig::new();
    let id = rig.attached("d", 1);
    rig.down(&id);
    retire_with(&mut rig, vec![publish("gone"), Output::Send("x".into())]);
    let log = rig.host.take();
    assert!(!log.iter().any(|l| l.starts_with("publish")));
    assert!(log.iter().any(|l| l.contains("cannot send to device")));
    rig.advance(Duration::from_secs(10));
    let log = rig.host.take();
    assert!(Rig::at(&log, "offline d") < Rig::at(&log, "publish gone 1 retired"));
}
#[test]
fn a_successor_within_grace_discards_drop_output() {
    let mut rig = Rig::new();
    let id = rig.attached("d", 1);
    rig.down(&id);
    retire_with(&mut rig, vec![publish("gone")]);
    rig.up("d", 2);
    rig.advance(Duration::from_secs(60));
    assert!(!rig.host.take().iter().any(|l| l.contains("gone")));
}
#[test]
fn retired_state_precedes_retired_output() {
    let mut rig = Rig::new();
    let id = rig.attached("d", 1);
    rig.down(&id);
    rig.advance(Duration::from_secs(10));
    rig.host.take();
    retire_with(&mut rig, vec![publish("gone")]);
    let log = rig.host.take();
    assert!(Rig::at(&log, "~retired") < Rig::at(&log, "publish gone 1 retired"));
}

// 10
#[test]
fn one_storage_job_at_a_time_and_metadata_follows_its_device() {
    let mut rig = Rig::new();
    let id = rig.up("d", 1);
    rig.ready(&id);
    rig.up("e", 2);
    let stores = |rig: &Rig| {
        rig.host
            .jobs
            .iter()
            .filter(|job| matches!(job, Job::Store(_)))
            .count()
    };
    assert_eq!(stores(&rig), 1);
    while stores(&rig) > 0 {
        assert_eq!(stores(&rig), 1);
        rig.done("store");
    }
    assert!(rig.host.take().contains(&"metadata_stored".into()));
    assert_eq!(rig.runtime.state().metadata["d"].model_name, "MODEL");
    assert_eq!(rig.runtime.state().ledger.entries.len(), 2);
}
#[test]
fn generations_are_refilled_until_a_failure() {
    let mut rig = Rig::with(|config| config.refill = Some((100, 10)));
    rig.host.budget = (95, 100);
    rig.input(Input::Admitted);
    rig.done("store");
    let log = rig.host.take();
    assert!(Rig::at(&log, "~durable") < Rig::at(&log, "extend 0 100"));
    rig.host.budget = (95, 100);
    rig.input(Input::Admitted);
    rig.job("store");
    rig.input(Input::Stored(Err(io::Error::other("disk"))));
    let log = rig.host.take();
    assert!(log.contains(&"refill_failed".into()));
    assert!(!log.iter().any(|l| l.starts_with("extend")));
    rig.input(Input::Admitted);
    assert!(rig.host.take().is_empty());
}

// 11
#[test]
fn forget_closes_deregisters_and_persists_in_order() {
    let mut rig = Rig::new();
    rig.up("bridged", 1);
    rig.drain();
    let incarnation = rig.key("bridged").incarnation;
    rig.host.take();
    rig.request(
        1,
        Request::Forget {
            id: "bridged".into(),
            incarnation,
        },
    );
    assert_eq!(rig.host.replies[&1], Reply::Forget(Ok(())));
    rig.drain();
    let log = rig.host.take();
    let order = [
        "job close_and_wait 1",
        "job deregister",
        "job store",
        "removed bridged",
    ];
    for pair in order.windows(2) {
        assert!(Rig::at(&log, pair[0]) < Rig::at(&log, pair[1]), "{log:#?}");
    }
    assert!(rig.runtime.state().ledger.entries.is_empty());
    rig.up("paired", 2);
    rig.host.take();
    rig.input(Input::Forget("paired".into()));
    let log = rig.host.take();
    assert!(log[0].contains("pending pairing outcome"), "{log:#?}");
    assert!(rig.runtime.device("paired").unwrap().removal.is_none());
}

// 13
#[test]
fn stop_joins_everything_and_publishes_held_output() {
    let mut rig = Rig::new();
    let id = rig.attached("d", 1);
    let other = rig.up("e", 2);
    rig.ready(&other);
    rig.invoke(1, "d", "late");
    rig.down(&id);
    rig.host.sessions.clear();
    rig.input(Input::Stop);
    assert!(!rig.runtime.stopped());
    rig.request(
        2,
        Request::Forget {
            id: "d".into(),
            incarnation: 1,
        },
    );
    assert_eq!(rig.host.replies[&2], Reply::Forget(Err(Reject::Stopped)));
    rig.host.take();
    rig.invoked("invoke call late", vec![publish("never")]);
    assert_eq!(rig.host.take(), ["rejected d: script: Stopped"]);
    rig.done("prepare");
    retire_with(&mut rig, vec![publish("gone")]);
    rig.drain();
    let log = rig.host.take();
    assert!(log.contains(&"publish gone 1 retired".into()), "{log:#?}");
    assert!(!log.contains(&"job attach e".into()));
    assert!(rig.runtime.stopped());
}

// 14
#[test]
fn a_refused_job_changes_nothing() {
    let mut rig = Rig::new();
    let id = rig.attached("d", 1);
    rig.host.refuse_jobs = true;
    rig.data(&id, "x");
    assert!(rig.host.take().iter().any(|l| l.starts_with("rejected d")));
    rig.host.refuse_jobs = false;
    rig.invoke(1, "d", "y");
    assert_eq!(rig.host.replies[&1], Reply::Invoke(Ok(2)));
}
#[test]
fn a_lost_script_is_prepared_again_with_the_next_session() {
    let mut rig = Rig::new();
    rig.attached("d", 1);
    rig.input(Input::WorkerLost { binding: 1 });
    assert_eq!(rig.runtime.scripts.generation("d"), None);
    let id = rig.up("d", 2);
    rig.ready(&id);
    rig.drain();
    assert_eq!(rig.runtime.scripts.generation("d"), Some(1));
}
#[test]
fn script_requests_wait_behind_an_attachment() {
    let mut rig = Rig::with(|config| config.drivers = None);
    rig.up("d", 1);
    let attach = |rig: &mut Rig, token| {
        let session = rig.key("d");
        rig.request(
            token,
            Request::Attach {
                device: "d".into(),
                session,
                compiled: compiled(),
                callbacks: Callbacks {
                    data: Some("on_data".into()),
                    data_encoding: DataEncoding::Utf8,
                    ..Callbacks::default()
                },
            },
        );
    };
    attach(&mut rig, 1);
    assert_eq!(rig.host.replies[&1], Reply::Attach(Ok(())));
    rig.up("d", 2);
    attach(&mut rig, 2);
    rig.invoke(3, "d", "x");
    assert!(!rig.host.replies.contains_key(&3));
    rig.done("retire");
    assert_eq!(rig.host.replies[&2], Reply::Attach(Ok(())));
    assert!(matches!(rig.host.replies[&3], Reply::Invoke(Ok(_))));
}
#[test]
fn an_abandoned_request_does_nothing() {
    let mut rig = Rig::new();
    rig.attached("d", 1);
    rig.host.unwanted = true;
    rig.invoke(1, "d", "x");
    rig.reload(2, "d");
    assert!(rig.host.take().is_empty());
}

/// Random inputs with job results in random order. Whatever the order: one storage job,
/// live output only from the current session (the host asserts that), retired output only through its fence, every request resolved
/// exactly once (the host asserts that), and a stop that ends.
#[test]
fn any_order_of_completions_keeps_the_invariants() {
    for seed in 1..120u64 {
        let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        let mut random = move |bound: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state % bound as u64) as usize
        };
        let mut rig = Rig::new();
        let devices = ["a", "b", "c"];
        let (mut generation, mut token, mut requests) = (0, 0, Vec::new());
        for _ in 0..150 {
            let device = devices[random(3)];
            match random(12) {
                0 => {
                    generation += 1;
                    let id = rig.up(device, generation);
                    rig.ready(&id);
                }
                1 => {
                    if let Some(id) = rig.host.sessions.iter().find(|s| s.device == device) {
                        let id = id.clone();
                        rig.down(&id);
                    }
                }
                // Replaced in the registry; the event is still on its way.
                2 => {
                    generation += 1;
                    rig.session(device, generation);
                }
                3 | 4 => {
                    if let Some(id) = rig.host.sessions.iter().find(|s| s.device == device) {
                        let id = id.clone();
                        rig.data(&id, "x");
                    }
                }
                5 | 6 => {
                    if rig
                        .runtime
                        .device(device)
                        .is_some_and(|d| d.session.is_some())
                    {
                        token += 1;
                        requests.push(token);
                        if random(3) == 0 {
                            rig.reload(token, device);
                        } else {
                            rig.invoke(token, device, "x");
                        }
                    }
                }
                7 => rig.advance(Duration::from_secs(random(15) as u64)),
                8 if random(6) == 0 => rig.input(Input::Forget(device.into())),
                _ => {
                    if rig.host.jobs.is_empty() {
                        continue;
                    }
                    let picked = random(rig.host.jobs.len());
                    let job = rig.host.jobs.remove(picked).unwrap();
                    let mut input = finish(job);
                    if let Input::Invoked {
                        sequence,
                        result: Ok(outcome),
                    } = &mut input
                    {
                        outcome.outputs = vec![publish(&sequence.to_string()), timer("t", 900)];
                    }
                    if let Input::Retired { result, .. } = &mut input {
                        *result = Ok(Some(Outcome {
                            generation: 1,
                            outputs: vec![publish("drop")],
                            error: None,
                        }));
                    }
                    rig.input(input);
                }
            }
            let stores = rig.host.jobs.iter();
            assert!(stores.filter(|job| matches!(job, Job::Store(_))).count() <= 1);
        }
        // Nothing of a retired script is published except through the retired fence.
        for line in rig.host.take() {
            if line.starts_with("publish drop") {
                assert!(line.ends_with("retired"), "seed {seed}: {line}");
            }
        }
        rig.host.sessions.clear();
        rig.input(Input::Stop);
        rig.drain();
        for id in 0..2000 {
            rig.input(Input::Delivered {
                token: id,
                delivery: Delivery::Sent,
            });
        }
        assert!(rig.runtime.stopped(), "seed {seed}");
        for token in requests {
            assert!(
                rig.host.replies.contains_key(&token),
                "seed {seed}: request {token}"
            );
        }
    }
}
