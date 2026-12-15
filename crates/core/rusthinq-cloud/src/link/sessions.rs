//! One cloud session per enabled appliance: activation, delivery, unbind and backoff.
use super::*;

pub(super) enum Session {
    Thinq2(Box<Thinq2>),
    Thinq1(Box<Thinq1>),
}
impl Session {
    pub(super) fn feed(
        &mut self,
        bytes: &[u8],
        now: Duration,
    ) -> Result<Vec<session::Output>, session::Error> {
        match self {
            Self::Thinq2(s) => s.feed(bytes, now),
            Self::Thinq1(s) => s.feed(bytes, now),
        }
    }
    pub(super) fn tick(&mut self, now: Duration) -> Result<Vec<session::Output>, session::Error> {
        match self {
            Self::Thinq2(s) => s.tick(now),
            Self::Thinq1(s) => s.tick(now),
        }
    }
    pub(super) fn delivered(
        &mut self,
        now: Duration,
    ) -> Result<Vec<session::Output>, session::Error> {
        match self {
            Self::Thinq2(s) => s.delivered(now),
            Self::Thinq1(s) => s.delivered(now),
        }
    }
    pub(super) fn next_deadline(&self) -> Duration {
        match self {
            Self::Thinq2(s) => s.next_deadline(),
            Self::Thinq1(s) => s.next_deadline(),
        }
    }
    pub(super) fn eof(&self) -> session::Error {
        match self {
            Self::Thinq2(s) => s.eof(),
            Self::Thinq1(s) => s.eof(),
        }
    }
}
pub(super) struct Up {
    pub(super) conn: u64,
    pub(super) local: Local,
    pub(super) generation: u64,
    pub(super) session: Session,
    pub(super) ready: bool,
    /// ThinQ2: bridge_state(true) on its way to the appliance.
    pub(super) activating: Option<(u64, Duration)>,
    /// A command on its way to the appliance; the session waits for it.
    pub(super) delivering: Option<(u64, Duration, Option<String>, usize)>,
    /// What the session said after the command, and what LG sent meanwhile.
    pub(super) pending: VecDeque<session::Output>,
    pub(super) held: Vec<u8>,
}
pub(super) enum State {
    Idle,
    Backoff(Duration),
    /// Until enabled again.
    Stopped,
    /// ThinQ1's setup request runs.
    Setup {
        local: Local,
        generation: u64,
    },
    Connecting {
        conn: u64,
        local: Local,
        generation: u64,
        deadline: Duration,
    },
    Up(Box<Up>),
}
pub(super) struct Link {
    pub(super) attempt: Attempt,
    pub(super) material: Material,
    pub(super) registration: Registration,
    pub(super) reconnect: Reconnect,
    pub(super) state: State,
    pub(super) connected: bool,
    pub(super) error: Option<String>,
}
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Cause {
    /// Retry after the backoff.
    Ended,
    /// Something it depends on changed: look again at once.
    Changed,
    /// Until enabled again.
    Permanent,
}

/// The LG address of a material: host and port, as the daemon's connector reads it.
pub(super) fn address(material: &Material) -> Result<(String, u16), api::Error> {
    let (endpoint, default) = match material {
        Material::ThinQ1 { rti_server, .. } => (crate::pairing::service(rti_server)?, None),
        Material::ThinQ2 { mqtt_server, .. } => (crate::pairing::service(mqtt_server)?, Some(8883)),
    };
    let host = endpoint
        .host_str()
        .ok_or(api::Error::InvalidResponse)?
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_owned();
    let port = endpoint
        .port()
        .or(default)
        .ok_or(api::Error::InvalidResponse)?;
    Ok((host, port))
}

// The flows' side of the queries.

impl Bridge {
    /// Registrations and links as the inventory says.
    pub(super) fn sync(&mut self) {
        let records = self.pairings.records();
        for record in &records {
            let device = &record.attempt.owner.device;
            let Some(material) = &record.material else {
                continue;
            };
            let registration = match self
                .registry
                .registered(device.clone(), record.attempt.owner.incarnation)
            {
                Ok((registration, _)) => registration,
                Err(error) => {
                    self.log(
                        Level::Warn,
                        Some(device),
                        "bridge registration refused",
                        json!({ "error": format!("{error:?}") }),
                    );
                    continue;
                }
            };
            if !record.enabled {
                let _ = self.registry.disable(&registration);
                if self.links.contains_key(device) {
                    self.end(device, Ok(()), Cause::Changed);
                    self.links.remove(device);
                    self.out.push(Output::Status(device.clone()));
                }
                continue;
            }
            let same = self
                .links
                .get(device)
                .is_some_and(|link| link.attempt == record.attempt);
            if !same {
                if self.links.contains_key(device) {
                    self.end(device, Ok(()), Cause::Changed);
                }
                self.links.insert(
                    device.clone(),
                    Link {
                        attempt: record.attempt.clone(),
                        material: material.clone(),
                        registration,
                        reconnect: Reconnect::default(),
                        state: State::Idle,
                        connected: false,
                        error: None,
                    },
                );
                self.out.push(Output::Status(device.clone()));
            }
        }
        let gone: Vec<String> = self
            .links
            .keys()
            .filter(|device| {
                !records.iter().any(|r| {
                    &r.attempt.owner.device == *device && r.enabled && r.material.is_some()
                })
            })
            .cloned()
            .collect();
        for device in gone {
            self.end(&device, Ok(()), Cause::Changed);
            self.links.remove(&device);
            self.out.push(Output::Status(device));
        }
        // A removed record's registration goes too.
        for status in self.registry.snapshot() {
            let device = &status.registration.device;
            if !records.iter().any(|r| &r.attempt.owner.device == device) {
                let _ = self.registry.deregistered(&status.registration);
                self.out.push(Output::Status(device.clone()));
            }
        }
        // An operation's error stays with the device: in its bridge once it has one.
        let errors = std::mem::take(&mut self.errors);
        for (device, error) in errors {
            if let Some(link) = self.links.get_mut(&device) {
                link.error.get_or_insert(error);
            } else if records.iter().any(|r| r.attempt.owner.device == device) {
                self.errors.insert(device, error);
            }
        }
        let devices: Vec<String> = self.links.keys().cloned().collect();
        for device in devices {
            self.evaluate(&device);
        }
    }
    pub(super) fn device_of(&self, conn: u64) -> Option<String> {
        self.links
            .iter()
            .find_map(|(device, link)| match &link.state {
                State::Connecting { conn: c, .. } if *c == conn => Some(device.clone()),
                State::Up(up) if up.conn == conn => Some(device.clone()),
                _ => None,
            })
    }
    /// The appliance session this link may bridge now.
    pub(super) fn local(&self, device: &str, link: &Link) -> Option<Local> {
        let appliance = self.appliances.get(device)?;
        if appliance.incarnation != link.attempt.owner.incarnation
            || appliance.removing
            || !appliance.online
        {
            return None;
        }
        let generation = appliance.session?;
        if matches!(link.material, Material::ThinQ2 { .. })
            && self.deploys.get(device).map(|(g, _)| *g) != Some(generation)
        {
            return None;
        }
        Some(generation).map(|generation| Local {
            device: device.into(),
            generation,
        })
    }
    pub(super) fn wanted(&self, link: &Link) -> bool {
        self.signed_in()
            .is_some_and(|c| c.account_identity() == Some(link.attempt.owner.account.as_str()))
    }
    pub(super) fn evaluate(&mut self, device: &str) {
        let Some(link) = self.links.get(device) else {
            return;
        };
        let wanted = self.wanted(link);
        let local = self.local(device, link);
        let current = match &link.state {
            State::Setup { local, .. } | State::Connecting { local, .. } => Some(local.clone()),
            State::Up(up) => Some(up.local.clone()),
            State::Backoff(until) if *until <= self.now.mono => {
                if let Some(link) = self.links.get_mut(device) {
                    link.state = State::Idle;
                }
                return self.evaluate(device);
            }
            State::Idle => {
                if let (true, Some(local)) = (wanted, local) {
                    self.start(device, local);
                }
                return;
            }
            State::Backoff(_) | State::Stopped => return,
        };
        if !wanted {
            // Expired or another account: look again once it is back.
            self.end(device, Ok(()), Cause::Changed);
        } else if current != local {
            self.end(device, Ok(()), Cause::Ended);
        }
    }
    pub(super) fn start(&mut self, device: &str, local: Local) {
        let Some(link) = self.links.get(device) else {
            return;
        };
        let registration = link.registration.clone();
        let material = link.material.clone();
        let _ = self
            .registry
            .registered(device.into(), registration.incarnation);
        // Stale here means the local session was replaced or closed since the snapshot:
        // wait for the appliance to change rather than ending the bridge.
        match self.registry.bind(&registration, local.clone()) {
            Ok(_) => {}
            Err(bridge::Error::Stale) => return,
            Err(error) => {
                let message = format!("{error:?}");
                if let Some(link) = self.links.get_mut(device) {
                    link.state = State::Stopped;
                    link.error = Some(message);
                }
                self.out.push(Output::Status(device.into()));
                return;
            }
        }
        let generation = self.generation;
        self.generation = self.generation.saturating_add(2);
        let appliance = self.appliances.get(device).cloned().unwrap_or_default();
        match &material {
            Material::ThinQ1 { .. } => {
                let task = appliance
                    .model
                    .as_deref()
                    .zip(appliance.device_type.as_deref().filter(|t| !t.is_empty()))
                    .ok_or(api::Error::InvalidInput)
                    .and_then(|(model, device_type)| {
                        crate::pairing::thinq1_setup(&material, device, model, device_type)
                    });
                match task {
                    Ok(task) => self.setup(device, local, generation, task),
                    Err(_) => self.failed_start(device, local, generation),
                }
            }
            // Every host connects only with material valid now: checked here, once, before
            // each connection.
            Material::ThinQ2 { .. } => {
                let check = Check::Material(material, true);
                let task = Task::new(move |io| async move { io.verify(check).await });
                self.setup(device, local, generation, task)
            }
        }
    }
    /// What must be done before connecting: [`Self::setup_done`] connects.
    fn setup(
        &mut self,
        device: &str,
        local: Local,
        generation: u64,
        task: Task<Result<(), api::Error>>,
    ) {
        if let Some(link) = self.links.get_mut(device) {
            link.state = State::Setup { local, generation };
        }
        self.setups.insert(
            device.into(),
            Running {
                task: task.map(Done::Setup),
                wait: Wait::Running,
            },
        );
        self.drive(Slot::Setup(device.into()), None);
    }
    pub(super) fn failed_start(&mut self, device: &str, local: Local, generation: u64) {
        if let Some(link) = self.links.get_mut(device) {
            link.state = State::Setup { local, generation };
        }
        self.end(
            device,
            Err("cloud owner unavailable or stale".into()),
            Cause::Ended,
        );
    }
    pub(super) fn setup_done(&mut self, device: &str, result: Result<(), api::Error>) {
        let Some(State::Setup { local, generation }) = self.links.get(device).map(|l| &l.state)
        else {
            return;
        };
        let (local, generation) = (local.clone(), *generation);
        let thinq2 = self
            .links
            .get(device)
            .is_some_and(|link| matches!(link.material, Material::ThinQ2 { .. }));
        match result {
            Ok(()) => self.connect(device, local, generation),
            // LG would refuse it: stopped until enabled again, as when it does.
            Err(_) if thinq2 => self.end(
                device,
                Err("pairing material invalid or not valid now".into()),
                Cause::Permanent,
            ),
            Err(api::Error::Http(_)) => {
                self.end(device, Err("ThinQ1 setup rejected".into()), Cause::Ended)
            }
            Err(_) => self.end(
                device,
                Err("ThinQ1 setup request failed".into()),
                Cause::Ended,
            ),
        }
    }
    pub(super) fn connect(&mut self, device: &str, local: Local, generation: u64) {
        let Some(link) = self.links.get(device) else {
            return;
        };
        let tls = match &link.material {
            Material::ThinQ1 { .. } => Tls {
                ca: None,
                certificate: None,
                key: None,
            },
            Material::ThinQ2 {
                ca_certificate,
                certificate,
                private_key,
                ..
            } => Tls {
                ca: Some(ca_certificate.clone()),
                certificate: Some(certificate.clone()),
                key: Some(private_key.clone()),
            },
        };
        let (host, port) = match address(&link.material) {
            Ok(address) => address,
            Err(_) => {
                if let Some(link) = self.links.get_mut(device) {
                    link.state = State::Setup { local, generation };
                }
                return self.end(device, Err("invalid LG address".into()), Cause::Permanent);
            }
        };
        let conn = self.next_id();
        self.out.push(Output::Connect {
            conn,
            device: device.into(),
            host,
            port,
            tls,
        });
        if let Some(link) = self.links.get_mut(device) {
            link.state = State::Connecting {
                conn,
                local,
                generation,
                deadline: self.now.mono + CONNECT,
            };
        }
    }
    pub(super) fn connected(&mut self, device: &str) {
        let Some(link) = self.links.get(device) else {
            return;
        };
        let State::Connecting {
            conn,
            local,
            generation,
            ..
        } = &link.state
        else {
            return;
        };
        let (conn, local, generation) = (*conn, local.clone(), *generation);
        let appliance = self.appliances.get(device).cloned().unwrap_or_default();
        let Some(model) = appliance.model.clone() else {
            return self.end(
                device,
                Err("cloud owner unavailable or stale".into()),
                Cause::Ended,
            );
        };
        let identity = Identity {
            device: device.into(),
            model,
        };
        let started = match &link.material {
            Material::ThinQ1 { .. } => Thinq1::start(identity, self.now.mono)
                .map(|(session, outputs)| (Session::Thinq1(Box::new(session)), outputs)),
            Material::ThinQ2 {
                pub_topic,
                prov_topic,
                sub_topic,
                ..
            } => {
                let Some(deploy) = self
                    .deploys
                    .get(device)
                    .filter(|(g, _)| *g == local.generation)
                    .map(|(_, deploy)| deploy.clone())
                else {
                    return self.end(
                        device,
                        Err("cloud owner unavailable or stale".into()),
                        Cause::Ended,
                    );
                };
                Thinq2::start(
                    MqttConfig {
                        identity,
                        publish: pub_topic.clone(),
                        provisioning: prov_topic.clone(),
                        subscribe: sub_topic.clone(),
                        deploy,
                    },
                    self.now.mono,
                )
                .map(|(session, connect)| {
                    (
                        Session::Thinq2(Box::new(session)),
                        vec![session::Output::Write(connect)],
                    )
                })
            }
        };
        match started {
            Ok((session, outputs)) => {
                if let Some(link) = self.links.get_mut(device) {
                    link.state = State::Up(Box::new(Up {
                        conn,
                        local,
                        generation,
                        session,
                        ready: false,
                        activating: None,
                        delivering: None,
                        pending: outputs.into(),
                        held: Vec::new(),
                    }));
                }
                self.perform(device);
            }
            Err(error) => self.end(device, Err(error.to_string()), Cause::Ended),
        }
    }
    pub(super) fn up(&mut self, device: &str) -> Option<&mut Up> {
        match &mut self.links.get_mut(device)?.state {
            State::Up(up) => Some(up),
            _ => None,
        }
    }
    pub(super) fn received(&mut self, device: &str, bytes: Vec<u8>) {
        let now = self.now.mono;
        let Some(up) = self.up(device) else {
            return;
        };
        if up.delivering.is_some() || !up.pending.is_empty() {
            up.held.extend_from_slice(&bytes);
            return;
        }
        match up.session.feed(&bytes, now) {
            Ok(outputs) => {
                up.pending.extend(outputs);
                self.perform(device);
            }
            Err(error) => self.end(device, Err(error.to_string()), Cause::Ended),
        }
    }
    /// Carry out what the session said, up to a command for the appliance.
    pub(super) fn perform(&mut self, device: &str) {
        loop {
            let now = self.now.mono;
            let Some(up) = self.up(device) else {
                return;
            };
            if up.delivering.is_some() {
                return;
            }
            let Some(output) = up.pending.pop_front() else {
                if up.held.is_empty() {
                    return;
                }
                let held = std::mem::take(&mut up.held);
                match up.session.feed(&held, now) {
                    Ok(outputs) => {
                        up.pending.extend(outputs);
                        continue;
                    }
                    Err(error) => return self.end(device, Err(error.to_string()), Cause::Ended),
                }
            };
            let conn = up.conn;
            match output {
                session::Output::Write(bytes) => self.out.push(Output::Write { conn, bytes }),
                session::Output::Ready => self.session_ready(device),
                session::Output::Trace(trace) => self.trace(device, trace),
                session::Output::Downlink(payload) => self.downlink(device, payload),
            }
        }
    }
    pub(super) fn session_ready(&mut self, device: &str) {
        let receipt = self.next_id();
        let now = self.now.mono;
        let Some(link) = self.links.get_mut(device) else {
            return;
        };
        let thinq2 = matches!(link.material, Material::ThinQ2 { .. });
        let State::Up(up) = &mut link.state else {
            return;
        };
        if thinq2 {
            up.activating = Some((receipt, now + ACTIVATION));
            let (local, generation) = (up.local.clone(), up.generation);
            self.out.push(Output::BridgeState {
                local,
                generation,
                active: true,
                receipt: Some(receipt),
            });
        } else {
            up.ready = true;
            link.connected = true;
            link.error = None;
            self.out.push(Output::Status(device.into()));
        }
    }
    pub(super) fn activated(&mut self, device: &str, sent: bool) {
        if !sent {
            return self.end(
                device,
                Err("cloud owner unavailable or stale".into()),
                Cause::Ended,
            );
        }
        let Some(link) = self.links.get_mut(device) else {
            return;
        };
        if let State::Up(up) = &mut link.state {
            up.activating = None;
            up.ready = true;
        }
        link.connected = true;
        link.error = None;
        self.out.push(Output::Status(device.into()));
        self.perform(device);
    }
    pub(super) fn trace(&mut self, device: &str, trace: Trace) {
        let (level, message, fields) = match trace {
            Trace::Relayed {
                cmd,
                topic,
                payload_len,
            } => (
                Level::Debug,
                "appliance message relayed to LG",
                json!({ "cmd": cmd, "topic": topic, "payload_len": payload_len }),
            ),
            Trace::NotRelayed { cmd, payload_len } => (
                Level::Warn,
                "appliance message not relayed to LG",
                json!({ "cmd": cmd, "payload_len": payload_len }),
            ),
            Trace::Received {
                cmd,
                payload_len,
                ready,
            } => (
                Level::Debug,
                "LG command received",
                json!({ "cmd": cmd, "payload_len": payload_len, "ready": ready }),
            ),
        };
        self.log(level, Some(device), message, fields);
    }
    pub(super) fn downlink(&mut self, device: &str, payload: Vec<u8>) {
        let receipt = self.next_id();
        let now = self.now.mono;
        let Some(link) = self.links.get(device) else {
            return;
        };
        let State::Up(up) = &link.state else {
            return;
        };
        let platform = match link.material {
            Material::ThinQ1 { .. } => Platform::ThinQ1,
            Material::ThinQ2 { .. } => Platform::ThinQ2,
        };
        let appliance = self.appliances.get(device);
        let driver = platform == Platform::ThinQ2
            && appliance.is_some_and(|a| a.driver && a.session == Some(up.local.generation));
        let (local, generation, ready) = (up.local.clone(), up.generation, up.ready);
        let cmd = bridge::command_name(&payload);
        let length = payload.len();
        let output = match bridge::downlink(platform, ready, driver, &payload) {
            // A device with a driver gets its acks from the driver (aabb_common's ack), as
            // upstream rethink does.
            Downlink::Withheld => {
                self.log(
                    Level::Debug,
                    Some(device),
                    "LG ack withheld; the driver acks this device",
                    json!({}),
                );
                return self.command_delivered_now(device);
            }
            Downlink::Thinq1 => {
                let checked = self
                    .registry
                    .bound(&link.registration, &local)
                    .and_then(|()| self.registry.thinq1_payload(&link.registration, &payload));
                let online =
                    appliance.is_some_and(|a| a.online && a.session == Some(local.generation));
                match checked {
                    Ok(_) if online => Some(Output::Send {
                        local,
                        payload,
                        receipt,
                    }),
                    _ => None,
                }
            }
            Downlink::Thinq2(_) => Some(Output::Cloud {
                local,
                generation,
                payload,
                receipt,
            }),
            Downlink::NotReady => None,
            Downlink::Invalid => {
                return self.end(device, Err("LG message is not JSON".into()), Cause::Ended);
            }
        };
        let Some(output) = output else {
            if ready {
                self.log(
                    Level::Warn,
                    Some(device),
                    "LG message not delivered to device",
                    json!({ "cmd": cmd, "payload_len": length }),
                );
            }
            return self.end(
                device,
                Err("cloud downlink not delivered".into()),
                Cause::Ended,
            );
        };
        if let Some(up) = self.up(device) {
            up.delivering = Some((receipt, now + session::DEADLINE, cmd, length));
        }
        self.out.push(output);
    }
    pub(super) fn command_delivered_now(&mut self, device: &str) {
        let now = self.now.mono;
        let Some(up) = self.up(device) else {
            return;
        };
        match up.session.delivered(now) {
            Ok(outputs) => {
                for output in outputs.into_iter().rev() {
                    up.pending.push_front(output);
                }
            }
            Err(error) => self.end(device, Err(error.to_string()), Cause::Ended),
        }
    }
    pub(super) fn command_delivered(&mut self, device: &str, sent: bool) {
        let Some(up) = self.up(device) else {
            return;
        };
        let Some((_, _, cmd, length)) = up.delivering.take() else {
            return;
        };
        let ready = up.ready;
        if !sent {
            if ready {
                self.log(
                    Level::Warn,
                    Some(device),
                    "LG message not delivered to device",
                    json!({ "cmd": cmd, "payload_len": length }),
                );
            }
            return self.end(
                device,
                Err("cloud downlink not delivered".into()),
                Cause::Ended,
            );
        }
        self.command_delivered_now(device);
        self.perform(device);
    }
    pub(super) fn appliance_uplink(&mut self, local: &Local, uplink: Uplink) {
        let device = local.device.as_str();
        let Some(link) = self.links.get(device) else {
            return;
        };
        let State::Up(up) = &link.state else {
            return;
        };
        if up.local != *local {
            return;
        }
        let (conn, ready, generation) = (up.conn, up.ready, up.generation);
        match uplink {
            Uplink::Down => self.end(device, Ok(()), Cause::Ended),
            _ if !ready => {
                if let Uplink::OutsideClip { topic, payload } = uplink {
                    self.log(
                        Level::Debug,
                        Some(device),
                        "publish outside CLIP dropped: bridge not ready",
                        json!({ "topic": topic, "payload_len": payload.len() }),
                    );
                }
            }
            Uplink::Bridged {
                generation: g,
                payload,
            } => {
                if g != generation {
                    return;
                }
                self.thinq2_uplink(device, conn, &payload, None);
            }
            // LG-005 traffic that never rides CLIP: relayed to LG verbatim on its own topic
            // while the bridge is up, as the daemon does, on the trust that a paired device
            // is the operator's own appliance.
            Uplink::OutsideClip { topic, payload } => {
                self.thinq2_uplink(device, conn, &payload, Some(&topic));
            }
            Uplink::Data(payload) => {
                let Some(State::Up(up)) = self.links.get_mut(device).map(|l| &mut l.state) else {
                    return;
                };
                let Session::Thinq1(session) = &mut up.session else {
                    return;
                };
                match session.uplink(&payload) {
                    Ok(RtiUplink::Write(bytes)) => self.out.push(Output::Write { conn, bytes }),
                    Ok(RtiUplink::Saved) => {}
                    Ok(RtiUplink::Rejected(error)) | Err(error) => {
                        self.end(device, Err(error.to_string()), Cause::Ended)
                    }
                }
            }
        }
    }
    pub(super) fn thinq2_uplink(
        &mut self,
        device: &str,
        conn: u64,
        payload: &[u8],
        topic: Option<&str>,
    ) {
        let Some(State::Up(up)) = self.links.get_mut(device).map(|l| &mut l.state) else {
            return;
        };
        let Session::Thinq2(session) = &mut up.session else {
            return;
        };
        let (result, trace) = session.uplink(payload, topic);
        if let Some(trace) = trace {
            self.trace(device, trace);
        }
        if let Ok(bytes) = result {
            self.out.push(Output::Write { conn, bytes });
        }
    }
    pub(super) fn link_tick(&mut self, device: &str) {
        let now = self.now.mono;
        let Some(link) = self.links.get_mut(device) else {
            return;
        };
        match &mut link.state {
            State::Backoff(until) if *until <= now => {
                link.state = State::Idle;
                self.evaluate(device);
            }
            State::Connecting { deadline, .. } if *deadline <= now => {
                self.end(
                    device,
                    Err("cloud TCP/TLS connect timed out".into()),
                    Cause::Ended,
                );
            }
            State::Up(up) => {
                if up.activating.is_some_and(|(_, at)| at <= now) {
                    return self.end(
                        device,
                        Err("cloud owner unavailable or stale".into()),
                        Cause::Ended,
                    );
                }
                if up.delivering.as_ref().is_some_and(|d| d.1 <= now) {
                    return self.command_delivered(device, false);
                }
                if up.delivering.is_none() && up.session.next_deadline() <= now {
                    match up.session.tick(now) {
                        Ok(outputs) => {
                            up.pending.extend(outputs);
                            self.perform(device);
                        }
                        Err(error) => self.end(device, Err(error.to_string()), Cause::Ended),
                    }
                }
            }
            _ => {}
        }
    }
    /// The cloud session ended, or never started.
    pub(super) fn end(&mut self, device: &str, result: Result<(), String>, cause: Cause) {
        let Some(link) = self.links.get_mut(device) else {
            return;
        };
        let thinq2 = matches!(link.material, Material::ThinQ2 { .. });
        let (local, generation) = match std::mem::replace(&mut link.state, State::Idle) {
            State::Up(up) => {
                self.out.push(Output::Close { conn: up.conn });
                (up.local, up.generation)
            }
            State::Connecting {
                conn,
                local,
                generation,
                ..
            } => {
                self.out.push(Output::Close { conn });
                (local, generation)
            }
            State::Setup { local, generation } => {
                self.setups.remove(device);
                (local, generation)
            }
            state => {
                link.state = state;
                return;
            }
        };
        if thinq2 {
            self.out.push(Output::BridgeState {
                local: local.clone(),
                generation: generation + 1,
                active: false,
                receipt: None,
            });
        }
        // Only the cloud session may have ended. Unbind means the *local* session is
        // finished, after which it can never be bound again; keep the binding while that
        // local session is still current so the next cloud session can reuse it.
        let still = self
            .appliances
            .get(device)
            .is_some_and(|a| a.online && !a.removing && a.session == Some(local.generation));
        let Some(link) = self.links.get_mut(device) else {
            return;
        };
        if !still {
            let _ = self.registry.unbind(&link.registration, &local);
        }
        // A session that reached Ready was healthy: reconnect promptly, as 0.1 did.
        // Reconnecting repeats the same failure; a change or a lost healthy session is news.
        let error = result.err();
        let log = link.reconnect.ended(link.connected, error.as_deref());
        link.connected = false;
        link.error = error;
        link.state = match cause {
            Cause::Changed => State::Idle,
            Cause::Permanent => State::Stopped,
            Cause::Ended => State::Backoff(self.now.mono + link.reconnect.delay()),
        };
        if let Some(error) = log {
            self.log(
                Level::Warn,
                Some(device),
                "bridge connection failed",
                json!({ "error": error }),
            );
        }
        self.out.push(Output::Status(device.into()));
    }
}
