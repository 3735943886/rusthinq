//! The operations (pair, adopt, enable, unpair, the runtime's deregistration and the
//! account reconciliation), one at a time, each with a deadline, and their flows.
use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Requester {
    Client(u64),
    /// The runtime's removal; its request id.
    Deregister(u64),
    Reconcile,
}
pub(super) struct Operation {
    pub(super) requester: Requester,
    pub(super) running: Running,
    pub(super) deadline: Duration,
}
pub(super) enum OpCommand {
    Pair(Pair),
    Adopt {
        device: String,
        incarnation: u64,
        archive: Value,
    },
    Enable {
        device: String,
        incarnation: u64,
        enabled: bool,
    },
    Unpair {
        device: String,
        incarnation: u64,
        registration: Option<Registration>,
    },
    Inventory,
    Reconcile,
}

pub(super) async fn query(io: &Io, query: Query) -> Reply {
    match io.effect(Effect::Link(query)).await {
        Answer::Link(reply) => reply,
        _ => Reply::Done,
    }
}
pub(super) async fn appliance(io: &Io, device: &str) -> Option<Appliance> {
    match query(io, Query::Appliance(device.into())).await {
        Reply::Appliance(appliance) => appliance,
        _ => None,
    }
}
pub(super) async fn snapshot(io: &Io) -> Result<Pairings, Failure> {
    match query(io, Query::Pairings).await {
        Reply::Pairings(pairings) => Ok(*pairings),
        _ => Err(Failure::stale()),
    }
}
pub(super) fn not_signed_in() -> Failure {
    Failure::new("not_signed_in", "cloud account is not logged in")
}
pub(super) fn pairing_failure(error: pairings::Error) -> Failure {
    let kind = match error {
        pairings::Error::AlreadyOwned | pairings::Error::AlreadyCompleted => "already_exists",
        _ => "storage",
    };
    Failure::new(kind, error.to_string())
}
pub(super) async fn commit(
    io: &Io,
    change: impl FnOnce(&Pairings) -> Result<pairings::Commit, pairings::Error>,
) -> Result<(), Failure> {
    let pairings = snapshot(io).await?;
    let commit = change(&pairings).map_err(pairing_failure)?;
    match query(io, Query::Commit(commit)).await {
        Reply::Stored(Ok(())) => Ok(()),
        Reply::Stored(Err(error)) => Err(Failure::new("storage", error)),
        _ => Err(Failure::stale()),
    }
}
pub(super) async fn verify(io: &Io, material: &Material, current: bool) -> Result<(), Failure> {
    match io
        .effect(Effect::Verify(Check::Material(material.clone(), current)))
        .await
    {
        Answer::Verified(Ok(())) => Ok(()),
        Answer::Verified(Err(error)) => Err(Failure::new(
            "invalid_input",
            format!("invalid pairing material: {error}"),
        )),
        _ => Err(Failure::stale()),
    }
}
pub(super) async fn inline<T: Send + 'static>(io: &Io, task: Task<T>) -> Result<T, Failure> {
    crate::effects::run_inline(io, task)
        .await
        .ok_or_else(|| Failure::new("remote", "flow stalled"))
}

/// A [`Pair`] with nothing left out.
pub(super) struct Pairing {
    device: String,
    incarnation: u64,
    alias: String,
    device_type: String,
    model: String,
    thinq2: bool,
}
/// Fill what `pair` leaves out from what is known of the appliance.
pub(super) fn resolve(pair: Pair, known: Appliance) -> Result<Pairing, Failure> {
    let unknown = |name: &str| Failure::new("invalid_input", format!("`{name}` is not known yet"));
    let model = pair
        .model
        .or(known.model)
        .filter(|model| !model.is_empty())
        .ok_or_else(|| unknown("model"))?;
    Ok(Pairing {
        alias: pair
            .alias
            .filter(|alias| !alias.is_empty())
            .unwrap_or_else(|| model.clone()),
        device_type: pair
            .device_type
            .filter(|device_type| !device_type.is_empty())
            .or(known.device_type)
            .ok_or_else(|| unknown("device_type"))?,
        thinq2: pair
            .thinq2
            .or(known.thinq2)
            .ok_or_else(|| unknown("thinq2"))?,
        model,
        device: pair.device,
        incarnation: pair.incarnation,
    })
}
/// The daemon's `Operation::Pair`.
pub(super) async fn pair(io: Io, client: Client, pair: Pair) -> Result<Value, Failure> {
    let known = appliance(&io, &pair.device).await;
    if !current(&known, pair.incarnation) {
        return Err(Failure::stale());
    }
    let pair = resolve(pair, known.unwrap_or_default())?;
    for value in [&pair.device, &pair.model, &pair.alias, &pair.device_type] {
        if !text(value) {
            return Err(Failure::new("invalid_input", "invalid pairing input"));
        }
    }
    let identity = client
        .account_identity()
        .ok_or_else(Failure::stale)?
        .to_owned();
    if snapshot(&io).await?.record(&pair.device).is_some() {
        return Err(Failure::new(
            "already_exists",
            "pairing intent already owned",
        ));
    }
    let device = NewDevice {
        id: pair.device.clone(),
        alias: pair.alias.clone(),
        model: pair.model.clone(),
        device_type: pair.device_type.clone(),
        platform: if pair.thinq2 { "thinq2" } else { "thinq1" }.into(),
        ciphertext: None,
    };
    let route = api::endpoint(api::IOT_BASE_URL).map_err(|e| Failure::remote(&e))?;
    // Reads only, so a failure records nothing and pairing can simply be tried again.
    let prepared = inline(&io, client.prepare_pairing(device.clone(), route))
        .await?
        .map_err(|e| Failure::remote(&e))?;
    if !current(&appliance(&io, &pair.device).await, pair.incarnation) {
        return Err(Failure::stale());
    }
    let owner = Owner {
        device: pair.device.clone(),
        incarnation: pair.incarnation,
        account: identity,
    };
    let mut attempt = None;
    commit(&io, |pairings| {
        let (commit, made) = pairings.begin(owner)?;
        attempt = Some(made);
        Ok(commit)
    })
    .await?;
    let attempt = attempt.ok_or_else(Failure::stale)?;
    if !current(&appliance(&io, &pair.device).await, pair.incarnation) {
        return Err(Failure::stale());
    }
    // Intent is already durable. Unknown remote outcomes stay owned and are never retried.
    let material = inline(&io, client.finish_pairing(device, prepared))
        .await?
        .map_err(|e| Failure::remote(&e))?;
    verify(&io, &material, true).await?;
    commit(&io, |pairings| pairings.complete(&attempt, material)).await?;
    if !current(&appliance(&io, &pair.device).await, pair.incarnation) {
        return Err(Failure::stale());
    }
    commit(&io, |pairings| pairings.set_enabled(&attempt, true)).await?;
    query(&io, Query::Reset(pair.device)).await;
    Ok(json!({}))
}
/// The daemon's `Operation::Adopt`.
pub(super) async fn adopt(
    io: Io,
    client: Client,
    device: String,
    incarnation: u64,
    archive: Value,
) -> Result<Value, Failure> {
    let found = appliance(&io, &device).await;
    if !current(&found, incarnation) {
        return Err(Failure::stale());
    }
    let invalid = || Failure::new("invalid_input", "invalid archived pairing material");
    let material: Material = serde_json::from_value(archive).map_err(|_| invalid())?;
    material.check_structure().map_err(|_| invalid())?;
    verify(&io, &material, false).await.map_err(|_| invalid())?;
    if found
        .as_ref()
        .and_then(|a| a.thinq2)
        .is_some_and(|thinq2| thinq2 != matches!(material, Material::ThinQ2 { .. }))
    {
        return Err(Failure::stale());
    }
    let identity = client
        .account_identity()
        .ok_or_else(Failure::stale)?
        .to_owned();
    if let Material::ThinQ2 { country, .. } = &material
        && country != client.country()
    {
        return Err(Failure::stale());
    }
    let devices = inline(&io, client.list_devices())
        .await?
        .map_err(|_| Failure::new("remote", "cloud inventory unavailable"))?;
    if !devices
        .iter()
        .any(|entry| entry["deviceId"] == device.as_str())
    {
        return Err(Failure::new(
            "permission_denied",
            "registration absent from authenticated account",
        ));
    }
    if !current(&appliance(&io, &device).await, incarnation) {
        return Err(Failure::stale());
    }
    let owner = Owner {
        device,
        incarnation,
        account: identity,
    };
    commit(&io, |pairings| pairings.adopt(owner, material)).await?;
    Ok(json!({}))
}
/// The daemon's `Operation::Enable`.
/// Disabling needs no account, as the daemon's.
pub(super) async fn enable(
    io: Io,
    client: Option<Client>,
    device: String,
    incarnation: u64,
    enabled: bool,
) -> Result<Value, Failure> {
    if !current(&appliance(&io, &device).await, incarnation) {
        return Err(Failure::stale());
    }
    let record = snapshot(&io)
        .await?
        .record(&device)
        .filter(|r| r.attempt.owner.incarnation == incarnation)
        .cloned()
        .ok_or_else(Failure::stale)?;
    let material = record.material.ok_or_else(Failure::stale)?;
    if enabled {
        let client = client.ok_or_else(not_signed_in)?;
        if client.account_identity() != Some(record.attempt.owner.account.as_str()) {
            return Err(Failure::stale());
        }
        verify(&io, &material, true).await?;
    }
    let attempt = record.attempt;
    commit(&io, |pairings| pairings.set_enabled(&attempt, enabled)).await?;
    query(&io, Query::Reset(device)).await;
    Ok(json!({}))
}
/// The daemon's `Operation::Unpair`; with `registration`, the runtime's removal.
pub(super) async fn unpair(
    io: Io,
    client: Client,
    device: String,
    incarnation: u64,
    registration: Option<Registration>,
) -> Result<Value, Failure> {
    let record = snapshot(&io)
        .await?
        .record(&device)
        .filter(|r| r.attempt.owner.incarnation == incarnation)
        .cloned()
        .ok_or_else(Failure::stale)?;
    if client.account_identity() != Some(record.attempt.owner.account.as_str()) {
        return Err(Failure::stale());
    }
    if let Some(registration) = registration
        && !matches!(
            query(&io, Query::Registered(registration)).await,
            Reply::Registered(true)
        )
    {
        return Err(Failure::stale());
    }
    let attempt = record.attempt;
    commit(&io, |pairings| pairings.set_enabled(&attempt, false)).await?;
    inline(&io, client.remove_device(device))
        .await?
        .map_err(|e| Failure::remote(&e))?;
    commit(&io, |pairings| pairings.remove_confirmed(&attempt, true)).await?;
    Ok(json!({}))
}
/// The daemon's `reconcile_account`: a device deleted from the LG account is unpaired, once
/// a second poll confirms it is absent. The homes read at sign-in can be out of date, so an
/// appliance missing from them is looked for in the homes the account has now.
pub(super) async fn reconcile(
    io: Io,
    client: Client,
    absent: BTreeSet<String>,
) -> Result<Value, Failure> {
    let identity = client
        .account_identity()
        .ok_or_else(Failure::stale)?
        .to_owned();
    let mut inventory = listed(&io, client.list_devices()).await?;
    let mut missing = Vec::new();
    for record in snapshot(&io).await?.records() {
        let owner = &record.attempt.owner;
        if owner.account != identity
            || !record.enabled
            || record.material.is_none()
            || !current(&appliance(&io, &owner.device).await, owner.incarnation)
            || lists(&inventory, &owner.device)
        {
            continue;
        }
        missing.push(record.attempt.clone());
    }
    if !missing.is_empty() {
        inventory = listed(&io, client.list_devices_afresh()).await?;
        missing.retain(|attempt| !lists(&inventory, &attempt.owner.device));
    }
    // Once per check, whichever list it ended on.
    query(&io, Query::Inventory(inventory)).await;
    let mut unconfirmed = Vec::new();
    let mut removed = Vec::new();
    for attempt in missing {
        let owner = &attempt.owner;
        if !absent.contains(&owner.device) {
            unconfirmed.push(owner.device.clone());
            continue;
        }
        // The appliance may have changed while the account was read again.
        if !current(&appliance(&io, &owner.device).await, owner.incarnation) {
            continue;
        }
        commit(&io, |pairings| pairings.remove_confirmed(&attempt, true)).await?;
        removed.push(owner.device.clone());
    }
    Ok(json!({ "absent": unconfirmed, "removed": removed }))
}
fn lists(inventory: &[Value], device: &str) -> bool {
    inventory.iter().any(|entry| entry["deviceId"] == device)
}
/// The account's appliances, as `list` reads them.
async fn listed(
    io: &Io,
    list: Task<Result<Vec<Value>, api::Error>>,
) -> Result<Vec<Value>, Failure> {
    inline(io, list)
        .await?
        .map_err(|error| Failure::remote(&error))
}
/// [`Command::Inventory`].
pub(super) async fn inventory(io: Io, client: Client) -> Result<Value, Failure> {
    let devices = listed(&io, client.list_devices()).await?;
    query(&io, Query::Inventory(devices.clone())).await;
    Ok(json!({ "devices": devices }))
}

impl Bridge {
    pub(super) fn enqueue(&mut self, requester: Requester, command: OpCommand) {
        if self.queue.len() >= OPERATIONS {
            self.reply(
                requester,
                Err(Failure::new("busy", "cloud management busy or stopped")),
            );
            return;
        }
        self.queue.push_back((requester, command));
    }
    pub(super) fn reconciliation_needed(&self) -> bool {
        let Some(identity) = self.signed_in().and_then(|c| c.account_identity()) else {
            return false;
        };
        self.pairings.records().iter().any(|record| {
            record.enabled
                && record.material.is_some()
                && record.attempt.owner.account == identity
                && current(
                    &self.appliances.get(&record.attempt.owner.device).cloned(),
                    record.attempt.owner.incarnation,
                )
        })
    }
    pub(super) fn start_operation(&mut self) {
        // One at a time, and never on top of a store still on its way.
        if self.operation.is_some() || self.storing.is_some() {
            return;
        }
        let (requester, command) = match self.queue.pop_front() {
            Some(next) => next,
            None if self.reconciliation_needed() && self.reconcile_at <= self.now.mono => {
                (Requester::Reconcile, OpCommand::Reconcile)
            }
            None => return,
        };
        let disabling = matches!(command, OpCommand::Enable { enabled: false, .. });
        let (client, signed_in) = match self.signed_in() {
            Some(client) => (client.clone(), true),
            // Never signed in: the flow does not use it.
            None if disabling => match self.fresh_client("KR") {
                Ok(client) => (client, false),
                Err(error) => {
                    self.finish_operation(requester, Err(Failure::account(&error)));
                    return self.start_operation();
                }
            },
            None => {
                let failure = if matches!(command, OpCommand::Reconcile) {
                    Failure::stale()
                } else {
                    not_signed_in()
                };
                self.finish_operation(requester, Err(failure));
                return self.start_operation();
            }
        };
        let mut limit = OPERATION;
        let task = match command {
            OpCommand::Pair(pair) => {
                limit = PAIRING;
                Task::new(move |io| pair_flow(io, client, pair))
            }
            OpCommand::Adopt {
                device,
                incarnation,
                archive,
            } => Task::new(move |io| adopt(io, client, device, incarnation, archive)),
            OpCommand::Enable {
                device,
                incarnation,
                enabled,
            } => {
                let client = signed_in.then_some(client);
                Task::new(move |io| enable(io, client, device, incarnation, enabled))
            }
            OpCommand::Unpair {
                device,
                incarnation,
                registration,
            } => Task::new(move |io| unpair(io, client, device, incarnation, registration)),
            OpCommand::Inventory => Task::new(move |io| inventory(io, client)),
            OpCommand::Reconcile => {
                let absent = self.absent.clone();
                Task::new(move |io| reconcile(io, client, absent))
            }
        };
        self.operation = Some(Operation {
            requester,
            running: Running {
                task: task.map(Done::Operation),
                wait: Wait::Running,
            },
            deadline: self.now.mono + limit,
        });
        self.drive(Slot::Operation, None);
    }
    pub(super) fn finish_operation(
        &mut self,
        requester: Requester,
        result: Result<Value, Failure>,
    ) {
        match requester {
            Requester::Reconcile => {
                let recheck = match &result {
                    Ok(value) => {
                        for device in value["removed"].as_array().into_iter().flatten() {
                            if let Some(device) = device.as_str() {
                                self.log(
                                    Level::Warn,
                                    Some(device),
                                    "device left the LG account; bridge unpaired",
                                    json!({}),
                                );
                            }
                        }
                        self.absent = value["absent"]
                            .as_array()
                            .into_iter()
                            .flatten()
                            .filter_map(|d| d.as_str().map(str::to_owned))
                            .collect();
                        !self.absent.is_empty()
                    }
                    Err(_) => false,
                };
                self.reconcile_at = self.now.mono + if recheck { RECHECK } else { RECONCILE };
            }
            Requester::Client(_) | Requester::Deregister(_) => {
                self.reconcile_at = self.now.mono;
                self.reply(requester, result);
            }
        }
    }
    pub(super) fn reply(&mut self, requester: Requester, result: Result<Value, Failure>) {
        let request = match requester {
            Requester::Client(request) | Requester::Deregister(request) => request,
            Requester::Reconcile => return,
        };
        if let Requester::Client(request) = requester {
            let (device, operation) = self.targets.remove(&request).unwrap_or((None, ""));
            match &result {
                Ok(_) => self.log(
                    Level::Info,
                    device.as_deref(),
                    "bridge operation completed",
                    json!({ "operation": operation }),
                ),
                Err(error) => {
                    self.log(
                        Level::Warn,
                        device.as_deref(),
                        "bridge operation failed",
                        json!({ "operation": operation, "kind": error.kind, "error": error.message }),
                    );
                    // The device's status says why, as the daemon's did.
                    if let Some(device) = device {
                        match self.links.get_mut(&device) {
                            Some(link) => link.error = Some(error.message.clone()),
                            None => {
                                self.errors.insert(device.clone(), error.message.clone());
                            }
                        }
                        self.out.push(Output::Status(device));
                    }
                }
            }
        }
        if let (Requester::Deregister(_), Ok(_)) = (requester, &result) {
            // Deregistered: the registry no longer holds what was captured for it.
            let registered = self.registry.snapshot();
            self.captured
                .retain(|_, r| registered.iter().any(|s| s.registration == *r));
        }
        self.out.push(Output::Reply { request, result });
    }

    // Driving flows.
}

pub(super) fn pair_flow(
    io: Io,
    client: Client,
    pair_: Pair,
) -> impl std::future::Future<Output = Result<Value, Failure>> + Send {
    pair(io, client, pair_)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_pairing_takes_what_is_left_out_from_the_appliance() {
        let known = Appliance {
            model: Some("IV12SNNWW".into()),
            device_type: Some("501".into()),
            thinq2: Some(true),
            ..Appliance::default()
        };
        let pair = |pair: Pair| resolve(pair, known.clone());
        let filled = pair(Pair::default())
            .ok()
            .map(|p| (p.alias, p.model, p.device_type, p.thinq2));
        assert_eq!(
            filled,
            Some(("IV12SNNWW".into(), "IV12SNNWW".into(), "501".into(), true))
        );
        // Empty text is left out; what is given wins.
        let given = pair(Pair {
            alias: Some(String::new()),
            device_type: Some(String::new()),
            ..Pair::default()
        })
        .ok()
        .map(|p| (p.alias, p.device_type));
        assert_eq!(given, Some(("IV12SNNWW".into(), "501".into())));
        let given = pair(Pair {
            alias: Some("Washer".into()),
            device_type: Some("222".into()),
            thinq2: Some(false),
            ..Pair::default()
        })
        .ok()
        .map(|p| (p.alias, p.device_type, p.thinq2));
        assert_eq!(given, Some(("Washer".into(), "222".into(), false)));
        for (missing, known) in [
            ("model", Appliance::default()),
            (
                "device_type",
                Appliance {
                    model: Some("M".into()),
                    thinq2: Some(true),
                    ..Appliance::default()
                },
            ),
            (
                "thinq2",
                Appliance {
                    model: Some("M".into()),
                    device_type: Some("1".into()),
                    ..Appliance::default()
                },
            ),
        ] {
            let failure = resolve(Pair::default(), known).err();
            assert_eq!(failure.as_ref().map(|f| f.kind), Some("invalid_input"));
            assert!(failure.is_some_and(|f| f.message.contains(missing)));
        }
    }
}
