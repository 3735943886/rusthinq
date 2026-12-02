//! Application-owned results and event projection for adapters. No transport receipts escape.
use crate::runtime::{Event, Handle};
use rusthinq_lifecycle::SessionKey;
use serde_json::{Value, json};
use tokio::sync::broadcast;

/// The runtime's observed metadata only covers ThinQ1, so a ThinQ2 device's type comes from the
/// metadata saved when it connected.
#[cfg(feature = "bridge")]
fn pair_device_type(
    body: &Value,
    observed: Option<String>,
    persisted: Option<&crate::lifecycle_storage::DeviceMetadata>,
) -> Option<String> {
    body["deviceType"]
        .as_str()
        .map(str::to_owned)
        .into_iter()
        .chain(observed)
        .chain(persisted.map(|m| m.device_type.clone()))
        .find(|device_type| !device_type.is_empty())
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Delivery {
    Sent,
    Failed,
    Unknown,
}
impl From<rusthinq_server::Delivery> for Delivery {
    fn from(value: rusthinq_server::Delivery) -> Self {
        match value {
            rusthinq_server::Delivery::Sent => Self::Sent,
            rusthinq_server::Delivery::Failed => Self::Failed,
            rusthinq_server::Delivery::Unknown => Self::Unknown,
        }
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reject {
    Disabled,
    StaleSession,
    Busy,
    Stopped,
    PayloadExceeded,
    InvalidInput,
}
impl From<rusthinq_server::Reject> for Reject {
    fn from(value: rusthinq_server::Reject) -> Self {
        match value {
            rusthinq_server::Reject::StaleSession => Self::StaleSession,
            rusthinq_server::Reject::Busy => Self::Busy,
            rusthinq_server::Reject::Stopped => Self::Stopped,
            rusthinq_server::Reject::PayloadExceeded => Self::PayloadExceeded,
            _ => Self::InvalidInput,
        }
    }
}
pub struct Events(broadcast::Receiver<Event>);
impl Events {
    pub async fn recv(&mut self) -> Result<Value, broadcast::error::RecvError> {
        self.0.recv().await.map(event_value)
    }
}
impl Handle {
    pub fn adapter_events(&self) -> Events {
        Events(self.subscribe())
    }
    pub async fn adapter_forget(&self, id: String, incarnation: u64) -> Result<(), Reject> {
        self.forget_scoped(id, incarnation)
            .await
            .map_err(Into::into)
    }
    pub async fn adapter_send(
        &self,
        id: String,
        session: SessionKey,
        payload: Vec<u8>,
    ) -> Result<Delivery, Reject> {
        Ok(self
            .send(id, session, payload)
            .await
            .map_err(Reject::from)?
            .wait()
            .await
            .into())
    }
    pub async fn adapter_send_clip(
        &self,
        id: String,
        session: SessionKey,
        cmd: &str,
        msg_type: i64,
        data: Value,
    ) -> Result<Delivery, Reject> {
        Ok(self
            .send_clip(id, session, cmd, msg_type, data)
            .await
            .map_err(Reject::from)?
            .wait()
            .await
            .into())
    }
    pub async fn adapter_inject(
        &self,
        id: String,
        session: SessionKey,
        data: Vec<u8>,
        to_device: bool,
    ) -> Result<Option<Delivery>, Reject> {
        match self
            .inject(id, session, data, to_device)
            .await
            .map_err(Reject::from)?
        {
            Some(receipt) => Ok(Some(receipt.wait().await.into())),
            None => Ok(None),
        }
    }
    #[cfg(feature = "scripting")]
    pub async fn adapter_invoke(
        &self,
        id: String,
        session: SessionKey,
        generation: u64,
        function: String,
        input: String,
    ) -> Result<u64, Reject> {
        self.invoke_script(id, session, generation, function, input)
            .await
            .map_err(|error| match error {
                rusthinq_scripting::Error::Stale => Reject::StaleSession,
                rusthinq_scripting::Error::Busy => Reject::Busy,
                rusthinq_scripting::Error::Stopped => Reject::Stopped,
                _ => Reject::InvalidInput,
            })
    }
}
fn context(context: &crate::scripts::Context) -> Value {
    json!({"device":context.device,"incarnation":context.session.incarnation.to_string(),"generation":context.session.generation.to_string(),"scriptGeneration":context.generation.to_string()})
}
fn event_value(event: Event) -> Value {
    match event {
        Event::Injected {
            session,
            data,
            to_device,
        } => {
            json!({"type":"injected","device":session.device,"generation":session.generation.to_string(),"hex":rusthinq_protocol::hex::encode(data),"toDevice":to_device})
        }
        Event::ScriptStopped {
            context: ctx,
            error,
        } => json!({"type":"scriptStopped","context":context(&ctx),"error":error}),
        Event::ScriptExecuted {
            sequence,
            context: scope,
            error,
        } => {
            json!({"type":"scriptExecuted","sequence":sequence.to_string(),"context":context(&scope),"error":error})
        }
        Event::ScriptOutput {
            context: scope,
            payload,
        } => json!({"type":"scriptOutput","context":context(&scope),"payload":payload}),
        Event::ScriptDelivery {
            context: scope,
            delivery,
        } => {
            json!({"type":"scriptDelivery","context":context(&scope),"delivery":format!("{delivery:?}"),"deviceAcknowledged":false})
        }
        Event::Transport(rusthinq_server::Event::Sent(id, bytes)) => {
            json!({"type":"sent","device":id.device,"generation":id.generation.to_string(),"hex":rusthinq_protocol::hex::encode(bytes)})
        }
        Event::Transport(rusthinq_server::Event::Data(id, bytes)) => {
            json!({"type":"data","device":id.device,"generation":id.generation.to_string(),"hex":rusthinq_protocol::hex::encode(bytes)})
        }
        Event::Lost { transport_events } => json!({"type":"lost","events":transport_events}),
        Event::Rejected { device, reason } => {
            json!({"type":"rejected","device":device,"reason":reason})
        }
        Event::Metadata(metadata) => {
            json!({"type":"metadata","device":metadata.device_id,"model":metadata.model_name,"deviceType":metadata.device_type})
        }
        // Still a state change for status refreshers; the panel summarizes the payload.
        Event::Transport(
            rusthinq_server::Event::CloudBound(id, bytes)
            | rusthinq_server::Event::BridgedCloudBound(id, _, bytes),
        ) => {
            json!({"type":"stateChanged","device":id.device,"cloudBound":String::from_utf8_lossy(&bytes)})
        }
        other => json!({"type":"stateChanged","detail":format!("{other:?}")}),
    }
}

#[cfg(not(feature = "scripting"))]
impl Handle {
    pub async fn adapter_invoke(
        &self,
        _id: String,
        _session: SessionKey,
        _generation: u64,
        _function: String,
        _input: String,
    ) -> Result<u64, Reject> {
        Err(Reject::Disabled)
    }
}

/// Adapter boundary. Runtime/transport handles, worker objects and receipts do not escape.
#[derive(Clone)]
pub struct AppHandle(Handle);
impl From<Handle> for AppHandle {
    fn from(handle: Handle) -> Self {
        Self(handle)
    }
}
#[derive(Clone, Debug)]
pub struct Metadata {
    pub device_id: String,
    pub model_name: String,
    pub device_type: String,
    pub model_id: String,
    pub sw_version: String,
}
#[derive(Debug)]
pub enum CloudError {
    Busy,
    Stopped,
    InvalidInput,
    Unavailable,
    Remote,
    Storage,
    Cancelled,
    Authentication,
    Rejected,
}
impl std::fmt::Display for CloudError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "cloud account: {self:?}")
    }
}
impl std::error::Error for CloudError {}
impl From<crate::cloud_account::Error> for CloudError {
    // `{ .. }` also matches the local-only build's unit variants.
    #[cfg_attr(not(feature = "bridge"), allow(clippy::unneeded_struct_pattern))]
    fn from(error: crate::cloud_account::Error) -> Self {
        use crate::cloud_account::Error as E;
        match error {
            E::Busy => Self::Busy,
            E::Stopped => Self::Stopped,
            E::InvalidInput => Self::InvalidInput,
            E::Unavailable => Self::Unavailable,
            E::Remote { .. } => Self::Remote,
            E::Storage => Self::Storage,
            E::Cancelled => Self::Cancelled,
            E::Authentication { .. } => Self::Authentication,
            E::Rejected { .. } => Self::Rejected,
        }
    }
}
impl AppHandle {
    pub(crate) fn state_changes(&self) -> tokio::sync::watch::Receiver<()> {
        self.0.state_changes()
    }
    pub(crate) fn publication_current(
        &self,
        ctx: &crate::scripts::Context,
        retired: bool,
        durable: bool,
    ) -> bool {
        self.0.publication_current(ctx, retired, durable)
    }
    /// The bundle revision of the driver that published under `ctx`, if it is still loaded.
    pub(crate) fn driver_revision(&self, ctx: &crate::scripts::Context) -> Option<u64> {
        #[cfg(feature = "scripting")]
        return self
            .0
            .driver_revision(&ctx.device, ctx.session, ctx.generation);
        #[cfg(not(feature = "scripting"))]
        {
            let _ = ctx;
            None
        }
    }

    #[cfg(feature = "scripting")]
    pub(crate) fn cloud_notification(&self, value: &serde_json::Value) {
        self.0.cloud_notification(value);
    }

    pub fn diagnostics(&self) -> Value {
        self.0.diagnostics()
    }
    pub fn publications(&self, id: &str, session: SessionKey, generation: u64) -> Value {
        self.0.publications(id, session, generation)
    }
    #[cfg(feature = "bridge")]
    pub(crate) fn account_handle(&self) -> Option<crate::cloud_account::Handle> {
        self.0.cloud_account()
    }
    pub fn snapshot(&self) -> Vec<rusthinq_lifecycle::Device> {
        self.0.snapshot()
    }
    pub fn durable_devices(&self) -> Vec<rusthinq_lifecycle::Entry> {
        self.0.durable_devices()
    }
    pub fn driver_models(&self) -> std::collections::BTreeMap<String, (SessionKey, String, bool)> {
        self.0.driver_models()
    }
    pub fn script_states(&self) -> std::collections::BTreeMap<String, (SessionKey, u64, bool)> {
        self.0.script_states()
    }
    #[cfg(feature = "scripting")]
    pub fn loaded_drivers(
        &self,
    ) -> std::collections::BTreeMap<String, crate::runtime::LoadedDriver> {
        self.0.loaded_drivers()
    }
    pub fn persisted_models(
        &self,
    ) -> std::collections::BTreeMap<String, crate::lifecycle_storage::DeviceMetadata> {
        self.0.persisted_models()
    }
    pub fn metadata_snapshot(&self) -> Vec<Metadata> {
        self.0
            .metadata_snapshot()
            .into_iter()
            .map(|m| Metadata {
                device_id: m.device_id,
                model_name: m.model_name,
                device_type: m.device_type,
                model_id: m.model_id,
                sw_version: m.sw_version,
            })
            .collect()
    }
    pub fn cleanup_status(&self) -> tokio::sync::watch::Receiver<crate::runtime::CleanupStatus> {
        self.0.cleanup_status()
    }
    pub fn external_mqtt(&self) -> Option<crate::external_mqtt::Handle> {
        self.0.external_mqtt()
    }
    #[cfg(feature = "scripting")]
    pub(crate) fn driver_error(&self, device: String, reason: String) {
        self.0.driver_error(device, reason)
    }
    pub fn adapter_events(&self) -> Events {
        self.0.adapter_events()
    }
    pub async fn adapter_forget(&self, id: String, incarnation: u64) -> Result<(), Reject> {
        self.0.adapter_forget(id, incarnation).await
    }
    pub async fn adapter_send(
        &self,
        id: String,
        session: SessionKey,
        payload: Vec<u8>,
    ) -> Result<Delivery, Reject> {
        self.0.adapter_send(id, session, payload).await
    }
    pub async fn adapter_send_clip(
        &self,
        id: String,
        session: SessionKey,
        cmd: &str,
        msg_type: i64,
        data: Value,
    ) -> Result<Delivery, Reject> {
        self.0
            .adapter_send_clip(id, session, cmd, msg_type, data)
            .await
    }
    pub async fn adapter_inject(
        &self,
        id: String,
        session: SessionKey,
        data: Vec<u8>,
        to_device: bool,
    ) -> Result<Option<Delivery>, Reject> {
        self.0.adapter_inject(id, session, data, to_device).await
    }
    pub async fn adapter_invoke(
        &self,
        id: String,
        session: SessionKey,
        generation: u64,
        function: String,
        input: String,
    ) -> Result<u64, Reject> {
        self.0
            .adapter_invoke(id, session, generation, function, input)
            .await
    }
    pub fn driver_reload_configured(&self) -> bool {
        self.0.driver_reload_configured()
    }
    pub fn driver_watch(&self) -> bool {
        self.0.driver_watch()
    }
    pub fn driver_config(&self) -> Option<crate::drivers::Config> {
        self.0.driver_config()
    }
    pub async fn adapter_reload_driver(
        &self,
        id: String,
        session: SessionKey,
        generation: u64,
    ) -> Result<u64, Reject> {
        #[cfg(feature = "scripting")]
        {
            self.0
                .reload_configured_driver(id, session, generation)
                .await
                .map_err(|error| match error {
                    rusthinq_scripting::Error::Stale => Reject::StaleSession,
                    rusthinq_scripting::Error::Busy => Reject::Busy,
                    rusthinq_scripting::Error::Stopped => Reject::Stopped,
                    rusthinq_scripting::Error::InvalidConfig => Reject::Disabled,
                    _ => Reject::InvalidInput,
                })
        }
        #[cfg(not(feature = "scripting"))]
        {
            let _ = (id, session, generation);
            Err(Reject::Disabled)
        }
    }
    pub fn cloud_devices(&self) -> Value {
        #[cfg(feature = "bridge")]
        {
            match self.0.cloud_devices() {
                Some(handle) => {
                    let devices = handle
                        .snapshot()
                        .into_iter()
                        .map(|status| {
                            let mut value = json!(status);
                            value["incarnation"] = json!(status.incarnation.to_string());
                            value["attempt"] = json!(status.attempt.to_string());
                            value
                        })
                        .collect::<Vec<_>>();
                    json!({"enabled":true,"devices":devices})
                }
                None => json!({"enabled":false,"devices":[]}),
            }
        }
        #[cfg(not(feature = "bridge"))]
        {
            json!({"enabled":false,"devices":[]})
        }
    }
    pub async fn cloud_device(
        &self,
        id: String,
        incarnation: u64,
        action: &str,
        body: Value,
    ) -> Result<Value, CloudError> {
        #[cfg(feature = "bridge")]
        {
            use crate::cloud_devices::{Operation, Pair};
            let handle = self.0.cloud_devices().ok_or(CloudError::Unavailable)?;
            let operation = match action {
                "pair" => {
                    let rejected = |missing: &'static str| {
                        tracing::warn!(device = %id, missing, "bridge pair rejected");
                        CloudError::InvalidInput
                    };
                    let persisted = self.0.persisted_models();
                    let persisted = persisted.get(&id).filter(|m| m.incarnation == incarnation);
                    let model = self
                        .0
                        .driver_models()
                        .get(&id)
                        .map(|m| (m.1.clone(), m.2))
                        .or_else(|| persisted.map(|m| (m.model_name.clone(), m.thinq2)))
                        .ok_or_else(|| rejected("model"))?;
                    let observed = self
                        .0
                        .metadata_snapshot()
                        .into_iter()
                        .find(|m| m.device_id == id)
                        .map(|m| m.device_type);
                    let device_type = pair_device_type(&body, observed, persisted)
                        .ok_or_else(|| rejected("device type"))?;
                    Operation::Pair(Pair {
                        device: id.clone(),
                        incarnation,
                        alias: body["alias"].as_str().unwrap_or(&model.0).into(),
                        device_type,
                        model: model.0,
                        thinq2: model.1,
                    })
                }
                "adopt" => {
                    if body["archiveDevice"] != id {
                        return Err(CloudError::InvalidInput);
                    }
                    Operation::Adopt {
                        device: id,
                        incarnation,
                        archive: body["archive"].clone(),
                    }
                }
                "enable" | "disable" => Operation::Enable {
                    device: id,
                    incarnation,
                    enabled: action == "enable",
                },
                "unpair" => Operation::Unpair {
                    device: id,
                    incarnation,
                },
                _ => return Err(CloudError::InvalidInput),
            };
            handle
                .operate(operation)
                .await
                .map_err(|e| match e.kind() {
                    std::io::ErrorKind::WouldBlock => CloudError::Busy,
                    std::io::ErrorKind::NotConnected => CloudError::Unavailable,
                    std::io::ErrorKind::InvalidInput => CloudError::InvalidInput,
                    std::io::ErrorKind::AlreadyExists | std::io::ErrorKind::PermissionDenied => {
                        CloudError::Rejected
                    }
                    _ => CloudError::Remote,
                })?;
            Ok(self.cloud_devices())
        }
        #[cfg(not(feature = "bridge"))]
        {
            let _ = (id, incarnation, action, body);
            Err(CloudError::Unavailable)
        }
    }
    pub async fn cloud_inventory(&self) -> Result<Value, CloudError> {
        #[cfg(feature = "bridge")]
        {
            self.0
                .cloud_account()
                .ok_or(CloudError::Unavailable)?
                .list_devices()
                .await
                .map(|inventory| inventory["devices"].clone())
                .map_err(Into::into)
        }
        #[cfg(not(feature = "bridge"))]
        {
            Err(CloudError::Unavailable)
        }
    }
    pub fn cloud_status(&self) -> Value {
        match self.0.cloud_account() {
            Some(account) => json!({"enabled":true,"account":account.status()}),
            None => json!({"enabled":false}),
        }
    }
    pub async fn cloud_login(&self, country: String) -> Result<Value, CloudError> {
        self.0
            .cloud_account()
            .ok_or(CloudError::Unavailable)?
            .login(country)
            .await
            .map_err(Into::into)
    }
    pub async fn cloud_complete(&self, url: String) -> Result<Value, CloudError> {
        self.0
            .cloud_account()
            .ok_or(CloudError::Unavailable)?
            .complete(url)
            .await
            .map_err(Into::into)
    }
    pub async fn cloud_refresh(&self) -> Result<Value, CloudError> {
        self.0
            .cloud_account()
            .ok_or(CloudError::Unavailable)?
            .refresh()
            .await
            .map_err(Into::into)
    }
    pub async fn cloud_logout(&self) -> Result<Value, CloudError> {
        self.0
            .cloud_account()
            .ok_or(CloudError::Unavailable)?
            .logout()
            .await
            .map_err(Into::into)
    }
}

#[cfg(all(test, feature = "bridge"))]
mod tests {
    use super::*;

    #[test]
    fn pair_device_type_falls_back_to_persisted_metadata() {
        let persisted = crate::lifecycle_storage::DeviceMetadata {
            incarnation: 1,
            model_name: "IV12SNNWW".into(),
            device_type: "501".into(),
            thinq2: true,
            model_id: String::new(),
            sw_version: String::new(),
            last_seen_unix: 0,
        };
        let pick = |body, observed: Option<&str>, saved| {
            pair_device_type(&body, observed.map(str::to_owned), saved)
        };
        assert_eq!(
            pick(json!({}), None, Some(&persisted)).as_deref(),
            Some("501")
        );
        assert_eq!(
            pick(json!({"deviceType":""}), Some(""), Some(&persisted)).as_deref(),
            Some("501")
        );
        assert_eq!(
            pick(json!({}), Some("401"), Some(&persisted)).as_deref(),
            Some("401")
        );
        assert_eq!(
            pick(json!({"deviceType":"222"}), Some("401"), Some(&persisted)).as_deref(),
            Some("222")
        );
        assert_eq!(pick(json!({}), None, None), None);
    }
}
