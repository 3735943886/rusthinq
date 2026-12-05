//! One caller-owned cloud session: the tokio host of `rusthinq_cloud::session`. Bounded
//! channels, original downlinks and no replay; the decisions are the sans-IO core's.
use rusthinq_cloud::session::{self as core, Kind, Output, RtiUplink, Trace};
pub use rusthinq_cloud::session::{Identity, MqttConfig};
use std::{io, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, WriteHalf},
    sync::{mpsc, oneshot, watch},
    time::{Instant, sleep_until, timeout},
};

const DEADLINE: Duration = core::DEADLINE;

pub struct Uplink {
    pub payload: Vec<u8>,
    /// When set, publish the payload verbatim to this topic instead of the
    /// configured CLIP message topic: no envelope parsing, validation or
    /// mid/kind rewriting. Used for device traffic that does not ride CLIP
    /// (e.g. the monitoring_express rule topic). Verbatim includes any
    /// trailing NUL (the CLIP path strips one), and the publish goes out
    /// at QoS 0.
    pub topic: Option<String>,
    /// Complete socket write only. This does not report device/cloud acknowledgement.
    pub result: oneshot::Sender<io::Result<()>>,
}
pub enum Event {
    Ready,
    Downlink {
        payload: Vec<u8>,
        result: oneshot::Sender<bool>,
    },
}
fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid cloud session input")
}
fn io_error(device: &str, error: core::Error) -> io::Error {
    if let Some(refused) = &error.refused {
        tracing::warn!(device = %device, reason = refused.reason, topic = %refused.topic, qos = refused.qos, payload_len = refused.payload_len, "LG message refused; closing cloud session");
    }
    let kind = match error.kind {
        Kind::InvalidData => io::ErrorKind::InvalidData,
        Kind::TimedOut => io::ErrorKind::TimedOut,
        Kind::ConnectionReset => io::ErrorKind::ConnectionReset,
        Kind::UnexpectedEof => io::ErrorKind::UnexpectedEof,
        Kind::WouldBlock => io::ErrorKind::WouldBlock,
    };
    io::Error::new(kind, error.message.into_owned())
}
async fn write<S: AsyncWrite + Unpin>(stream: &mut S, bytes: &[u8]) -> io::Result<()> {
    timeout(DEADLINE, async {
        stream.write_all(bytes).await?;
        stream.flush().await
    })
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "cloud write timed out"))?
}
async fn downlink(events: &mpsc::Sender<Event>, payload: Vec<u8>) -> io::Result<()> {
    let (result, received) = oneshot::channel();
    events
        .try_send(Event::Downlink { payload, result })
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::WouldBlock,
                "cloud downlink capacity exceeded",
            )
        })?;
    match timeout(DEADLINE, received).await {
        Ok(Ok(true)) => Ok(()),
        _ => Err(io::Error::new(
            io::ErrorKind::NotConnected,
            "cloud downlink not delivered",
        )),
    }
}
fn trace(device: &str, trace: Trace) {
    match trace {
        Trace::Relayed {
            cmd: Some(cmd),
            payload_len,
            ..
        } => {
            tracing::debug!(device=%device,cmd=%cmd,payload_len,"device message relayed to LG")
        }
        Trace::Relayed {
            topic, payload_len, ..
        } => {
            tracing::debug!(device=%device,topic=%topic.unwrap_or_default(),payload_len,"device message relayed to LG on its own topic")
        }
        Trace::NotRelayed { cmd, payload_len } => {
            tracing::warn!(device=%device,cmd=%cmd,payload_len,"device message not relayed to LG")
        }
        Trace::Received {
            cmd,
            payload_len,
            ready,
        } => tracing::debug!(device=%device,cmd=%cmd,payload_len,ready,"LG message received"),
    }
}
/// The two cores, as the host drives them.
trait Core {
    fn delivered(&mut self, now: Duration) -> Result<Vec<Output>, core::Error>;
}
impl Core for core::Thinq2 {
    fn delivered(&mut self, now: Duration) -> Result<Vec<Output>, core::Error> {
        core::Thinq2::delivered(self, now)
    }
}
impl Core for core::Thinq1 {
    fn delivered(&mut self, now: Duration) -> Result<Vec<Output>, core::Error> {
        core::Thinq1::delivered(self, now)
    }
}
/// Carries out what the core asked, in order; a downlink is delivered before anything after it.
async fn perform<S: AsyncWrite + Unpin, C: Core>(
    core: &mut C,
    device: &str,
    epoch: Instant,
    writer: &mut WriteHalf<S>,
    events: &mpsc::Sender<Event>,
    outputs: Vec<Output>,
) -> io::Result<()> {
    let mut pending = std::collections::VecDeque::from(outputs);
    while let Some(output) = pending.pop_front() {
        match output {
            Output::Write(bytes) => write(writer, &bytes).await?,
            Output::Ready => events.try_send(Event::Ready).map_err(|_| invalid())?,
            Output::Trace(event) => trace(device, event),
            Output::Downlink(payload) => {
                downlink(events, payload).await?;
                let more = core
                    .delivered(epoch.elapsed())
                    .map_err(|e| io_error(device, e))?;
                for output in more.into_iter().rev() {
                    pending.push_front(output);
                }
            }
        }
    }
    Ok(())
}
/// Owns cancellation and drops both socket halves before returning. An admitted
/// partial write is never replayed by this session or its reconnecting owner.
pub async fn thinq1<S: AsyncRead + AsyncWrite + Unpin>(
    stream: S,
    identity: Identity,
    mut uplinks: mpsc::Receiver<Uplink>,
    events: mpsc::Sender<Event>,
    mut stop: watch::Receiver<bool>,
) -> io::Result<()> {
    let epoch = Instant::now();
    let device = identity.device.clone();
    let (mut core, outputs) =
        core::Thinq1::start(identity, epoch.elapsed()).map_err(|e| io_error(&device, e))?;
    if *stop.borrow() {
        return Ok(());
    }
    let device = device.as_str();
    let operation = async {
        let (mut reader, mut writer) = tokio::io::split(stream);
        let mut chunk = [0; 8192];
        perform(&mut core, device, epoch, &mut writer, &events, outputs).await?;
        loop {
            let deadline = epoch + core.next_deadline().min(Duration::from_secs(1 << 40));
            tokio::select! {
                _=sleep_until(deadline)=>{
                    let outputs=core.tick(epoch.elapsed()).map_err(|e|io_error(device,e))?;
                    perform(&mut core,device,epoch,&mut writer,&events,outputs).await?;
                },
                uplink=uplinks.recv()=>{
                    let Some(uplink)=uplink else {return Ok(());};
                    match core.uplink(&uplink.payload).map_err(|e|io_error(device,e))? {
                        RtiUplink::Rejected(error)=>{let _=uplink.result.send(Err(io_error(device,error)));},
                        RtiUplink::Saved=>{let _=uplink.result.send(Err(io::Error::new(io::ErrorKind::WouldBlock,"RTI monitoring stopped; latest status saved")));},
                        RtiUplink::Write(bytes)=>{
                            let sent=write(&mut writer,&bytes).await;
                            let failed=sent.is_err();let _=uplink.result.send(sent);if failed{return Err(io::Error::other("RTI uplink failed"));}
                        }
                    }
                },
                read=reader.read(&mut chunk)=>{
                    let count=read?;
                    if count==0{return Err(io_error(device,core.eof()));}
                    let outputs=core.feed(&chunk[..count],epoch.elapsed()).map_err(|e|io_error(device,e))?;
                    perform(&mut core,device,epoch,&mut writer,&events,outputs).await?;
                }
            }
        }
    };
    tokio::select! {biased;_=stop.changed()=>Ok(()),result=operation=>result}
}

/// MQTT 3.1.1 clean session. QoS1 subscription and provisioning; transient ordered
/// uplinks use QoS0. Retained downlinks and duplicate command replay are rejected.
/// Provisioning/keepalive/partial-frame deadlines are bounded. No retained output.
pub async fn thinq2<S: AsyncRead + AsyncWrite + Unpin>(
    stream: S,
    config: MqttConfig,
    mut uplinks: mpsc::Receiver<Uplink>,
    events: mpsc::Sender<Event>,
    mut stop: watch::Receiver<bool>,
) -> io::Result<()> {
    let epoch = Instant::now();
    let device = config.identity.device.clone();
    let (mut core, connect) =
        core::Thinq2::start(config, epoch.elapsed()).map_err(|e| io_error(&device, e))?;
    if *stop.borrow() {
        return Ok(());
    }
    let device = device.as_str();
    let operation = async {
        let (mut reader, mut writer) = tokio::io::split(stream);
        let mut chunk = [0; 8192];
        write(&mut writer, &connect).await?;
        loop {
            let deadline = epoch + core.next_deadline().min(Duration::from_secs(1 << 40));
            let ready = core.ready();
            tokio::select! {
                _=sleep_until(deadline)=>{
                    let outputs=core.tick(epoch.elapsed()).map_err(|e|io_error(device,e))?;
                    perform(&mut core,device,epoch,&mut writer,&events,outputs).await?;
                },
                uplink=uplinks.recv(),if ready=>{
                    let Some(uplink)=uplink else {return Ok(());};
                    let (result,event)=core.uplink(&uplink.payload,uplink.topic.as_deref());
                    if let Some(event)=event {trace(device,event);}
                    match result {
                        Err(error)=>{let _=uplink.result.send(Err(io_error(device,error)));},
                        Ok(bytes)=>{let result=write(&mut writer,&bytes).await;let failed=result.is_err();let _=uplink.result.send(result);if failed{return Err(io::Error::other("cloud uplink failed"));}}
                    }
                },
                read=reader.read(&mut chunk)=>{
                    let count=read?;
                    if count==0{return Err(io_error(device,core.eof()));}
                    let outputs=core.feed(&chunk[..count],epoch.elapsed()).map_err(|e|io_error(device,e))?;
                    perform(&mut core,device,epoch,&mut writer,&events,outputs).await?;
                }
            }
        }
    };
    tokio::select! {biased;_=stop.changed()=>Ok(()),result=operation=>result}
}
