//! Read-only, caller-owned account notification subscription. Never provisions appliances.
use crate::cloud::Error;
use openssl::{
    hash::MessageDigest,
    pkey::PKey,
    rsa::Rsa,
    x509::{X509NameBuilder, X509Req},
};
pub use rusthinq_cloud::api::Subscription;
use rusthinq_cloud::notifications::{self as core, Observer, Output};
use serde_json::{Value, json};
use std::{io, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    sync::{mpsc, watch},
    time::{Instant, sleep_until, timeout},
};
pub fn identity() -> Result<(String, String), Error> {
    let key = PKey::from_rsa(Rsa::generate(2048).map_err(|_| Error::Crypto)?)
        .map_err(|_| Error::Crypto)?;
    let mut name = X509NameBuilder::new().map_err(|_| Error::Crypto)?;
    name.append_entry_by_text("CN", "AWS IoT Certificate")
        .map_err(|_| Error::Crypto)?;
    name.append_entry_by_text("O", "Amazon")
        .map_err(|_| Error::Crypto)?;
    let mut csr = X509Req::builder().map_err(|_| Error::Crypto)?;
    csr.set_subject_name(&name.build())
        .map_err(|_| Error::Crypto)?;
    csr.set_pubkey(&key).map_err(|_| Error::Crypto)?;
    csr.sign(&key, MessageDigest::sha256())
        .map_err(|_| Error::Crypto)?;
    Ok((
        String::from_utf8(key.private_key_to_pem_pkcs8().map_err(|_| Error::Crypto)?)
            .map_err(|_| Error::Crypto)?,
        String::from_utf8(csr.build().to_pem().map_err(|_| Error::Crypto)?)
            .map_err(|_| Error::Crypto)?,
    ))
}
fn invalid() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "invalid notification MQTT response",
    )
}
fn error(error: core::Error) -> io::Error {
    let kind = match error.kind {
        core::Kind::Invalid => io::ErrorKind::InvalidData,
        core::Kind::TimedOut => io::ErrorKind::TimedOut,
    };
    io::Error::new(kind, error.message)
}
async fn write<S: AsyncWrite + Unpin>(stream: &mut S, bytes: &[u8]) -> io::Result<()> {
    timeout(Duration::from_secs(10), stream.write_all(bytes))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "notification write timed out"))?
}
/// Drive `rusthinq_cloud::notifications::Observer` on a stream. Owner cancels/joins.
pub async fn run<S: AsyncRead + AsyncWrite + Unpin>(
    mut stream: S,
    client_id: &str,
    filters: &[String],
    events: mpsc::Sender<Value>,
    mut stop: watch::Receiver<bool>,
) -> io::Result<()> {
    if *stop.borrow() {
        return Ok(());
    }
    let epoch = Instant::now();
    let (mut observer, connect) =
        Observer::start(client_id, filters, epoch.elapsed()).map_err(error)?;
    let mut outputs = vec![Output::Write(connect)];
    let mut buffer = [0; 4096];
    loop {
        for output in outputs.drain(..) {
            match output {
                Output::Write(bytes) => write(&mut stream, &bytes).await?,
                Output::Ready => events
                    .try_send(json!({"type":"ready"}))
                    .map_err(|_| invalid())?,
                Output::Notification(event) => events.try_send(event).map_err(|_| {
                    io::Error::new(io::ErrorKind::WouldBlock, "notification consumer exceeded")
                })?,
            }
        }
        let deadline = epoch + observer.next_deadline();
        tokio::select! {
            biased;
            _ = stop.changed() => return Ok(()),
            read = stream.read(&mut buffer) => match read? {
                0 => return Err(io::ErrorKind::UnexpectedEof.into()),
                n => outputs = observer.feed(&buffer[..n], epoch.elapsed()).map_err(error)?,
            },
            _ = sleep_until(deadline) => outputs = observer.tick(epoch.elapsed()).map_err(error)?,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusthinq_protocol::mqtt;
    const MAX: usize = 65536;
    async fn read<S: AsyncRead + Unpin>(stream: &mut S) -> io::Result<Vec<u8>> {
        let mut bytes = vec![stream.read_u8().await?];
        let length = loop {
            bytes.push(stream.read_u8().await?);
            if let Some(length) = mqtt::length(&bytes, MAX).map_err(|_| invalid())? {
                break length;
            }
        };
        let prefix = bytes.len();
        bytes.resize(length, 0);
        stream.read_exact(&mut bytes[prefix..]).await?;
        Ok(bytes)
    }
    fn string(body: &mut Vec<u8>, value: &str) {
        body.extend_from_slice(&(value.len() as u16).to_be_bytes());
        body.extend_from_slice(value.as_bytes());
    }
    #[tokio::test]
    async fn observer_subscribes_without_provisioning_and_acknowledges_notifications() {
        let (client, mut server) = tokio::io::duplex(8192);
        let (stop, stopped) = watch::channel(false);
        let (tx, mut rx) = mpsc::channel(8);
        let task = tokio::spawn(async move {
            run(
                client,
                "independent-observer",
                &["account/+/state".into()],
                tx,
                stopped,
            )
            .await
        });
        assert!(
            matches!(mqtt::decode(&read(&mut server).await.unwrap(),MAX).unwrap(),mqtt::Packet::Connect{client,..} if client=="independent-observer")
        );
        server.write_all(&[0x20, 2, 0, 0]).await.unwrap();
        assert!(
            matches!(mqtt::decode(&read(&mut server).await.unwrap(),MAX).unwrap(),mqtt::Packet::Subscribe{id:1,filters} if filters==["account/+/state"])
        );
        server.write_all(&[0x90, 3, 0, 1, 1]).await.unwrap();
        assert_eq!(rx.recv().await.unwrap()["type"], "ready");
        let mut body = Vec::new();
        string(&mut body, "account/d/state");
        body.extend_from_slice(&7u16.to_be_bytes());
        body.extend_from_slice(br#"{"deviceId":"d","power":true}"#);
        server
            .write_all(&mqtt::frame(0x32, &body, MAX).unwrap())
            .await
            .unwrap();
        let event = rx.recv().await.unwrap();
        assert_eq!(event["payload"]["deviceId"], "d");
        assert_eq!(event["topic"], "account/d/state");
        assert_eq!(read(&mut server).await.unwrap(), [0x40, 2, 0, 7]);
        stop.send_replace(true);
        tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(
            server.read_u8().await.unwrap_err().kind(),
            io::ErrorKind::UnexpectedEof
        );
    }
    #[tokio::test]
    async fn refused_subscription_is_an_error_and_never_reports_ready() {
        let (client, mut server) = tokio::io::duplex(8192);
        let (_stop, stopped) = watch::channel(false);
        let (tx, mut rx) = mpsc::channel(8);
        let task =
            tokio::spawn(
                async move { run(client, "observer", &["feed/#".into()], tx, stopped).await },
            );
        read(&mut server).await.unwrap();
        server.write_all(&[0x20, 2, 0, 0]).await.unwrap();
        read(&mut server).await.unwrap();
        server.write_all(&[0x90, 3, 0, 1, 0x80]).await.unwrap();
        assert!(task.await.unwrap().is_err());
        assert!(rx.recv().await.is_none());
    }
}
