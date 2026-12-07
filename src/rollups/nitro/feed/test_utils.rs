use std::net::SocketAddr;

use super::broadcaster::{Broadcaster, BroadcasterConfig};
use super::client::{FEED_CLIENT_VERSION, HEADER_FEED_CLIENT_VERSION, HEADER_REQUESTED_SEQ_NUM};
use super::message::{BroadcastFeedMessage, BroadcastMessage};
use super::ws_server::WsBroadcastServerConfig;
use crate::rollups::nitro::types::MessageWithMetadata;
use yawc::frame::Frame;
use yawc::{HttpRequest, WebSocket};

pub fn test_broadcaster_config() -> BroadcasterConfig {
    BroadcasterConfig {
        ws_server: WsBroadcastServerConfig {
            addr: "127.0.0.1".to_string(),
            port: 0,
            ..Default::default()
        },
        ..Default::default()
    }
}

pub fn empty_msg() -> MessageWithMetadata {
    MessageWithMetadata::default()
}

pub async fn start_test_broadcaster(chain_id: u64) -> (Broadcaster, SocketAddr) {
    let b = Broadcaster::new(test_broadcaster_config(), chain_id);
    let addr = b.start().await.expect("start broadcaster");
    (b, addr)
}

pub async fn connect_ws(addr: SocketAddr, requested_seq_num: u64) -> yawc::TcpWebSocket {
    let url: url::Url = format!("ws://{addr}/feed").parse().expect("valid ws url");
    let request = HttpRequest::builder()
        .header(HEADER_FEED_CLIENT_VERSION, FEED_CLIENT_VERSION.to_string())
        .header(HEADER_REQUESTED_SEQ_NUM, requested_seq_num.to_string());
    WebSocket::connect(url)
        .with_request(request)
        .await
        .expect("ws connect")
}

pub fn recv_broadcast_msg(frame: Frame) -> BroadcastMessage {
    let payload = frame.into_payload();
    serde_json::from_slice(&payload).expect("valid json")
}

pub fn pick_free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .expect("bind")
        .local_addr()
        .expect("local_addr")
        .port()
}

/// Public unsigned mainnet size quantiles, assigned synthetic sequence numbers and
/// signed exclusively with a fixed, test-only signer. The tail is overweighted.
pub(crate) fn capacity_feed_message(seq: u64) -> BroadcastFeedMessage {
    use super::message::BroadcastFeedMessage;
    use crate::rollups::nitro::nitro::signature_hash;
    use secp256k1::{Message, Secp256k1, SecretKey};
    use std::sync::OnceLock;
    static FIXTURE: OnceLock<Vec<BroadcastFeedMessage>> = OnceLock::new();
    let fixture = FIXTURE.get_or_init(|| {
        let value: serde_json::Value =
            serde_json::from_str(include_str!("mainnet_capacity_fixture.json")).unwrap();
        serde_json::from_value(value["messages"].clone()).unwrap()
    });
    let mut message = fixture[(seq as usize - 1) % fixture.len()].clone();
    message.sequence_number = seq;
    if let Ok(size) = std::env::var("CAS_CAPACITY_PAYLOAD_BYTES") {
        let l2 = &mut message.message.message.as_mut().unwrap().l2msg;
        l2.resize(size.parse().unwrap(), 0x5a);
    }
    static SIGNER: OnceLock<Secp256k1<secp256k1::All>> = OnceLock::new();
    let signer = SIGNER.get_or_init(Secp256k1::new);
    let hash = signature_hash(&message, 33139).unwrap();
    let signature = signer.sign_ecdsa_recoverable(
        Message::from_digest(hash.0),
        &SecretKey::from_byte_array([1; 32]).unwrap(),
    );
    let (recovery, compact) = signature.serialize_compact();
    message.signature = compact.to_vec();
    message.signature.push(i32::from(recovery) as u8);
    message
}

pub(crate) fn capacity_entries() -> usize {
    std::env::var("CAS_CAPACITY_ENTRIES")
        .map(|s| s.parse().unwrap())
        .unwrap_or(20_000)
}
