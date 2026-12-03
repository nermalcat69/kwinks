//! A room-wide call as a WebRTC mesh: one peer connection per other member,
//! carrying Opus audio and a data channel for screen frames.
//!
//! Signaling rides the room socket as `{"type":"signal","to":id,"data":…}`.
//! Joining announces `call` to everyone; between two members in the call,
//! the lower id makes the offer, so simultaneous joins never collide.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use rtc::media::Sample;
use rtc::media_stream::MediaStreamTrack;
use rtc::rtp_transceiver::rtp_sender::{
    RTCRtpCodec, RTCRtpCodingParameters, RTCRtpEncodingParameters, RtpCodecKind,
};
use serde_json::{Value, json};
use tokio::sync::{broadcast, mpsc};
use webrtc::data_channel::DataChannel;
use webrtc::media_stream::track_local::TrackLocal;
use webrtc::media_stream::track_local::static_sample::TrackLocalStaticSample;
use webrtc::media_stream::track_remote::{TrackRemote, TrackRemoteEvent};
use webrtc::peer_connection::{
    MediaEngine, PeerConnection, PeerConnectionBuilder, PeerConnectionEventHandler,
    RTCConfigurationBuilder, RTCIceCandidateInit, RTCIceServer, RTCPeerConnectionIceEvent,
    RTCPeerConnectionState, RTCSessionDescription, Registry, register_default_interceptors,
};
use webrtc::rtp_transceiver::RtpSender;

use crate::audio::{self, Audio, Mixer};
use crate::net::{Event, Wire};
use crate::screen;

// ponytail: STUN only; peers behind symmetric NAT need TURN (Cloudflare Realtime TURN).
const STUN: &str = "stun:stun.cloudflare.com:3478";

/// Reported by peer connection handlers back to the room task.
pub enum Internal {
    Candidate(u64, RTCIceCandidateInit),
    DataChannel(u64, Arc<dyn DataChannel>),
    Failed(u64),
}

struct Link {
    pc: Arc<dyn PeerConnection>,
    /// Set once the data channel exists; the screen writer reads it.
    channel: Arc<Mutex<Option<Arc<dyn DataChannel>>>>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

pub struct Call {
    me: u64,
    /// Everyone else in the room.
    room: HashSet<u64>,
    out: mpsc::UnboundedSender<Wire>,
    ui: async_channel::Sender<Event>,
    internal_tx: mpsc::UnboundedSender<Internal>,
    internal_rx: mpsc::UnboundedReceiver<Internal>,
    /// Other peers we have heard are in the call.
    members: HashSet<u64>,
    links: HashMap<u64, Link>,
    audio: Option<Audio>,
    mixer: Arc<Mixer>,
    muted: Arc<AtomicBool>,
    /// Encoded Opus frames from our microphone.
    voice: broadcast::Sender<Bytes>,
    /// JPEG screen frames while we share; `None` means stopped.
    screen: broadcast::Sender<Option<Bytes>>,
    sharing: Option<tokio::task::JoinHandle<()>>,
}

impl Call {
    pub fn new(out: mpsc::UnboundedSender<Wire>, ui: async_channel::Sender<Event>) -> Self {
        let (internal_tx, internal_rx) = mpsc::unbounded_channel();
        Self {
            me: 0,
            room: HashSet::new(),
            out,
            ui,
            internal_tx,
            internal_rx,
            members: HashSet::new(),
            links: HashMap::new(),
            audio: None,
            mixer: Arc::default(),
            muted: Arc::default(),
            voice: broadcast::channel(64).0,
            screen: broadcast::channel(4).0,
            sharing: None,
        }
    }

    pub fn set_me(&mut self, id: u64, peers: impl IntoIterator<Item = u64>) {
        self.me = id;
        self.room = peers.into_iter().collect();
    }

    pub fn on_peer_joined(&mut self, peer: u64) {
        self.room.insert(peer);
    }

    fn signal_all(&self, data: Value) {
        for &peer in &self.room {
            self.signal(peer, data.clone());
        }
    }

    fn in_call(&self) -> bool {
        self.audio.is_some()
    }

    pub async fn next_internal(&mut self) -> Option<Internal> {
        self.internal_rx.recv().await
    }

    fn signal(&self, to: u64, data: Value) {
        let _ = self.out.send(Wire {
            kind: "signal".into(),
            to,
            data: Some(data),
            ..Wire::default()
        });
    }

    async fn report_members(&self) {
        let mut ids: Vec<u64> = self.members.iter().copied().collect();
        if self.in_call() {
            ids.push(self.me);
        }
        ids.sort_unstable();
        let _ = self.ui.send(Event::CallMembers(ids)).await;
    }

    pub async fn join(&mut self) {
        if self.in_call() {
            return;
        }
        match audio::start(self.voice.clone(), self.mixer.clone(), self.muted.clone()) {
            Ok(audio) => self.audio = Some(audio),
            Err(err) => {
                eprintln!("kwinks: audio unavailable: {err}");
                return;
            }
        }
        // ponytail: the server keeps no call roster, so we announce to the whole room.
        self.signal_all(json!({ "kind": "call" }));
        self.report_members().await;
    }

    pub async fn leave(&mut self) {
        if !self.in_call() {
            return;
        }
        self.set_sharing(false).await;
        self.signal_all(json!({ "kind": "bye" }));
        for (_, link) in self.links.drain() {
            close(link).await;
        }
        self.audio = None;
        self.mixer.clear();
        self.report_members().await;
    }

    pub fn set_muted(&self, muted: bool) {
        self.muted.store(muted, Ordering::Relaxed);
    }

    pub async fn set_sharing(&mut self, on: bool) {
        if let Some(task) = self.sharing.take() {
            task.abort();
            let _ = self.screen.send(None);
        }
        if on && self.in_call() {
            self.sharing = Some(tokio::spawn(screen::capture(self.screen.clone())));
        }
    }

    pub async fn on_peer_left(&mut self, peer: u64) {
        self.room.remove(&peer);
        self.drop_member(peer).await;
    }

    /// `peer` left the call (or the room).
    async fn drop_member(&mut self, peer: u64) {
        self.members.remove(&peer);
        if let Some(link) = self.links.remove(&peer) {
            close(link).await;
        }
        self.mixer.remove(peer);
        let _ = self.ui.send(Event::Screen(peer, None)).await;
        self.report_members().await;
    }

    pub async fn on_signal(&mut self, from: u64, data: Value) {
        let kind = data["kind"].as_str().unwrap_or_default();
        let result = match kind {
            "call" => {
                let new = self.members.insert(from);
                if self.in_call() && !self.links.contains_key(&from) {
                    if self.me < from {
                        self.offer(from).await
                    } else {
                        // Let the lower id offer; it may not know we are in the call.
                        if new {
                            self.signal(from, json!({ "kind": "call" }));
                        }
                        Ok(())
                    }
                } else {
                    Ok(())
                }
            }
            "offer" => self.answer(from, &data).await,
            "answer" => match (self.links.get(&from), sdp(&data)) {
                (Some(link), Some(desc)) => link.pc.set_remote_description(desc).await.map_err(err),
                _ => Ok(()),
            },
            "candidate" => match (self.links.get(&from), serde_json::from_value(data["candidate"].clone())) {
                (Some(link), Ok(candidate)) => link.pc.add_ice_candidate(candidate).await.map_err(err),
                _ => Ok(()),
            },
            "bye" => {
                self.drop_member(from).await;
                Ok(())
            }
            _ => Ok(()),
        };
        if let Err(e) = result {
            eprintln!("kwinks: call signal {kind} from {from}: {e}");
        }
        if kind == "call" {
            self.report_members().await;
        }
    }

    pub async fn on_internal(&mut self, internal: Internal) {
        match internal {
            Internal::Candidate(peer, candidate) => {
                self.signal(peer, json!({ "kind": "candidate", "candidate": candidate }));
            }
            Internal::DataChannel(peer, channel) => {
                if let Some(link) = self.links.get_mut(&peer) {
                    *link.channel.lock().unwrap() = Some(channel.clone());
                    link.tasks
                        .push(tokio::spawn(screen::receive(peer, channel, self.ui.clone())));
                }
            }
            Internal::Failed(peer) => {
                if let Some(link) = self.links.remove(&peer) {
                    close(link).await;
                }
            }
        }
    }

    async fn offer(&mut self, peer: u64) -> Result<(), String> {
        let link = self.link(peer).await?;
        let channel = link.pc.create_data_channel("screen", None).await.map_err(err)?;
        let offer = link.pc.create_offer(None).await.map_err(err)?;
        link.pc.set_local_description(offer.clone()).await.map_err(err)?;
        self.links.insert(peer, link);
        self.on_internal(Internal::DataChannel(peer, channel)).await;
        self.signal(peer, json!({ "kind": "offer", "sdp": offer }));
        Ok(())
    }

    async fn answer(&mut self, peer: u64, data: &Value) -> Result<(), String> {
        if !self.in_call() {
            return Ok(());
        }
        let desc = sdp(data).ok_or("offer without sdp")?;
        if let Some(old) = self.links.remove(&peer) {
            close(old).await;
        }
        self.members.insert(peer);
        let link = self.link(peer).await?;
        link.pc.set_remote_description(desc).await.map_err(err)?;
        let answer = link.pc.create_answer(None).await.map_err(err)?;
        link.pc.set_local_description(answer.clone()).await.map_err(err)?;
        self.links.insert(peer, link);
        self.signal(peer, json!({ "kind": "answer", "sdp": answer }));
        self.report_members().await;
        Ok(())
    }

    /// A peer connection to `peer` with our microphone track attached.
    async fn link(&self, peer: u64) -> Result<Link, String> {
        let mut media = MediaEngine::default();
        media.register_default_codecs().map_err(err)?;
        let registry = register_default_interceptors(Registry::new(), &mut media).map_err(err)?;
        let config = RTCConfigurationBuilder::new()
            .with_ice_servers(vec![RTCIceServer {
                urls: vec![STUN.to_owned()],
                ..Default::default()
            }])
            .build();
        let handler = Handler {
            peer,
            internal: self.internal_tx.clone(),
            mixer: self.mixer.clone(),
        };
        let pc: Arc<dyn PeerConnection> = Arc::new(
            PeerConnectionBuilder::new()
                .with_configuration(config)
                .with_media_engine(media)
                .with_interceptor_registry(registry)
                .with_handler(Arc::new(handler))
                .with_udp_addrs(vec!["0.0.0.0:0"])
                .build()
                .await
                .map_err(err)?,
        );

        let ssrc = rand_ssrc();
        let track = Arc::new(
            TrackLocalStaticSample::new(
                Instant::now(),
                MediaStreamTrack::new(
                    format!("kwinks-{}", self.me),
                    format!("kwinks-voice-{}", self.me),
                    "voice".to_owned(),
                    RtpCodecKind::Audio,
                    vec![RTCRtpEncodingParameters {
                        rtp_coding_parameters: RTCRtpCodingParameters {
                            ssrc: Some(ssrc),
                            ..Default::default()
                        },
                        codec: opus_codec(),
                        ..Default::default()
                    }],
                ),
            )
            .map_err(err)?,
        );
        let sender = pc
            .add_track(track.clone() as Arc<dyn TrackLocal>)
            .await
            .map_err(err)?;

        let channel = Arc::new(Mutex::new(None));
        let tasks = vec![
            tokio::spawn(send_voice(track, sender, ssrc, self.voice.subscribe())),
            tokio::spawn(screen::send(channel.clone(), self.screen.subscribe())),
        ];
        Ok(Link { pc, channel, tasks })
    }
}

async fn close(link: Link) {
    for task in link.tasks {
        task.abort();
    }
    let _ = link.pc.close().await;
}

fn sdp(data: &Value) -> Option<RTCSessionDescription> {
    serde_json::from_value(data["sdp"].clone()).ok()
}

fn err(e: impl std::fmt::Display) -> String {
    e.to_string()
}

fn rand_ssrc() -> u32 {
    use std::hash::{BuildHasher as _, RandomState};
    RandomState::new().hash_one(Instant::now()) as u32
}

fn opus_codec() -> RTCRtpCodec {
    RTCRtpCodec {
        mime_type: "audio/opus".to_owned(),
        clock_rate: 48000,
        channels: 2,
        sdp_fmtp_line: "minptime=10;useinbandfec=1".to_owned(),
        rtcp_feedback: vec![],
    }
}

/// Writes our encoded microphone frames to one peer's audio track.
async fn send_voice(
    track: Arc<TrackLocalStaticSample>,
    sender: Arc<dyn RtpSender>,
    ssrc: u32,
    mut frames: broadcast::Receiver<Bytes>,
) {
    // The payload type is only known once the answer is in.
    let payload_type = loop {
        if let Ok(params) = sender.get_parameters().await
            && let Some(codec) = params.rtp_parameters.codecs.first()
        {
            break codec.payload_type;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    loop {
        match frames.recv().await {
            Ok(frame) => {
                let sample = Sample {
                    data: frame,
                    duration: audio::FRAME,
                    ..Sample::new(Instant::now())
                };
                if track
                    .sample_writer(ssrc, payload_type)
                    .write_sample(&sample)
                    .await
                    .is_err()
                {
                    return;
                }
            }
            Err(broadcast::error::RecvError::Lagged(_)) => continue,
            Err(broadcast::error::RecvError::Closed) => return,
        }
    }
}

struct Handler {
    peer: u64,
    internal: mpsc::UnboundedSender<Internal>,
    mixer: Arc<Mixer>,
}

#[async_trait::async_trait]
impl PeerConnectionEventHandler for Handler {
    async fn on_ice_candidate(&self, event: RTCPeerConnectionIceEvent) {
        if let Ok(candidate) = event.candidate.to_json() {
            let _ = self.internal.send(Internal::Candidate(self.peer, candidate));
        }
    }

    async fn on_connection_state_change(&self, state: RTCPeerConnectionState) {
        eprintln!("kwinks: call link to {} is {state}", self.peer);
        if state == RTCPeerConnectionState::Failed {
            let _ = self.internal.send(Internal::Failed(self.peer));
        }
    }

    async fn on_data_channel(&self, channel: Arc<dyn DataChannel>) {
        let _ = self.internal.send(Internal::DataChannel(self.peer, channel));
    }

    async fn on_track(&self, track: Arc<dyn TrackRemote>) {
        let (peer, mixer) = (self.peer, self.mixer.clone());
        tokio::spawn(async move {
            let mut decoder = audio::Decoder::new();
            while let Some(event) = track.poll().await {
                if let TrackRemoteEvent::OnRtpPacket(packet) = event {
                    mixer.push(peer, decoder.decode(&packet.payload));
                }
            }
        });
    }
}

/// Splits a screen frame into data channel messages: `[index u16][count u16]` + bytes.
pub fn chunks(frame: &[u8]) -> Vec<BytesMut> {
    const CHUNK: usize = 16 * 1024;
    let count = frame.len().div_ceil(CHUNK).max(1) as u16;
    frame
        .chunks(CHUNK)
        .enumerate()
        .map(|(i, part)| {
            let mut msg = BytesMut::with_capacity(4 + part.len());
            msg.extend_from_slice(&(i as u16).to_be_bytes());
            msg.extend_from_slice(&count.to_be_bytes());
            msg.extend_from_slice(part);
            msg
        })
        .collect()
}

/// Reassembles frames from an ordered, reliable channel.
#[derive(Default)]
pub struct Reassembler {
    buf: Vec<u8>,
}

impl Reassembler {
    pub fn push(&mut self, msg: &[u8]) -> Option<Vec<u8>> {
        let (index, count) = (
            u16::from_be_bytes([*msg.first()?, *msg.get(1)?]),
            u16::from_be_bytes([*msg.get(2)?, *msg.get(3)?]),
        );
        if index == 0 {
            self.buf.clear();
        }
        self.buf.extend_from_slice(&msg[4..]);
        (index + 1 == count).then(|| std::mem::take(&mut self.buf))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frames_round_trip_through_chunks() {
        let frame: Vec<u8> = (0..50_000u32).map(|i| i as u8).collect();
        let mut r = Reassembler::default();
        let parts = chunks(&frame);
        assert_eq!(parts.len(), 4);
        let out: Vec<_> = parts.iter().filter_map(|p| r.push(p)).collect();
        assert_eq!(out, vec![frame]);
        assert_eq!(r.push(&chunks(b"hi")[0]), Some(b"hi".to_vec()));
    }
}
