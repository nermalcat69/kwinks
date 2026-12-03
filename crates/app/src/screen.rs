//! Screen sharing as JPEG frames over each peer's data channel.
// ponytail: ~5 fps JPEG, not a video codec; move to a VP8/H.264 track if motion matters.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use tokio::sync::broadcast;
use webrtc::data_channel::{DataChannel, DataChannelEvent};

use crate::call::{Reassembler, chunks};
use crate::net::Event;

const INTERVAL: Duration = Duration::from_millis(200);
const MAX_WIDTH: u32 = 1600;
/// Skip a frame for a peer whose channel still holds this much unsent data.
const BACKLOG: usize = 1 << 20;
/// A one-byte message that means "stopped sharing".
const STOP: &[u8] = &[0];

/// Captures the primary display until aborted.
pub async fn capture(frames: broadcast::Sender<Option<Bytes>>) {
    let mut tick = tokio::time::interval(INTERVAL);
    loop {
        tick.tick().await;
        match tokio::task::spawn_blocking(grab).await {
            Ok(Ok(jpeg)) => {
                let _ = frames.send(Some(jpeg.into()));
            }
            Ok(Err(e)) => {
                eprintln!("kwinks: screen capture: {e}");
                return;
            }
            Err(_) => return,
        }
    }
}

fn grab() -> Result<Vec<u8>, String> {
    let monitors = xcap::Monitor::all().map_err(|e| e.to_string())?;
    let monitor = monitors
        .iter()
        .find(|m| m.is_primary().unwrap_or(false))
        .or(monitors.first())
        .ok_or("no display")?;
    let shot = monitor.capture_image().map_err(|e| e.to_string())?;
    let (w, h) = shot.dimensions();
    let shot = if w > MAX_WIDTH {
        image::imageops::thumbnail(&shot, MAX_WIDTH, h * MAX_WIDTH / w)
    } else {
        shot
    };
    let rgb = image::DynamicImage::ImageRgba8(shot).into_rgb8();
    let mut jpeg = Vec::new();
    image::codecs::jpeg::JpegEncoder::new_with_quality(&mut jpeg, 60)
        .encode_image(&rgb)
        .map_err(|e| e.to_string())?;
    Ok(jpeg)
}

/// Sends our frames to one peer once its data channel exists.
pub async fn send(
    channel: Arc<Mutex<Option<Arc<dyn DataChannel>>>>,
    mut frames: broadcast::Receiver<Option<Bytes>>,
) {
    loop {
        let frame = match frames.recv().await {
            Ok(frame) => frame,
            Err(broadcast::error::RecvError::Lagged(_)) => continue,
            Err(broadcast::error::RecvError::Closed) => return,
        };
        let Some(dc) = channel.lock().unwrap().clone() else {
            continue;
        };
        match frame {
            Some(jpeg) => {
                if dc.outstanding_bytes().await.unwrap_or(0) > BACKLOG {
                    continue;
                }
                for part in chunks(&jpeg) {
                    if dc.send(part).await.is_err() {
                        break;
                    }
                }
            }
            None => {
                let _ = dc.send(BytesMut::from(STOP)).await;
            }
        }
    }
}

/// Turns a peer's data channel messages into screen frames for the UI.
pub async fn receive(peer: u64, dc: Arc<dyn DataChannel>, ui: async_channel::Sender<Event>) {
    let mut frames = Reassembler::default();
    while let Some(event) = dc.poll().await {
        match event {
            DataChannelEvent::OnMessage(msg) if msg.data.as_ref() == STOP => {
                let _ = ui.send(Event::Screen(peer, None)).await;
            }
            DataChannelEvent::OnMessage(msg) => {
                if let Some(jpeg) = frames.push(&msg.data) {
                    let _ = ui.send(Event::Screen(peer, Some(jpeg))).await;
                }
            }
            DataChannelEvent::OnClose => break,
            _ => {}
        }
    }
    let _ = ui.send(Event::Screen(peer, None)).await;
}
