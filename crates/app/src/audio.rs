//! Microphone → Opus frames, and remote Opus → a mix on the speakers.
//! Everything runs at 48 kHz mono, the rate Opus and WebRTC expect.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use bytes::Bytes;
use cpal::traits::{DeviceTrait as _, HostTrait as _, StreamTrait as _};
use cpal::{Device, StreamConfig};
use tokio::sync::broadcast;

const RATE: u32 = 48_000;
pub const FRAME: Duration = Duration::from_millis(20);
const FRAME_SAMPLES: usize = 960;
/// Drop queued playback beyond this, so a stall never turns into lasting delay.
const MAX_QUEUE: usize = RATE as usize / 4;

/// The running microphone and speaker streams; dropping it stops both.
pub struct Audio {
    _stop: mpsc::Sender<()>,
}

pub fn start(
    voice: broadcast::Sender<Bytes>,
    mixer: Arc<Mixer>,
    muted: Arc<AtomicBool>,
) -> Result<Audio, String> {
    let (ready_tx, ready_rx) = mpsc::channel();
    let (stop_tx, stop_rx) = mpsc::channel::<()>();
    // cpal streams are not Send, so they live on their own thread.
    std::thread::spawn(move || {
        let streams = open_streams(voice, mixer, muted);
        let ok = streams.is_ok();
        let _ = ready_tx.send(streams.as_ref().map(|_| ()).map_err(Clone::clone));
        if ok {
            let _ = stop_rx.recv(); // returns when Audio is dropped
        }
        drop(streams);
    });
    ready_rx.recv().map_err(|e| e.to_string())??;
    Ok(Audio { _stop: stop_tx })
}

fn open_streams(
    voice: broadcast::Sender<Bytes>,
    mixer: Arc<Mixer>,
    muted: Arc<AtomicBool>,
) -> Result<(cpal::Stream, cpal::Stream), String> {
    let host = cpal::default_host();
    let mic = host.default_input_device().ok_or("no microphone")?;
    let speaker = host.default_output_device().ok_or("no speaker")?;

    let mic_config = config_48k(&mic, true)?;
    let mic_channels = mic_config.channels as usize;
    let mut encoder = opus::Encoder::new(RATE, opus::Channels::Mono, opus::Application::Voip)
        .map_err(|e| e.to_string())?;
    let mut pending = Vec::with_capacity(FRAME_SAMPLES * 2);
    let mut packet = [0u8; 1500];
    let input = mic
        .build_input_stream(
            mic_config,
            move |data: &[f32], _| {
                pending.extend(
                    data.chunks(mic_channels)
                        .map(|frame| frame.iter().sum::<f32>() / mic_channels as f32),
                );
                while pending.len() >= FRAME_SAMPLES {
                    let frame: Vec<f32> = pending.drain(..FRAME_SAMPLES).collect();
                    if muted.load(Ordering::Relaxed) {
                        continue;
                    }
                    if let Ok(len) = encoder.encode_float(&frame, &mut packet) {
                        let _ = voice.send(Bytes::copy_from_slice(&packet[..len]));
                    }
                }
            },
            |e| eprintln!("kwinks: microphone: {e}"),
            None,
        )
        .map_err(|e| e.to_string())?;

    let speaker_config = config_48k(&speaker, false)?;
    let speaker_channels = speaker_config.channels as usize;
    let output = speaker
        .build_output_stream(
            speaker_config,
            move |data: &mut [f32], _| mixer.fill(data, speaker_channels),
            |e| eprintln!("kwinks: speaker: {e}"),
            None,
        )
        .map_err(|e| e.to_string())?;

    input.play().map_err(|e| e.to_string())?;
    output.play().map_err(|e| e.to_string())?;
    Ok((input, output))
}

// ponytail: requires a device that offers 48 kHz f32 (every Mac built-in does); resample if one doesn't.
fn config_48k(device: &Device, input: bool) -> Result<StreamConfig, String> {
    let configs: Vec<_> = if input {
        device.supported_input_configs().map_err(|e| e.to_string())?.collect()
    } else {
        device.supported_output_configs().map_err(|e| e.to_string())?.collect()
    };
    configs
        .into_iter()
        .filter(|c| c.sample_format() == cpal::SampleFormat::F32)
        .filter_map(|c| c.try_with_sample_rate(RATE))
        .min_by_key(|c| c.channels())
        .map(|c| c.config())
        .ok_or_else(|| "audio device does not support 48 kHz".to_owned())
}

/// Per-peer playback queues, summed into the speaker stream.
#[derive(Default)]
pub struct Mixer {
    queues: Mutex<HashMap<u64, VecDeque<f32>>>,
}

impl Mixer {
    pub fn push(&self, peer: u64, samples: &[f32]) {
        let mut queues = self.queues.lock().unwrap();
        let queue = queues.entry(peer).or_default();
        queue.extend(samples);
        if queue.len() > MAX_QUEUE {
            let excess = queue.len() - MAX_QUEUE;
            queue.drain(..excess);
        }
    }

    pub fn fill(&self, out: &mut [f32], channels: usize) {
        let mut queues = self.queues.lock().unwrap();
        for frame in out.chunks_mut(channels) {
            let sample: f32 = queues.values_mut().filter_map(VecDeque::pop_front).sum();
            frame.fill(sample.clamp(-1., 1.));
        }
    }

    pub fn remove(&self, peer: u64) {
        self.queues.lock().unwrap().remove(&peer);
    }

    pub fn clear(&self) {
        self.queues.lock().unwrap().clear();
    }
}

pub struct Decoder {
    inner: opus::Decoder,
    buf: Vec<f32>,
}

impl Decoder {
    pub fn new() -> Self {
        Self {
            inner: opus::Decoder::new(RATE, opus::Channels::Mono).expect("opus decoder"),
            buf: vec![0.; 5760], // the longest Opus frame, 120 ms
        }
    }

    pub fn decode(&mut self, packet: &[u8]) -> &[f32] {
        let n = self.inner.decode_float(packet, &mut self.buf, false).unwrap_or(0);
        &self.buf[..n]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mixer_sums_peers_and_clamps() {
        let mixer = Mixer::default();
        mixer.push(1, &[0.25, 0.75]);
        mixer.push(2, &[0.25, 0.75]);
        let mut out = [0.; 6];
        mixer.fill(&mut out, 2);
        assert_eq!(out, [0.5, 0.5, 1.0, 1.0, 0.0, 0.0]);
    }

    #[test]
    fn opus_round_trip() {
        let mut enc = opus::Encoder::new(RATE, opus::Channels::Mono, opus::Application::Voip).unwrap();
        let tone: Vec<f32> = (0..FRAME_SAMPLES).map(|i| (i as f32 * 0.05).sin() * 0.5).collect();
        let mut packet = [0u8; 1500];
        let len = enc.encode_float(&tone, &mut packet).unwrap();
        assert_eq!(Decoder::new().decode(&packet[..len]).len(), FRAME_SAMPLES);
    }
}
