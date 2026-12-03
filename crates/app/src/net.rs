//! The room connection: one tokio task owns the WebSocket and the call, and
//! talks to the UI only through channels.

use std::sync::LazyLock;

use futures_util::{SinkExt as _, StreamExt as _};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message as WsMessage;

use crate::call::Call;

/// One runtime for networking and media; GPUI keeps its own executor.
pub static RT: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("tokio runtime")
});

/// A frame on the wire, mirroring `server/main.go`'s `Message`.
#[derive(Serialize, Deserialize, Default, Clone, Debug)]
#[serde(default)]
pub struct Wire {
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(skip_serializing_if = "is_zero")]
    pub from: u64,
    #[serde(skip_serializing_if = "is_zero")]
    pub to: u64,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub name: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub text: String,
    pub ts: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
    pub id: u64,
    pub peers: Vec<Peer>,
    pub history: Vec<Wire>,
}

fn is_zero(n: &u64) -> bool {
    *n == 0
}

#[derive(Serialize, Deserialize, Default, Clone, Debug)]
pub struct Peer {
    pub id: u64,
    pub name: String,
}

/// What the UI hears about.
pub enum Event {
    /// A room frame: hello, join, leave or chat.
    Room(Wire),
    /// Who is in the call, including us when we are.
    CallMembers(Vec<u64>),
    /// A screen frame (JPEG) from a peer, or `None` when they stop sharing.
    Screen(u64, Option<Vec<u8>>),
    Closed(String),
}

/// What the UI asks for.
pub enum Command {
    Chat(String),
    JoinCall,
    LeaveCall,
    SetMuted(bool),
    SetSharing(bool),
}

/// Connects to `ws(s)://host/rooms/<room>/ws?name=<name>` and runs the room
/// until the socket closes or the returned sender is dropped.
pub fn connect(url: String, ui: async_channel::Sender<Event>) -> mpsc::UnboundedSender<Command> {
    let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
    RT.spawn(async move {
        let reason = match run(url, ui.clone(), cmd_rx).await {
            Ok(()) => "Disconnected".to_owned(),
            Err(err) => err,
        };
        let _ = ui.send(Event::Closed(reason)).await;
    });
    cmd_tx
}

async fn run(
    url: String,
    ui: async_channel::Sender<Event>,
    mut commands: mpsc::UnboundedReceiver<Command>,
) -> Result<(), String> {
    let (ws, _) = tokio_tungstenite::connect_async(url.as_str())
        .await
        .map_err(|e| format!("Could not connect: {e}"))?;
    let (mut sink, mut stream) = ws.split();
    // Everything bound for the server, from the UI and from the call.
    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<Wire>();
    let mut call = Call::new(out_tx.clone(), ui.clone());

    loop {
        tokio::select! {
            frame = stream.next() => {
                let text = match frame {
                    Some(Ok(WsMessage::Text(text))) => text,
                    Some(Ok(WsMessage::Close(_))) | None => return Ok(()),
                    Some(Ok(_)) => continue,
                    Some(Err(e)) => return Err(format!("Connection lost: {e}")),
                };
                let Ok(wire) = serde_json::from_str::<Wire>(&text) else { continue };
                match wire.kind.as_str() {
                    "signal" => call.on_signal(wire.from, wire.data.unwrap_or_default()).await,
                    "hello" => {
                        call.set_me(wire.id, wire.peers.iter().map(|p| p.id));
                        let _ = ui.send(Event::Room(wire)).await;
                    }
                    "leave" => {
                        call.on_peer_left(wire.from).await;
                        let _ = ui.send(Event::Room(wire)).await;
                    }
                    "join" => {
                        call.on_peer_joined(wire.from);
                        let _ = ui.send(Event::Room(wire)).await;
                    }
                    _ => { let _ = ui.send(Event::Room(wire)).await; }
                }
            }
            command = commands.recv() => match command {
                None => {
                    call.leave().await;
                    let _ = sink.close().await;
                    return Ok(());
                }
                Some(Command::Chat(text)) => {
                    let _ = out_tx.send(Wire { kind: "chat".into(), text, ..Wire::default() });
                }
                Some(Command::JoinCall) => call.join().await,
                Some(Command::LeaveCall) => call.leave().await,
                Some(Command::SetMuted(muted)) => call.set_muted(muted),
                Some(Command::SetSharing(on)) => call.set_sharing(on).await,
            },
            Some(wire) = out_rx.recv() => {
                let json = serde_json::to_string(&wire).expect("wire serializes");
                sink.send(WsMessage::text(json)).await.map_err(|e| format!("Connection lost: {e}"))?;
            }
            Some(internal) = call.next_internal() => call.on_internal(internal).await,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    async fn next(rx: &async_channel::Receiver<Event>, want: impl Fn(&Event) -> bool) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while let Ok(event) = rx.recv().await {
                if want(&event) {
                    return;
                }
            }
            panic!("channel closed");
        })
        .await
        .expect("timed out");
    }

    /// Needs `server` running: `PORT=8787 go run ./server`. Uses the real microphone.
    #[test]
    #[ignore]
    fn two_clients_chat_and_call() {
        let base = std::env::var("KWINKS_SERVER").unwrap_or("ws://localhost:8787".into());
        let room = format!("e2e{}", std::process::id());
        let (a_tx, a_rx) = async_channel::unbounded();
        let (b_tx, b_rx) = async_channel::unbounded();
        let a = connect(format!("{base}/rooms/{room}/ws?name=ann"), a_tx);
        RT.block_on(next(&a_rx, |e| matches!(e, Event::Room(w) if w.kind == "hello")));
        let b = connect(format!("{base}/rooms/{room}/ws?name=bob"), b_tx);
        RT.block_on(next(&b_rx, |e| matches!(e, Event::Room(w) if w.kind == "hello")));

        a.send(Command::Chat("hi bob".into())).unwrap();
        RT.block_on(next(&b_rx, |e| matches!(e, Event::Room(w) if w.text == "hi bob")));

        a.send(Command::JoinCall).unwrap();
        b.send(Command::JoinCall).unwrap();
        RT.block_on(next(&a_rx, |e| matches!(e, Event::CallMembers(ids) if ids.len() == 2)));
        RT.block_on(next(&b_rx, |e| matches!(e, Event::CallMembers(ids) if ids.len() == 2)));
        // Let ICE and DTLS finish; the log shows "call link to N is connected".
        std::thread::sleep(Duration::from_secs(4));

        // Needs Screen Recording permission for the terminal running the test.
        a.send(Command::SetSharing(true)).unwrap();
        RT.block_on(next(&b_rx, |e| matches!(e, Event::Screen(_, Some(jpeg)) if jpeg.starts_with(&[0xFF, 0xD8]))));
        a.send(Command::SetSharing(false)).unwrap();
        RT.block_on(next(&b_rx, |e| matches!(e, Event::Screen(_, None))));

        b.send(Command::LeaveCall).unwrap();
        RT.block_on(next(&a_rx, |e| matches!(e, Event::CallMembers(ids) if ids.len() == 1)));
    }
}
