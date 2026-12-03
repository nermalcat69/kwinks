//! The one window: a connect form, then the room — people, messages, call
//! controls and whoever is sharing their screen.

use std::collections::BTreeMap;
use std::sync::Arc;

use gpui_kit::component::button::{Button, ButtonVariants as _};
use gpui_kit::component::input::{Input, InputEvent, InputState};
use gpui_kit::component::{ActiveTheme as _, Sizable as _, TitleBar, h_flex, v_flex};
use gpui_kit::{
    AppContext as _, Context, Entity, FontWeight, Image, ImageFormat, InteractiveElement as _, IntoElement,
    ObjectFit, ParentElement as _, Render, ScrollHandle, SharedString,
    StatefulInteractiveElement as _, Styled as _, StyledImage as _, Subscription, Window, div,
    img, prelude::FluentBuilder as _,
};
use tokio::sync::mpsc::UnboundedSender;

use crate::net::{self, Command, Event, Wire};

const DEFAULT_SERVER: &str = "ws://localhost:8787";

struct Line {
    name: SharedString,
    text: SharedString,
    mine: bool,
}

/// What we know once connected.
struct Room {
    name: String,
    my_name: SharedString,
    me: u64,
    commands: UnboundedSender<Command>,
    peers: BTreeMap<u64, SharedString>,
    lines: Vec<Line>,
    call: Vec<u64>,
    muted: bool,
    sharing: bool,
    /// The latest frame from each peer sharing their screen.
    screens: BTreeMap<u64, Arc<Image>>,
}

pub struct Chat {
    server: Entity<InputState>,
    room_input: Entity<InputState>,
    name: Entity<InputState>,
    message: Entity<InputState>,
    room: Option<Room>,
    status: Option<SharedString>,
    scroll: ScrollHandle,
    _subscriptions: Vec<Subscription>,
}

impl Chat {
    pub fn new(window: &mut Window, cx: &mut Context<Self>) -> Self {
        let input = |placeholder: &str, value: &str, window: &mut Window, cx: &mut Context<Self>| {
            let (placeholder, value) = (placeholder.to_owned(), value.to_owned());
            cx.new(|cx| {
                InputState::new(window, cx)
                    .placeholder(placeholder)
                    .default_value(value)
            })
        };
        let user = std::env::var("USER").unwrap_or_default();
        let server = input("Server", DEFAULT_SERVER, window, cx);
        let room_input = input("Room", "lobby", window, cx);
        let name = input("Your name", &user, window, cx);
        let message = input("Message", "", window, cx);

        let mut subscriptions = vec![cx.subscribe_in(&message, window, |this, state, event, window, cx| {
            if let InputEvent::PressEnter { .. } = event {
                let text = state.read(cx).value().trim().to_owned();
                if !text.is_empty() && this.send(Command::Chat(text)) {
                    state.update(cx, |state, cx| state.set_value("", window, cx));
                }
            }
        })];
        for field in [&server, &room_input, &name] {
            subscriptions.push(cx.subscribe_in(field, window, |this, _, event, window, cx| {
                if let InputEvent::PressEnter { .. } = event {
                    this.connect(window, cx);
                }
            }));
        }
        Self {
            server,
            room_input,
            name,
            message,
            room: None,
            status: None,
            scroll: ScrollHandle::new(),
            _subscriptions: subscriptions,
        }
    }

    fn send(&self, command: Command) -> bool {
        self.room
            .as_ref()
            .is_some_and(|room| room.commands.send(command).is_ok())
    }

    fn connect(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.room.is_some() {
            return;
        }
        let value = |input: &Entity<InputState>| input.read(cx).value().trim().to_owned();
        let (server, room, name) = (value(&self.server), value(&self.room_input), value(&self.name));
        if server.is_empty() || room.is_empty() || name.is_empty() {
            self.status = Some("Server, room and name are all required.".into());
            cx.notify();
            return;
        }
        let url = format!(
            "{}/rooms/{}/ws?name={}",
            server.trim_end_matches('/'),
            encode(&room),
            encode(&name)
        );
        let (ui_tx, ui_rx) = async_channel::unbounded();
        let commands = net::connect(url, ui_tx);
        self.room = Some(Room {
            name: room,
            my_name: name.into(),
            me: 0,
            commands,
            peers: BTreeMap::new(),
            lines: Vec::new(),
            call: Vec::new(),
            muted: false,
            sharing: false,
            screens: BTreeMap::new(),
        });
        self.status = Some("Connecting…".into());
        self.message.update(cx, |m, cx| m.focus(window, cx));
        cx.spawn(async move |this, cx| {
            while let Ok(event) = ui_rx.recv().await {
                if this.update(cx, |this, cx| this.apply(event, cx)).is_err() {
                    return;
                }
            }
        })
        .detach();
        cx.notify();
    }

    fn apply(&mut self, event: Event, cx: &mut Context<Self>) {
        let Some(room) = self.room.as_mut() else { return };
        match event {
            Event::Room(wire) => self.status = room.apply(wire, &self.scroll),
            Event::CallMembers(ids) => room.call = ids,
            Event::Screen(peer, frame) => {
                let old = match frame {
                    Some(jpeg) => room
                        .screens
                        .insert(peer, Arc::new(Image::from_bytes(ImageFormat::Jpeg, jpeg))),
                    None => room.screens.remove(&peer),
                };
                // Each frame is a new image; free the last one's cached texture.
                if let Some(old) = old {
                    old.remove_asset(cx);
                }
            }
            Event::Closed(reason) => {
                for (_, image) in std::mem::take(&mut room.screens) {
                    image.remove_asset(cx);
                }
                self.room = None;
                self.status = Some(reason.into());
            }
        }
        cx.notify();
    }

    fn render_connect(&self, cx: &mut Context<Self>) -> impl IntoElement {
        v_flex()
            .size_full()
            .items_center()
            .justify_center()
            .child(
                v_flex()
                    .w_96()
                    .gap_3()
                    .child(div().text_2xl().font_weight(FontWeight::BOLD).child("kwinks"))
                    .child(Input::new(&self.server))
                    .child(Input::new(&self.room_input))
                    .child(Input::new(&self.name))
                    .child(
                        Button::new("connect")
                            .primary()
                            .label("Join room")
                            .on_click(cx.listener(|this, _, window, cx| this.connect(window, cx))),
                    )
                    .when_some(self.status.clone(), |el, status| {
                        el.child(div().text_sm().text_color(cx.theme().muted_foreground).child(status))
                    }),
            )
    }

    fn render_room(&self, room: &Room, cx: &mut Context<Self>) -> impl IntoElement {
        let theme = cx.theme();
        let in_call = room.call.contains(&room.me);
        let name_of = |id: u64| room.peers.get(&id).cloned().unwrap_or_else(|| "?".into());

        let people = v_flex()
            .w_48()
            .flex_shrink_0()
            .p_3()
            .gap_1()
            .border_r_1()
            .border_color(theme.border)
            .child(div().text_xs().text_color(theme.muted_foreground).child("PEOPLE"))
            .children(room.peers.iter().map(|(id, name)| {
                let marker = if room.call.contains(id) { "● " } else { "" };
                let you = if *id == room.me { " (you)" } else { "" };
                div().text_sm().child(format!("{marker}{name}{you}"))
            }));

        let others_in_call = room.call.iter().filter(|id| **id != room.me).count();
        let controls = h_flex()
            .gap_2()
            .p_2()
            .border_b_1()
            .border_color(theme.border)
            .child(div().flex_1().text_sm().child(format!("# {}", room.name)))
            .when(!in_call, |el| {
                let label = match others_in_call {
                    0 => "Start call".to_owned(),
                    n => format!("Join call ({n})"),
                };
                el.child(
                    Button::new("join")
                        .primary()
                        .small()
                        .label(label)
                        .on_click(cx.listener(|this, _, _, _| {
                            this.send(Command::JoinCall);
                        })),
                )
            })
            .when(in_call, |el| {
                el.child(
                    Button::new("mute")
                        .small()
                        .label(if room.muted { "Unmute" } else { "Mute" })
                        .on_click(cx.listener(|this, _, _, cx| {
                            if let Some(room) = this.room.as_mut() {
                                room.muted = !room.muted;
                                let _ = room.commands.send(Command::SetMuted(room.muted));
                                cx.notify();
                            }
                        })),
                )
                .child(
                    Button::new("share")
                        .small()
                        .label(if room.sharing { "Stop sharing" } else { "Share screen" })
                        .on_click(cx.listener(|this, _, _, cx| {
                            if let Some(room) = this.room.as_mut() {
                                room.sharing = !room.sharing;
                                let _ = room.commands.send(Command::SetSharing(room.sharing));
                                cx.notify();
                            }
                        })),
                )
                .child(
                    Button::new("leave")
                        .danger()
                        .small()
                        .label("Leave call")
                        .on_click(cx.listener(|this, _, _, cx| {
                            if let Some(room) = this.room.as_mut() {
                                room.sharing = false;
                                room.muted = false;
                                let _ = room.commands.send(Command::LeaveCall);
                                cx.notify();
                            }
                        })),
                )
            });

        let screens = h_flex().gap_2().children(room.screens.iter().map(|(id, image)| {
            v_flex()
                .flex_1()
                .gap_1()
                .child(div().text_xs().text_color(theme.muted_foreground).child(format!("{} is sharing", name_of(*id))))
                .child(img(image.clone()).w_full().h_80().object_fit(ObjectFit::Contain))
        }));

        let messages = div()
            .id("messages")
            .flex_1()
            .overflow_y_scroll()
            .track_scroll(&self.scroll)
            .p_3()
            .child(v_flex().gap_2().children(room.lines.iter().map(|line| {
                v_flex()
                    .child(
                        div()
                            .text_xs()
                            .font_weight(FontWeight::SEMIBOLD)
                            .text_color(if line.mine { theme.primary } else { theme.muted_foreground })
                            .child(line.name.clone()),
                    )
                    .child(div().text_sm().child(line.text.clone()))
            })));

        h_flex()
            .flex_1()
            .min_h_0()
            .child(people)
            .child(
                v_flex()
                    .flex_1()
                    .min_w_0()
                    .child(controls)
                    .when(!room.screens.is_empty(), |el| el.child(div().p_2().child(screens)))
                    .child(messages)
                    .child(div().p_2().child(Input::new(&self.message)))
                    .when_some(self.status.clone(), |el, status| {
                        el.child(div().px_3().pb_1().text_xs().text_color(theme.muted_foreground).child(status))
                    }),
            )
    }
}

impl Room {
    /// Applies a room frame; returns the status line to show, if any.
    fn apply(&mut self, wire: Wire, scroll: &ScrollHandle) -> Option<SharedString> {
        match wire.kind.as_str() {
            "hello" => {
                self.me = wire.id;
                self.peers = wire.peers.into_iter().map(|p| (p.id, p.name.into())).collect();
                self.peers.insert(self.me, self.my_name.clone());
                for line in wire.history {
                    self.push(line);
                }
                scroll.scroll_to_bottom();
                return None;
            }
            "join" => {
                self.peers.insert(wire.from, wire.name.into());
            }
            "leave" => {
                self.peers.remove(&wire.from);
            }
            "chat" => {
                self.push(wire);
                scroll.scroll_to_bottom();
            }
            _ => {}
        }
        None
    }

    fn push(&mut self, wire: Wire) {
        self.lines.push(Line {
            mine: wire.from == self.me,
            name: wire.name.into(),
            text: wire.text.into(),
        });
    }
}

impl Render for Chat {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let title: SharedString = match &self.room {
            Some(room) => format!("kwinks · {}", room.name).into(),
            None => "kwinks".into(),
        };
        window.set_window_title(&title);
        let body = match &self.room {
            Some(room) => self.render_room(room, cx).into_any_element(),
            None => self.render_connect(cx).into_any_element(),
        };
        v_flex()
            .size_full()
            .bg(cx.theme().background)
            .text_color(cx.theme().foreground)
            .child(TitleBar::new().child(div().text_sm().child(title)))
            .child(body)
    }
}

/// Percent-encodes a query or path component.
fn encode(s: &str) -> String {
    s.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => (b as char).to_string(),
            _ => format!("%{b:02X}"),
        })
        .collect()
}
