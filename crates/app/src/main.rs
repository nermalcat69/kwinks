mod audio;
mod call;
mod chat;
mod net;
mod screen;
mod theme;

use gpui_kit::component::TitleBar;
use gpui_kit::{
    App, AppContext as _, KeyBinding, Menu, MenuItem, WindowBounds, WindowOptions, actions, px,
    size,
};

actions!(kwinks, [Quit]);

fn main() {
    gpui_kit::application()
        .with_assets(gpui_kit::assets::Assets)
        .run(|cx| {
            gpui_kit::init(cx);
            theme::init(cx);
            cx.bind_keys([KeyBinding::new("cmd-q", Quit, None)]);
            cx.on_action(|_: &Quit, cx: &mut App| cx.quit());
            cx.set_menus(vec![Menu {
                name: "kwinks".into(),
                items: vec![MenuItem::action("Quit kwinks", Quit)],
                disabled: false,
            }]);
            let options = WindowOptions {
                window_bounds: Some(WindowBounds::centered(size(px(1000.), px(720.)), cx)),
                window_min_size: Some(size(px(640.), px(480.))),
                ..TitleBar::window_options()
            };
            gpui_kit::open_window(options, cx, |window, cx| {
                cx.new(|cx| chat::Chat::new(window, cx))
            })
            .expect("failed to open the kwinks window");
            cx.activate(true);
        });
}
