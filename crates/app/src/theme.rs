use gpui_kit::component::{Theme, ThemeMode, ThemeRegistry};
use gpui_kit::{App, SharedString};

const THEMES: &str = include_str!("../themes/kwinks.json");

/// Registers the Kwinks light and dark themes and starts in dark appearance.
pub fn init(cx: &mut App) {
    let registry = ThemeRegistry::global_mut(cx);
    registry
        .load_themes_from_str(THEMES)
        .expect("bundled theme is valid JSON");
    let theme = |name: &str| {
        registry
            .themes()
            .get(&SharedString::from(name))
            .cloned()
            .unwrap_or_else(|| panic!("bundled theme {name:?} is registered"))
    };
    let (light, dark) = (theme("Kwinks Light"), theme("Kwinks Dark"));
    Theme::update(cx, |theme| {
        theme.light_theme = light;
        theme.dark_theme = dark;
    });
    Theme::change(ThemeMode::Dark, None, cx);
}
