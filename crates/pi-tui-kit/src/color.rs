//! Lightweight terminal color and appearance value types shared across `pi-tui-kit`
//! without pulling OS terminal I/O crates (`crossterm` / `termina`).

/// 8-bit sRGB color reported by or emitted to the terminal.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct RgbColor {
    pub red: u8,
    pub green: u8,
    pub blue: u8,
}

impl RgbColor {
    pub const fn new(red: u8, green: u8, blue: u8) -> Self {
        Self { red, green, blue }
    }
}

/// Detected or requested terminal color scheme polarity.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum TerminalAppearance {
    Light,
    #[default]
    Dark,
}
