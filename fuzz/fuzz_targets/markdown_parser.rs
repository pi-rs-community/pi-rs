#![no_main]

use libfuzzer_sys::fuzz_target;
use pi_markdown::{Appearance, MarkdownTheme, mermaid_style};

fuzz_target!(|data: &[u8]| {
    if let Ok(text) = std::str::from_utf8(data) {
        let theme = MarkdownTheme::new(Appearance::Dark);
        let mstyle = mermaid_style(Default::default(), Default::default(), Default::default());
        let _ = pi_markdown::mend::close_hanging(text);
        let _ = pi_markdown::parser::parse(text);
        let _ = pi_markdown::render(text, false, theme);
        let _ = pi_markdown::render_inline_math(text, false);
        let _ = pi_markdown::render_display_math(text, Some(80), false);
        let _ = pi_markdown::render_mermaid(text, mstyle);
    }
});
