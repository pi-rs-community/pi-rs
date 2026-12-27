use pi_markdown::{
    Appearance, MarkdownRenderOptions, MarkdownTheme, StreamingMarkdownCache, mend, mermaid_style,
    parser, render, render_display_math, render_inline_math, render_mermaid,
    render_streaming_cached, render_with_options,
};
use proptest::prelude::*;
use ratatui_core::style::Style;

fn rich_markdown_strategy() -> impl Strategy<Value = String> {
    let fragment = prop_oneof![
        any::<String>(),
        "```(rust|python|mermaid|json|sh)?\n[^\x00]{0,120}\n```",
        "\\$\\$[^\x00]{0,80}\\$\\$",
        "\\$[^\x00\n]{0,60}\\$",
        "\\| [^|\n]{0,20} \\| [^|\n]{0,20} \\|\n\\| --- \\| --- \\|\n\\| [^|\n]{0,20} \\| [^|\n]{0,20} \\|",
        "graph (TD|LR)\n  A\\[[^\\]\n]{0,20}\\] --> B\\([^\\)\n]{0,20}\\)",
        "#{1,6} [^\n]{0,40}\n- \\[x\\] item\n> quote",
    ];
    prop::collection::vec(fragment, 0..8).prop_map(|parts| parts.join("\n"))
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    #[test]
    fn markdown_latex_mermaid_parsers_never_panic_on_arbitrary_input(input in rich_markdown_strategy(), width in 1u16..180u16) {
        let theme = MarkdownTheme::new(Appearance::Dark);
        let opts = MarkdownRenderOptions::default();
        let mstyle = mermaid_style(Style::default(), Style::default(), Style::default());

        let _ = mend::close_hanging(&input);
        let _ = parser::parse(&input);
        let _ = render(&input, false, theme);
        let _ = render_with_options(&input, true, theme, opts);
        let _ = render_inline_math(&input, false);
        let _ = render_display_math(&input, Some(usize::from(width)), false);
        let _ = render_mermaid(&input, mstyle);

        // Incremental streaming cache must survive chunk-by-chunk feeding without panicking.
        let mut cache = StreamingMarkdownCache::default();
        let mut prefix = String::new();
        for ch in input.chars().take(256) {
            prefix.push(ch);
            if prefix.len().is_multiple_of(13) {
                let _ = render_streaming_cached(&mut cache, &prefix, theme, opts);
            }
        }
        let _ = render_streaming_cached(&mut cache, &prefix, theme, opts);
    }
}
