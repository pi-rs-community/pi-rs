#![forbid(unsafe_code)]
#![allow(dead_code)]

//! Standalone incremental Markdown parsing, mending, syntax highlighting, LaTeX math,
//! Mermaid ASCII diagram rendering, and Ratatui rendering (`pi-markdown`).
//!
//! Zero CLI, session, settings, or terminal I/O dependencies — depends only on
//! `ratatui-core`, `pi-tui-sdk`, `pulldown-cmark`, `regex`, and `unicode-width`.

pub mod highlight;
pub mod latex;
pub mod mend;
pub mod mermaid;
pub mod parser;
pub mod render;

pub use highlight::{
    Carry, Lang, Token, TokenClass, highlight_line, lang_for_tag, render_highlighted_lines,
    tokenize, tokenize_line,
};
pub use latex::{
    render_display_math, render_inline_math, render_latex_preview_lines as render_latex,
};
pub use mermaid::{MermaidArt, MermaidStyle, mermaid_style, render_mermaid};
pub use render::{
    Appearance, MarkdownRenderOptions, MarkdownTheme, MermaidRenderingMode, RenderedImage,
    RenderedLink, RenderedMarkdown, StreamingMarkdownCache, render, render_streaming_cached,
    render_with_options, wrap_lines_with_padding, wrap_styled_spans,
};
