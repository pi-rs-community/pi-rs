//! [`BlockTree`](crate::parser::BlockTree) to Ratatui text, aligned with
//! `legacy/pi/packages/tui/src/components/markdown.ts` and `theme.ts`.
//!
//! Uses the active `tui::theme::Theme` semantic tokens (`mdHeading`, `mdLink`, `mdLinkUrl`,
//! `mdCode`, `mdCodeBlock`, `mdCodeBlockBorder`, `mdQuote`, `mdQuoteBorder`, `mdHr`,
//! `mdListBullet`, `syntax*`, `toolDiffAdded`/`Removed`) and width-aware wrapping for
//! paragraphs, blockquotes, lists, tables, and padded transcript cards.

/// Mermaid diagram rendering mode inside Markdown code blocks.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum MermaidRenderingMode {
    Off,
    Final,
    #[default]
    Streaming,
}
use ratatui_core::style::{Color, Modifier, Style};
use ratatui_core::text::{Line, Span};
use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

use super::highlight::{self, TokenClass};
use super::latex;
use super::mermaid;
use super::parser::{self, AlertKind, Block, InlineRun, InlineStyle, ListItem, TableAlign};
use pi_tui_sdk::{DefaultTuiTheme, ThemeToken as FgToken, TuiAppearance, TuiTheme};

/// Terminal color scheme used for standalone Markdown construction.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Appearance {
    Light,
    Dark,
    /// Terminal did not report a background color: use `Color::Reset` body text,
    /// `Modifier::DIM` secondary hierarchy, ANSI 16 token slots, and no opaque RGB fill.
    Ansi,
}

/// Semantic Markdown theme wired to `tui::theme::Theme` tokens.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MarkdownTheme {
    appearance: Appearance,
    pub(crate) body: Style,
    pub(crate) heading: Style,
    pub(crate) link: Style,
    pub(crate) link_url: Style,
    pub(crate) code: Style,
    pub(crate) code_block: Style,
    pub(crate) code_block_bg: Option<Color>,
    pub(crate) code_block_border: Style,
    pub(crate) quote: Style,
    pub(crate) quote_border: Style,
    pub(crate) border_muted: Style,
    pub(crate) hr: Style,
    pub(crate) list_bullet: Style,
    pub(crate) muted: Style,
    pub(crate) dim: Style,
    pub(crate) accent: Style,
    pub(crate) warning: Style,
    pub(crate) error: Style,
    pub(crate) success: Style,
    pub(crate) syntax_comment: Style,
    pub(crate) syntax_keyword: Style,
    pub(crate) syntax_function: Style,
    pub(crate) syntax_variable: Style,
    pub(crate) syntax_string: Style,
    pub(crate) syntax_number: Style,
    pub(crate) syntax_type: Style,
    pub(crate) syntax_operator: Style,
    pub(crate) syntax_punctuation: Style,
    pub(crate) diff_added: Style,
    pub(crate) diff_removed: Style,
}

impl MarkdownTheme {
    pub fn new(appearance: Appearance) -> Self {
        let tui_app = match appearance {
            Appearance::Light => TuiAppearance::Light,
            Appearance::Dark => TuiAppearance::Dark,
            Appearance::Ansi => TuiAppearance::Ansi,
        };
        let theme = DefaultTuiTheme {
            appearance: tui_app,
            quantize_256: false,
            ascii_only: false,
        };
        Self::from_tui_theme_with_surfaces(&theme, appearance, None, None)
    }

    pub fn from_tui_theme(
        theme: &dyn TuiTheme,
        inline_code_bg: Option<Color>,
        code_block_bg: Option<Color>,
    ) -> Self {
        let appearance = if theme.fg_color(FgToken::Text).is_none()
            && theme.fg_color(FgToken::Muted).is_none()
        {
            Appearance::Ansi
        } else {
            match theme.appearance() {
                TuiAppearance::Light => Appearance::Light,
                TuiAppearance::Dark => Appearance::Dark,
                TuiAppearance::Ansi => Appearance::Ansi,
            }
        };
        Self::from_tui_theme_with_surfaces(theme, appearance, inline_code_bg, code_block_bg)
    }

    fn from_tui_theme_with_surfaces(
        theme: &dyn TuiTheme,
        appearance: Appearance,
        inline_code_bg: Option<Color>,
        code_block_bg: Option<Color>,
    ) -> Self {
        Self {
            appearance,
            body: theme.fg(FgToken::Text),
            heading: theme.fg(FgToken::MdHeading),
            link: theme.fg(FgToken::MdLink),
            link_url: theme.fg(FgToken::MdLinkUrl),
            code: match inline_code_bg {
                Some(bg) => theme.fg(FgToken::MdCode).bg(bg),
                None => theme.fg(FgToken::MdCode),
            },
            code_block: theme.fg(FgToken::MdCodeBlock),
            code_block_bg,
            code_block_border: theme.fg(FgToken::MdCodeBlockBorder),
            quote: theme.fg(FgToken::MdQuote),
            quote_border: theme.fg(FgToken::MdQuoteBorder),
            border_muted: theme.fg(FgToken::BorderMuted),
            hr: theme.fg(FgToken::MdHr),
            list_bullet: theme.fg(FgToken::MdListBullet),
            muted: theme.fg(FgToken::Muted),
            dim: theme.fg(FgToken::Dim),
            accent: theme.fg(FgToken::Accent),
            warning: theme.fg(FgToken::Warning),
            error: theme.fg(FgToken::Error),
            success: theme.fg(FgToken::Success),
            syntax_comment: theme.fg(FgToken::SyntaxComment),
            syntax_keyword: theme.fg(FgToken::SyntaxKeyword),
            syntax_function: theme.fg(FgToken::SyntaxFunction),
            syntax_variable: theme.fg(FgToken::SyntaxVariable),
            syntax_string: theme.fg(FgToken::SyntaxString),
            syntax_number: theme.fg(FgToken::SyntaxNumber),
            syntax_type: theme.fg(FgToken::SyntaxType),
            syntax_operator: theme.fg(FgToken::SyntaxOperator),
            syntax_punctuation: theme.fg(FgToken::SyntaxPunctuation),
            diff_added: theme.fg(FgToken::ToolDiffAdded),
            diff_removed: theme.fg(FgToken::ToolDiffRemoved),
        }
    }

    pub const fn appearance(self) -> Appearance {
        self.appearance
    }

    /// Returns the themed code-block surface background for named themes, or `Color::Reset` when transparent.
    pub const fn code_background(self) -> Color {
        match self.code_block_bg {
            Some(color) => color,
            None => Color::Reset,
        }
    }

    pub const fn code_background_opt(self) -> Option<Color> {
        self.code_block_bg
    }

    fn token_style(self, class: TokenClass) -> Style {
        match class {
            TokenClass::Keyword => self.syntax_keyword,
            TokenClass::Number | TokenClass::Literal => self.syntax_number,
            TokenClass::String => self.syntax_string,
            TokenClass::Comment => self.syntax_comment,
            TokenClass::Type => self.syntax_type,
            TokenClass::Function => self.syntax_function,
            TokenClass::Meta => self.syntax_operator,
            TokenClass::Added => self.diff_added,
            TokenClass::Removed => self.diff_removed,
        }
    }

    fn heading_style(self, level: u8) -> Style {
        if level == 1 {
            self.heading
                .add_modifier(Modifier::BOLD | Modifier::UNDERLINED)
        } else {
            self.heading.add_modifier(Modifier::BOLD)
        }
    }
}

/// Options controlling width-aware layout, padding, link presentation, rich media, and overrides.
#[derive(Clone, Copy)]
pub struct MarkdownRenderOptions<'a> {
    pub width: Option<usize>,
    pub padding_x: usize,
    pub padding_y: usize,
    pub code_block_indent: &'a str,
    pub default_style: Option<Style>,
    pub hyperlinks: bool,
    pub mermaid_mode: MermaidRenderingMode,
    pub allow_mermaid: bool,
    pub show_images: bool,
    pub image_rows: u16,
    pub quantize_256: bool,
    pub ascii_only: bool,
    pub tui_registry: Option<&'a pi_tui_sdk::TuiRegistry>,
    pub tui_host: Option<&'a dyn pi_tui_sdk::TuiHost>,
    pub chip_prefix: &'a str,
}

impl Default for MarkdownRenderOptions<'_> {
    fn default() -> Self {
        Self {
            width: None,
            padding_x: 0,
            padding_y: 0,
            code_block_indent: "  ",
            default_style: None,
            hyperlinks: false,
            mermaid_mode: MermaidRenderingMode::Off,
            allow_mermaid: false,
            show_images: false,
            image_rows: 10,
            quantize_256: false,
            ascii_only: false,
            tui_registry: None,
            tui_host: None,
            chip_prefix: "md",
        }
    }
}

/// Span annotated with an optional target hyperlink URL.
type AnnotatedSpan = (Span<'static>, Option<String>);

/// Clickable link span recorded during Markdown layout (row relative to block start).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RenderedLink {
    pub line: usize,
    pub col_start: usize,
    pub col_end: usize,
    pub url: String,
}

/// Image placeholder recorded during Markdown layout (row relative to block start).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RenderedImage {
    pub line: usize,
    pub height: u16,
    pub url: String,
    pub alt: String,
}

/// Result of rendering one Markdown document.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RenderedMarkdown {
    pub lines: Vec<Line<'static>>,
    pub links: Vec<RenderedLink>,
    pub images: Vec<RenderedImage>,
    /// Generic interactive spots contributed by [`pi_tui_sdk::MarkdownMiddleware`].
    pub tui_spots: Vec<pi_tui_sdk::TuiSpot>,
}

/// Render Markdown into Ratatui lines with default unpadded options.
pub fn render(source: &str, streaming: bool, theme: MarkdownTheme) -> RenderedMarkdown {
    render_with_options(source, streaming, theme, MarkdownRenderOptions::default())
}

/// Render Markdown with explicit width, horizontal/vertical padding, base style, and hyperlink mode.
pub fn render_with_options(
    source: &str,
    streaming: bool,
    theme: MarkdownTheme,
    options: MarkdownRenderOptions<'_>,
) -> RenderedMarkdown {
    if source.is_empty() {
        return RenderedMarkdown::default();
    }
    let effective_owned = preprocess_markdown_if_needed(source, &options);
    let effective_source = effective_owned.as_deref().unwrap_or(source);
    let mended = streaming
        .then(|| super::mend::close_hanging(effective_source))
        .flatten();
    let parsed_source = mended.as_deref().unwrap_or(effective_source);
    let tree = parser::parse(parsed_source);
    let quote_sources = blockquote_sources_from_tree(&tree.blocks, parsed_source, &options);
    let inner_width = options
        .width
        .map(|w| w.saturating_sub(options.padding_x.saturating_mul(2)).max(1));
    let base_style = options.default_style.unwrap_or(theme.body);

    let mut renderer = Renderer::new(theme, base_style, streaming, &options, &quote_sources, 0, 0);
    let top_blocks = tree
        .blocks
        .iter()
        .map(|block| &block.block)
        .collect::<Vec<_>>();
    renderer.render_blocks(&top_blocks, inner_width);
    finalize_rendered_markdown(renderer, options.padding_x, options.padding_y)
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct StreamingRenderConfig {
    width: Option<usize>,
    padding_x: usize,
    padding_y: usize,
    code_block_indent: String,
    default_style: Option<Style>,
    hyperlinks: bool,
    mermaid_mode: MermaidRenderingMode,
    allow_mermaid: bool,
    show_images: bool,
    image_rows: u16,
    quantize_256: bool,
    ascii_only: bool,
    chip_prefix: String,
    has_tui_md_mw: bool,
    tui_md_revision: u64,
    theme: MarkdownTheme,
}

impl StreamingRenderConfig {
    fn from_options(theme: MarkdownTheme, options: &MarkdownRenderOptions<'_>) -> Self {
        let has_tui_md_mw = options
            .tui_registry
            .is_some_and(pi_tui_sdk::TuiRegistry::has_markdown_middleware);
        let tui_md_revision = options
            .tui_registry
            .map_or(0, pi_tui_sdk::TuiRegistry::markdown_revision);
        Self {
            width: options.width,
            padding_x: options.padding_x,
            padding_y: options.padding_y,
            code_block_indent: options.code_block_indent.to_string(),
            default_style: options.default_style,
            hyperlinks: options.hyperlinks,
            mermaid_mode: options.mermaid_mode,
            allow_mermaid: options.allow_mermaid,
            show_images: options.show_images,
            image_rows: options.image_rows.max(1),
            quantize_256: options.quantize_256,
            ascii_only: options.ascii_only,
            chip_prefix: options.chip_prefix.to_string(),
            has_tui_md_mw,
            tui_md_revision,
            theme,
        }
    }
}

#[derive(Clone, Debug)]
struct CachedTopBlockRender {
    lines: Vec<Line<'static>>,
    links: Vec<RenderedLink>,
    images: Vec<RenderedImage>,
    tui_spots: Vec<pi_tui_sdk::TuiSpot>,
    code_blocks_after: usize,
    quotes_after: usize,
}

/// Incremental streaming Markdown render cache backed by [`parser::IncrementalParser`].
///
/// Settled top-level blocks (`0..parser.stable_prefix()`) are parsed and rendered once; each
/// appended streaming delta only reparses and re-renders the volatile tail (`O(last block)`).
#[derive(Default)]
pub struct StreamingMarkdownCache {
    config: Option<StreamingRenderConfig>,
    parser: parser::IncrementalParser,
    reset_epoch: u64,
    settled_blocks: Vec<CachedTopBlockRender>,
    #[cfg(test)]
    tail_render_calls: usize,
}

impl std::fmt::Debug for StreamingMarkdownCache {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("StreamingMarkdownCache")
            .field("settled_blocks", &self.settled_blocks.len())
            .field("reset_epoch", &self.reset_epoch)
            .finish()
    }
}

impl StreamingMarkdownCache {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn clear(&mut self) {
        self.config = None;
        self.parser = parser::IncrementalParser::new();
        self.reset_epoch = 0;
        self.settled_blocks.clear();
    }

    pub fn settled_block_count(&self) -> usize {
        self.settled_blocks.len()
    }
}

/// Incrementally renders streaming Markdown using [`StreamingMarkdownCache`].
///
/// Reuses parsed and rendered top-level prefix blocks across streaming deltas and applies
/// [`parser::IncrementalParser::display_tail`] mending strictly to the final volatile block.
pub fn render_streaming_cached(
    cache: &mut StreamingMarkdownCache,
    source: &str,
    theme: MarkdownTheme,
    options: MarkdownRenderOptions<'_>,
) -> RenderedMarkdown {
    if source.is_empty() {
        cache.clear();
        return RenderedMarkdown::default();
    }
    let effective_owned = preprocess_markdown_if_needed(source, &options);
    let effective_source = effective_owned.as_deref().unwrap_or(source);
    let config = StreamingRenderConfig::from_options(theme, &options);
    if cache.config.as_ref() != Some(&config) {
        cache.settled_blocks.clear();
        cache.parser.reset(effective_source);
        cache.reset_epoch = cache.parser.reset_epoch();
        cache.config = Some(config);
    } else {
        cache.parser.set_text(effective_source);
        if cache.reset_epoch != cache.parser.reset_epoch() {
            cache.settled_blocks.clear();
            cache.reset_epoch = cache.parser.reset_epoch();
        }
    }

    let inner_width = options
        .width
        .map(|w| w.saturating_sub(options.padding_x.saturating_mul(2)).max(1));
    let base_style = options.default_style.unwrap_or(theme.body);
    let stable_prefix = cache.parser.stable_prefix();
    cache.settled_blocks.truncate(stable_prefix);

    let full_text = cache.parser.text();
    let all_blocks = &cache.parser.tree().blocks;

    // Render any newly settled top-level blocks once and append to the settled cache.
    while cache.settled_blocks.len() < stable_prefix {
        let block_idx = cache.settled_blocks.len();
        let (code_counter, quote_counter) = cache
            .settled_blocks
            .last()
            .map_or((0, 0), |prev| (prev.code_blocks_after, prev.quotes_after));
        let top = &all_blocks[block_idx];
        let quote_sources =
            blockquote_sources_from_tree(std::slice::from_ref(top), full_text, &options);
        let mut r = Renderer::new(
            theme,
            base_style,
            true,
            &options,
            &quote_sources,
            code_counter,
            quote_counter,
        );
        r.render_block(&top.block, inner_width);
        cache.settled_blocks.push(CachedTopBlockRender {
            lines: r.lines,
            links: r.links,
            images: r.images,
            tui_spots: r.tui_spots,
            code_blocks_after: r.code_block_counter,
            quotes_after: r.quote_counter,
        });
    }

    // Render only the volatile tail (typically 1 block), applying display_tail mending if needed.
    #[cfg(test)]
    {
        cache.tail_render_calls += 1;
    }
    let (tail_code_counter, tail_quote_counter) = cache
        .settled_blocks
        .last()
        .map_or((0, 0), |prev| (prev.code_blocks_after, prev.quotes_after));
    let mended_tail = cache.parser.display_tail();
    let tail_slice: Vec<parser::TopBlock> = if let Some(mended_blocks) = mended_tail {
        let canonical_end = all_blocks.len().saturating_sub(1).max(stable_prefix);
        let mut combined =
            Vec::with_capacity(canonical_end.saturating_sub(stable_prefix) + mended_blocks.len());
        combined.extend_from_slice(&all_blocks[stable_prefix..canonical_end]);
        combined.extend(mended_blocks);
        combined
    } else {
        all_blocks[stable_prefix..].to_vec()
    };

    let tail_quote_sources = blockquote_sources_from_tree(&tail_slice, full_text, &options);
    let mut tail_renderer = Renderer::new(
        theme,
        base_style,
        true,
        &options,
        &tail_quote_sources,
        tail_code_counter,
        tail_quote_counter,
    );
    let tail_refs: Vec<&Block> = tail_slice.iter().map(|tb| &tb.block).collect();
    tail_renderer.render_blocks(&tail_refs, inner_width);

    // Stitch settled blocks + volatile tail with identical inter-block blank-line spacing.
    let total_lines = cache
        .settled_blocks
        .iter()
        .map(|b| b.lines.len() + 1)
        .sum::<usize>()
        + tail_renderer.lines.len()
        + 1;
    let mut combined = Renderer::new(theme, base_style, true, &options, &[], 0, 0);
    combined.lines.reserve(total_lines);

    for (idx, block) in cache.settled_blocks.iter().enumerate() {
        if idx > 0 && combined.lines.last().is_some_and(|l| !l.spans.is_empty()) {
            combined.lines.push(Line::default());
        }
        let base_line = combined.lines.len();
        combined.lines.extend(block.lines.iter().cloned());
        combined
            .links
            .extend(block.links.iter().cloned().map(|mut link| {
                link.line += base_line;
                link
            }));
        combined
            .images
            .extend(block.images.iter().cloned().map(|mut img| {
                img.line += base_line;
                img
            }));
        combined
            .tui_spots
            .extend(block.tui_spots.iter().cloned().map(|mut spot| {
                spot.line += base_line;
                spot
            }));
    }
    if !tail_renderer.lines.is_empty() || !tail_renderer.images.is_empty() {
        if !cache.settled_blocks.is_empty()
            && combined.lines.last().is_some_and(|l| !l.spans.is_empty())
        {
            combined.lines.push(Line::default());
        }
        let base_line = combined.lines.len();
        combined.lines.extend(tail_renderer.lines);
        combined
            .links
            .extend(tail_renderer.links.into_iter().map(|mut link| {
                link.line += base_line;
                link
            }));
        combined
            .images
            .extend(tail_renderer.images.into_iter().map(|mut img| {
                img.line += base_line;
                img
            }));
        combined
            .tui_spots
            .extend(tail_renderer.tui_spots.into_iter().map(|mut spot| {
                spot.line += base_line;
                spot
            }));
    }

    finalize_rendered_markdown(combined, options.padding_x, options.padding_y)
}

fn preprocess_markdown_if_needed(
    source: &str,
    options: &MarkdownRenderOptions<'_>,
) -> Option<String> {
    let (reg, host) = (options.tui_registry?, options.tui_host?);
    let ctx = pi_tui_sdk::MarkdownContext {
        width: options.width,
        code_block_indent: options.code_block_indent,
        chip_prefix: options.chip_prefix,
        block_index: 0,
        nested: false,
        theme: host.theme(),
    };
    reg.preprocess_markdown(source, &ctx)
}

fn blockquote_sources_from_tree(
    blocks: &[parser::TopBlock],
    source: &str,
    options: &MarkdownRenderOptions<'_>,
) -> Vec<String> {
    if !options
        .tui_registry
        .is_some_and(pi_tui_sdk::TuiRegistry::has_markdown_middleware)
    {
        return Vec::new();
    }
    blocks
        .iter()
        .filter(|tb| matches!(tb.block, Block::BlockQuote { .. }))
        .map(|tb| {
            let start = tb.range.start.min(source.len());
            let end = tb.range.end.min(source.len()).max(start);
            source[start..end].trim_end().to_string()
        })
        .collect()
}

fn finalize_rendered_markdown(
    renderer: Renderer<'_>,
    pad_x: usize,
    pad_y: usize,
) -> RenderedMarkdown {
    let mut lines = Vec::with_capacity(renderer.lines.len() + pad_y * 2);
    for _ in 0..pad_y {
        lines.push(Line::default());
    }
    let tui_spots: Vec<pi_tui_sdk::TuiSpot> = renderer
        .tui_spots
        .into_iter()
        .map(|mut spot| {
            spot.line += pad_y;
            spot.col_start += pad_x;
            spot.col_end += pad_x;
            spot
        })
        .collect();

    if pad_x > 0 {
        let prefix = " ".repeat(pad_x);
        for mut line in renderer.lines {
            line.spans.insert(0, Span::raw(prefix.clone()));
            lines.push(line);
        }
    } else {
        lines.extend(renderer.lines);
    }
    for _ in 0..pad_y {
        lines.push(Line::default());
    }

    let links = renderer
        .links
        .into_iter()
        .map(|mut link| {
            link.line += pad_y;
            link.col_start += pad_x;
            link.col_end += pad_x;
            link
        })
        .collect();
    let images = renderer
        .images
        .into_iter()
        .map(|mut image| {
            image.line += pad_y;
            image
        })
        .collect();

    RenderedMarkdown {
        lines,
        links,
        images,
        tui_spots,
    }
}

struct Renderer<'a> {
    theme: MarkdownTheme,
    base_style: Style,
    code_block_indent: &'a str,
    hyperlinks: bool,
    streaming: bool,
    mermaid_mode: MermaidRenderingMode,
    allow_mermaid: bool,
    show_images: bool,
    image_rows: u16,
    ascii_only: bool,
    tui_registry: Option<&'a pi_tui_sdk::TuiRegistry>,
    tui_host: Option<&'a dyn pi_tui_sdk::TuiHost>,
    chip_prefix: &'a str,
    nested: bool,
    code_block_counter: usize,
    quote_counter: usize,
    quote_sources: &'a [String],
    lines: Vec<Line<'static>>,
    links: Vec<RenderedLink>,
    images: Vec<RenderedImage>,
    tui_spots: Vec<pi_tui_sdk::TuiSpot>,
}

impl<'a> Renderer<'a> {
    fn new(
        theme: MarkdownTheme,
        base_style: Style,
        streaming: bool,
        options: &MarkdownRenderOptions<'a>,
        quote_sources: &'a [String],
        code_block_counter: usize,
        quote_counter: usize,
    ) -> Self {
        Self {
            theme,
            base_style,
            code_block_indent: options.code_block_indent,
            hyperlinks: options.hyperlinks,
            streaming,
            mermaid_mode: options.mermaid_mode,
            allow_mermaid: options.allow_mermaid,
            show_images: options.show_images,
            image_rows: options.image_rows.max(1),
            ascii_only: options.ascii_only,
            tui_registry: options.tui_registry,
            tui_host: options.tui_host,
            chip_prefix: options.chip_prefix,
            nested: false,
            code_block_counter,
            quote_counter,
            quote_sources,
            lines: Vec::new(),
            links: Vec::new(),
            images: Vec::new(),
            tui_spots: Vec::new(),
        }
    }

    fn child(&self, base_style: Style) -> Self {
        Self {
            theme: self.theme,
            base_style,
            code_block_indent: self.code_block_indent,
            hyperlinks: self.hyperlinks,
            streaming: self.streaming,
            mermaid_mode: self.mermaid_mode,
            allow_mermaid: false,
            show_images: self.show_images,
            image_rows: self.image_rows,
            ascii_only: self.ascii_only,
            tui_registry: self.tui_registry,
            tui_host: self.tui_host,
            chip_prefix: self.chip_prefix,
            nested: true,
            code_block_counter: self.code_block_counter,
            quote_counter: self.quote_counter,
            quote_sources: self.quote_sources,
            lines: Vec::new(),
            links: Vec::new(),
            images: Vec::new(),
            tui_spots: Vec::new(),
        }
    }

    fn render_blocks(&mut self, blocks: &[&Block], width: Option<usize>) {
        for (index, block) in blocks.iter().enumerate() {
            if index > 0 && self.lines.last().is_some_and(|line| !line.spans.is_empty()) {
                self.lines.push(Line::default());
            }
            self.render_block(block, width);
        }
    }

    fn render_block(&mut self, block: &Block, width: Option<usize>) {
        match block {
            Block::Paragraph { runs } => {
                self.push_inline_lines(runs, self.base_style, width);
            }
            Block::Image { url, alt } => {
                let line_idx = self.lines.len();
                let inlineable = self.show_images && is_inlineable_image_url(url);
                let height = if inlineable { self.image_rows } else { 1 };
                self.images.push(RenderedImage {
                    line: line_idx,
                    height,
                    url: url.clone(),
                    alt: alt.clone(),
                });
                let label = if alt.trim().is_empty() { "image" } else { alt };
                if inlineable {
                    // Reserve rows for terminal graphics; fallback text stays on row 0 if decode fails.
                    self.lines.push(Line::from(Span::styled(
                        format!("[image] {label}"),
                        self.theme.dim,
                    )));
                    for _ in 1..height {
                        self.lines.push(Line::default());
                    }
                } else {
                    self.lines.push(Line::from(Span::styled(
                        format!("[image] {label}"),
                        self.theme.dim,
                    )));
                }
            }
            Block::Math { source } => {
                let inner_w = width.map(|w| w.saturating_sub(2).max(1));
                if let Some(rendered_lines) =
                    latex::render_display_math(source, inner_w, self.streaming)
                {
                    for line in rendered_lines {
                        self.lines.push(Line::from(vec![
                            Span::raw("  "),
                            Span::styled(line, self.theme.body),
                        ]));
                    }
                } else {
                    self.lines
                        .push(Line::from(Span::styled("$$", self.theme.dim)));
                    for raw_line in source.lines() {
                        self.lines.push(Line::from(vec![
                            Span::raw("  "),
                            Span::styled(raw_line.to_string(), self.theme.code_block),
                        ]));
                    }
                    self.lines
                        .push(Line::from(Span::styled("$$", self.theme.dim)));
                }
            }
            Block::Heading { level, runs } => {
                let style = self.theme.heading_style(*level);
                let mut all_runs = Vec::with_capacity(runs.len() + 1);
                if *level >= 3 {
                    all_runs.push(InlineRun {
                        text: format!("{} ", "#".repeat(usize::from(*level))),
                        style: InlineStyle::default(),
                    });
                }
                all_runs.extend(runs.iter().cloned());
                self.push_inline_lines(&all_runs, style, width);
            }
            Block::CodeBlock { language, code } => {
                self.render_code(language.as_deref(), code, width);
            }
            Block::BlockQuote { kind, children } => {
                self.render_quote(*kind, children, width);
            }
            Block::List {
                ordered_start,
                items,
            } => {
                self.render_list(*ordered_start, items, 0, width);
            }
            Block::Table {
                header,
                rows,
                align,
            } => {
                self.render_table(header, rows, align, width);
            }
            Block::Rule => {
                let rule_width = width.map_or(80, |w| w.min(80)).max(1);
                self.lines.push(Line::from(Span::styled(
                    "─".repeat(rule_width),
                    self.theme.hr,
                )));
            }
        }
    }

    fn render_quote(&mut self, _kind: Option<AlertKind>, children: &[Block], width: Option<usize>) {
        // Match legacy/pi markdown.ts:697 — drop border when width < 3 to prevent runaway wrapping.
        if width.is_some_and(|w| w < 3) {
            let child_refs = children.iter().collect::<Vec<_>>();
            self.render_blocks(&child_refs, width);
            return;
        }
        let quote_base = self.theme.quote.add_modifier(Modifier::ITALIC);
        let inner_width = width.map(|w| w.saturating_sub(2).max(1));
        let mut nested = self.child(quote_base);
        let child_refs = children.iter().collect::<Vec<_>>();
        nested.render_blocks(&child_refs, inner_width);
        while nested
            .lines
            .last()
            .is_some_and(|line| line.spans.is_empty())
        {
            nested.lines.pop();
        }
        if nested.lines.is_empty() {
            nested.lines.push(Line::default());
        }
        let base_line = self.lines.len();
        self.code_block_counter = nested.code_block_counter;
        for mut link in nested.links {
            link.line += base_line;
            link.col_start += 2;
            link.col_end += 2;
            self.links.push(link);
        }
        for mut image in nested.images {
            image.line += base_line;
            self.images.push(image);
        }
        for mut spot in nested.tui_spots {
            spot.line += base_line;
            spot.col_start += 2;
            spot.col_end += 2;
            self.tui_spots.push(spot);
        }
        if let (Some(reg), Some(host)) = (self.tui_registry, self.tui_host)
            && !self.nested
        {
            let quote_idx = self.quote_counter;
            self.quote_counter += 1;
            let raw_quote = self
                .quote_sources
                .get(quote_idx)
                .cloned()
                .unwrap_or_else(|| {
                    nested
                        .lines
                        .iter()
                        .map(|l| {
                            let t: String = l.spans.iter().map(|s| s.content.as_ref()).collect();
                            format!("> {t}")
                        })
                        .collect::<Vec<_>>()
                        .join("\n")
                });
            let prefixed_lines: Vec<Line<'static>> = nested
                .lines
                .into_iter()
                .map(|mut line| {
                    line.spans
                        .insert(0, Span::styled("│ ", self.theme.quote_border));
                    line
                })
                .collect();
            let ctx = pi_tui_sdk::MarkdownContext {
                width,
                code_block_indent: self.code_block_indent,
                chip_prefix: self.chip_prefix,
                block_index: quote_idx,
                nested: self.nested,
                theme: host.theme(),
            };
            let decorated = reg.decorate_markdown_blockquote(
                &raw_quote,
                pi_tui_sdk::RenderedView::from_lines(prefixed_lines),
                &ctx,
                host,
            );
            for mut spot in decorated.spots {
                spot.line += base_line;
                self.tui_spots.push(spot);
            }
            self.lines.extend(decorated.lines);
            return;
        }
        for mut line in nested.lines {
            line.spans
                .insert(0, Span::styled("│ ", self.theme.quote_border));
            self.lines.push(line);
        }
    }

    fn render_list(
        &mut self,
        ordered_start: Option<u64>,
        items: &[ListItem],
        depth: usize,
        width: Option<usize>,
    ) {
        let indent = "    ".repeat(depth);
        let indent_w = indent.len();
        for (index, item) in items.iter().enumerate() {
            let bullet = match ordered_start {
                Some(start) => format!("{}. ", start.saturating_add(index as u64)),
                None if self.ascii_only => "- ".to_string(),
                None => match depth {
                    0 => "• ".to_string(),
                    1 => "◦ ".to_string(),
                    _ => "▪ ".to_string(),
                },
            };
            let task = match item.task {
                Some(true) => "[x] ",
                Some(false) => "[ ] ",
                None => "",
            };
            let marker = format!("{bullet}{task}");
            let marker_w = UnicodeWidthStr::width(marker.as_str());
            let first_prefix_w = indent_w + marker_w;
            let cont_prefix = format!("{indent}{}", " ".repeat(marker_w));
            let item_width = width.map(|w| w.saturating_sub(first_prefix_w).max(1));

            let mut rendered_any = false;
            for block in &item.blocks {
                if let Block::List {
                    ordered_start: nested_start,
                    items: nested_items,
                } = block
                {
                    self.render_list(*nested_start, nested_items, depth + 1, width);
                    rendered_any = true;
                    continue;
                }
                let mut nested = self.child(self.base_style);
                nested.render_block(block, item_width);
                let base_line = self.lines.len();
                self.code_block_counter = nested.code_block_counter;
                for mut link in nested.links {
                    link.line += base_line;
                    link.col_start += first_prefix_w;
                    link.col_end += first_prefix_w;
                    self.links.push(link);
                }
                for mut image in nested.images {
                    image.line += base_line;
                    self.images.push(image);
                }
                for mut spot in nested.tui_spots {
                    spot.line += base_line;
                    spot.col_start += first_prefix_w;
                    spot.col_end += first_prefix_w;
                    self.tui_spots.push(spot);
                }
                for mut line in nested.lines {
                    if !rendered_any {
                        line.spans
                            .insert(0, Span::styled(marker.clone(), self.theme.list_bullet));
                        if !indent.is_empty() {
                            line.spans.insert(0, Span::raw(indent.clone()));
                        }
                        rendered_any = true;
                    } else {
                        line.spans.insert(0, Span::raw(cont_prefix.clone()));
                    }
                    self.lines.push(line);
                }
            }
            if !rendered_any {
                let mut spans = Vec::new();
                if !indent.is_empty() {
                    spans.push(Span::raw(indent.clone()));
                }
                spans.push(Span::styled(marker, self.theme.list_bullet));
                self.lines.push(Line::from(spans));
            }
        }
    }

    fn render_code(&mut self, language: Option<&str>, code: &str, width: Option<usize>) {
        let lang_tag = language.unwrap_or("").trim();
        let should_render_mermaid = self.allow_mermaid
            && self.mermaid_mode != MermaidRenderingMode::Off
            && (!self.streaming || self.mermaid_mode == MermaidRenderingMode::Streaming)
            && lang_tag
                .split_whitespace()
                .next()
                .is_some_and(|tag| tag.eq_ignore_ascii_case("mermaid"));
        if should_render_mermaid
            && let Some(art) = mermaid::render_mermaid(
                code,
                mermaid::mermaid_style(self.theme.border_muted, self.theme.body, self.theme.accent),
            )
        {
            if !self.streaming && !art.warnings.is_empty() {
                let extra = if art.warnings.len() > 1 {
                    format!(" (+{} more)", art.warnings.len() - 1)
                } else {
                    String::new()
                };
                self.render_raw_code(language, code, width);
                self.lines.push(Line::from(Span::styled(
                    format!("Mermaid diagram not rendered: {}{extra}", art.warnings[0]),
                    self.theme.warning,
                )));
                return;
            }
            if let Some(avail) = width
                && art.width > avail
            {
                self.render_raw_code(language, code, width);
                if !self.streaming {
                    self.lines.push(Line::from(Span::styled(
                        format!(
                            "Mermaid diagram not rendered: needs {} columns, {avail} available",
                            art.width
                        ),
                        self.theme.warning,
                    )));
                }
                return;
            }
            self.lines.extend(art.lines);
            return;
        }
        self.render_raw_code(language, code, width);
    }

    fn render_raw_code(&mut self, language: Option<&str>, code: &str, width: Option<usize>) {
        let lang_tag = language.unwrap_or("").trim();
        let lang_word = lang_tag.split_whitespace().next().unwrap_or("");
        if let (Some(reg), Some(host)) = (self.tui_registry, self.tui_host) {
            let block_idx = self.code_block_counter;
            let ctx = pi_tui_sdk::MarkdownContext {
                width,
                code_block_indent: self.code_block_indent,
                chip_prefix: self.chip_prefix,
                block_index: block_idx,
                nested: self.nested,
                theme: host.theme(),
            };
            if let Some(view) = reg.render_markdown_code_block(lang_word, code, &ctx, host) {
                self.code_block_counter += 1;
                let base_line = self.lines.len();
                for mut spot in view.spots {
                    spot.line += base_line;
                    self.tui_spots.push(spot);
                }
                self.lines.extend(view.lines);
                return;
            }
        }

        let block_start = self.lines.len();
        self.lines.push(Line::from(Span::styled(
            format!("```{lang_tag}"),
            self.theme.code_block_border,
        )));
        self.push_highlighted_code_body(language, code);
        self.lines.push(Line::from(Span::styled(
            "```",
            self.theme.code_block_border,
        )));
        if let Some(bg) = self.theme.code_block_bg {
            apply_code_block_surface(&mut self.lines[block_start..], bg, width);
        }
    }

    fn push_highlighted_code_body(&mut self, language: Option<&str>, code: &str) {
        let theme = self.theme;
        self.lines.extend(highlight::render_highlighted_lines(
            language,
            code,
            self.code_block_indent,
            theme.body,
            theme.code_block,
            |class| theme.token_style(class),
        ));
    }

    fn render_table(
        &mut self,
        header: &[Vec<InlineRun>],
        rows: &[Vec<Vec<InlineRun>>],
        align: &[TableAlign],
        width: Option<usize>,
    ) {
        let num_cols = header
            .len()
            .max(rows.iter().map(Vec::len).max().unwrap_or(0));
        if num_cols == 0 {
            return;
        }

        // Border overhead: "│ " + (n-1) * " │ " + " │" = 3n + 1
        let border_overhead = 3 * num_cols + 1;
        if let Some(avail_w) = width {
            let available_for_cells = avail_w.saturating_sub(border_overhead);
            if available_for_cells < num_cols {
                // Too narrow for box table; fall back to pipe rows wrapped to width.
                for row in std::iter::once(header).chain(rows.iter().map(Vec::as_slice)) {
                    let raw = format!(
                        "| {} |",
                        row.iter()
                            .map(|cell| self.cell_plain_text(cell))
                            .collect::<Vec<_>>()
                            .join(" | ")
                    );
                    for wrapped in
                        wrap_styled_spans(&[Span::styled(raw, self.base_style)], avail_w.max(1))
                    {
                        self.lines.push(Line::from(wrapped));
                    }
                }
                return;
            }
        }

        const MAX_UNBROKEN_WORD_WIDTH: usize = 30;
        let mut natural_widths = vec![1usize; num_cols];
        let mut min_word_widths = vec![1usize; num_cols];
        for row in std::iter::once(header).chain(rows.iter().map(Vec::as_slice)) {
            for (idx, cell) in row.iter().enumerate() {
                let text = self.cell_plain_text(cell);
                natural_widths[idx] =
                    natural_widths[idx].max(UnicodeWidthStr::width(text.as_str()));
                let longest_word = text
                    .split_whitespace()
                    .map(UnicodeWidthStr::width)
                    .max()
                    .unwrap_or(1)
                    .clamp(1, MAX_UNBROKEN_WORD_WIDTH);
                min_word_widths[idx] = min_word_widths[idx].max(longest_word);
            }
        }

        let col_widths = if let Some(avail_w) = width {
            let available_for_cells = avail_w.saturating_sub(border_overhead);
            let mut min_col_widths = min_word_widths.clone();
            let mut min_cells_w: usize = min_col_widths.iter().sum();
            if min_cells_w > available_for_cells {
                min_col_widths = vec![1usize; num_cols];
                let remaining = available_for_cells.saturating_sub(num_cols);
                if remaining > 0 {
                    let total_weight: usize =
                        min_word_widths.iter().map(|w| w.saturating_sub(1)).sum();
                    let mut allocated = 0usize;
                    for i in 0..num_cols {
                        let weight = min_word_widths[i].saturating_sub(1);
                        let growth = (weight * remaining).checked_div(total_weight).unwrap_or(0);
                        min_col_widths[i] += growth;
                        allocated += growth;
                    }
                    let mut leftover = remaining.saturating_sub(allocated);
                    for col in min_col_widths.iter_mut() {
                        if leftover == 0 {
                            break;
                        }
                        *col += 1;
                        leftover -= 1;
                    }
                }
                min_cells_w = min_col_widths.iter().sum();
            }

            let total_natural: usize = natural_widths.iter().sum::<usize>() + border_overhead;
            if total_natural <= avail_w {
                natural_widths
                    .iter()
                    .enumerate()
                    .map(|(i, &w)| w.max(min_col_widths[i]))
                    .collect::<Vec<_>>()
            } else {
                let total_grow: usize = natural_widths
                    .iter()
                    .enumerate()
                    .map(|(i, &w)| w.saturating_sub(min_col_widths[i]))
                    .sum();
                let extra = available_for_cells.saturating_sub(min_cells_w);
                let mut cols: Vec<usize> = min_col_widths
                    .iter()
                    .enumerate()
                    .map(|(i, &min_w)| {
                        let delta = natural_widths[i].saturating_sub(min_w);
                        let grow = (delta * extra).checked_div(total_grow).unwrap_or(0);
                        min_w + grow
                    })
                    .collect();
                let allocated: usize = cols.iter().sum();
                let mut remaining = available_for_cells.saturating_sub(allocated);
                while remaining > 0 {
                    let mut grew = false;
                    for i in 0..num_cols {
                        if remaining == 0 {
                            break;
                        }
                        if cols[i] < natural_widths[i] {
                            cols[i] += 1;
                            remaining -= 1;
                            grew = true;
                        }
                    }
                    if !grew {
                        break;
                    }
                }
                cols
            }
        } else {
            natural_widths
        };

        let border_style = self.base_style;
        let top = table_border_line('┌', '┬', '┐', &col_widths, border_style);
        let sep = table_border_line('├', '┼', '┤', &col_widths, border_style);
        let bot = table_border_line('└', '┴', '┘', &col_widths, border_style);

        self.lines.push(top);
        if !header.is_empty() {
            let header_style = self.base_style.add_modifier(Modifier::BOLD);
            self.push_wrapped_table_row(header, &col_widths, align, header_style, border_style);
        }
        if !header.is_empty() && !rows.is_empty() {
            self.lines.push(sep.clone());
        }
        for (idx, row) in rows.iter().enumerate() {
            self.push_wrapped_table_row(row, &col_widths, align, self.base_style, border_style);
            if idx + 1 < rows.len() {
                self.lines.push(sep.clone());
            }
        }
        self.lines.push(bot);
    }

    fn cell_plain_text(&self, cell: &[InlineRun]) -> String {
        let mut out = String::new();
        for run in cell {
            out.push_str(&run.text);
            if !self.hyperlinks
                && let Some(href) = run.style.link.as_deref()
                && should_append_link_url(&run.text, href)
            {
                out.push_str(&format!(" ({href})"));
            }
        }
        out
    }

    fn push_rendered_link(&mut self, line: usize, col_start: usize, col_end: usize, url: &str) {
        if col_end <= col_start {
            return;
        }
        if let Some(last) = self.links.last_mut()
            && last.line == line
            && last.col_end == col_start
            && last.url == url
        {
            last.col_end = col_end;
            return;
        }
        self.links.push(RenderedLink {
            line,
            col_start,
            col_end,
            url: url.to_owned(),
        });
    }

    fn push_wrapped_table_row(
        &mut self,
        cells: &[Vec<InlineRun>],
        col_widths: &[usize],
        align: &[TableAlign],
        cell_base: Style,
        border_style: Style,
    ) {
        let mut wrapped_cells: Vec<Vec<Vec<AnnotatedSpan>>> = Vec::with_capacity(col_widths.len());
        let mut max_lines = 1usize;
        for (col_idx, &col_w) in col_widths.iter().enumerate() {
            let cell = cells.get(col_idx).map(Vec::as_slice).unwrap_or_default();
            let raw_spans = self.inline_annotated_spans(cell, cell_base);
            let wrapped = wrap_annotated_spans(&raw_spans, col_w.max(1));
            max_lines = max_lines.max(wrapped.len());
            wrapped_cells.push(wrapped);
        }

        for line_idx in 0..max_lines {
            let out_line = self.lines.len();
            let mut col = 1usize; // leading "│"
            let mut row_spans = vec![Span::styled("│", border_style)];
            for (col_idx, &col_w) in col_widths.iter().enumerate() {
                let cell_line = wrapped_cells[col_idx]
                    .get(line_idx)
                    .map(Vec::as_slice)
                    .unwrap_or(&[]);
                let used: usize = cell_line
                    .iter()
                    .map(|(span, _)| UnicodeWidthStr::width(span.content.as_ref()))
                    .sum();
                let padding = col_w.saturating_sub(used);
                let (left_pad, right_pad) = match align.get(col_idx).copied().unwrap_or_default() {
                    TableAlign::Left => (0, padding),
                    TableAlign::Center => (padding / 2, padding.saturating_sub(padding / 2)),
                    TableAlign::Right => (padding, 0),
                };
                row_spans.push(Span::styled(" ".repeat(left_pad + 1), cell_base));
                col += left_pad + 1;
                for (span, url) in cell_line {
                    let w = UnicodeWidthStr::width(span.content.as_ref());
                    if let Some(url) = url
                        && w > 0
                    {
                        self.push_rendered_link(out_line, col, col + w, url);
                    }
                    col += w;
                    row_spans.push(span.clone());
                }
                row_spans.push(Span::styled(" ".repeat(right_pad + 1), cell_base));
                row_spans.push(Span::styled("│", border_style));
                col += right_pad + 2;
            }
            self.lines.push(Line::from(row_spans));
        }
    }

    fn inline_annotated_spans(
        &self,
        runs: &[InlineRun],
        base: Style,
    ) -> Vec<(Span<'static>, Option<String>)> {
        let mut spans = Vec::new();
        for run in runs {
            let style = inline_style(&run.style, base, self.theme);
            let link_url = run.style.link.clone();
            let rendered_math = if run.style.math {
                latex::render_inline_math(&run.text, self.streaming)
            } else {
                None
            };
            let text = rendered_math.as_deref().unwrap_or(&run.text);
            if !text.is_empty() {
                if let (Some(reg), Some(host)) = (self.tui_registry, self.tui_host)
                    && !run.style.code
                    && !run.style.math
                    && run.style.link.is_none()
                {
                    let ctx = pi_tui_sdk::MarkdownContext {
                        width: None,
                        code_block_indent: self.code_block_indent,
                        chip_prefix: self.chip_prefix,
                        block_index: 0,
                        nested: self.nested,
                        theme: host.theme(),
                    };
                    for sw in reg
                        .transform_markdown_inline(vec![Span::styled(text.to_owned(), style)], &ctx)
                    {
                        spans.push((sw, None));
                    }
                } else {
                    spans.push((Span::styled(text.to_owned(), style), link_url));
                }
            }
            if !self.hyperlinks
                && let Some(href) = run.style.link.as_deref()
                && should_append_link_url(&run.text, href)
            {
                spans.push((
                    Span::styled(format!(" ({href})"), self.theme.link_url),
                    None,
                ));
            }
        }
        spans
    }

    fn push_inline_lines(&mut self, runs: &[InlineRun], base: Style, width: Option<usize>) {
        // Split on explicit '\n' first, tracking link URLs alongside each span.
        let mut logical_lines: Vec<Vec<(Span<'static>, Option<String>)>> = Vec::new();
        let mut current: Vec<(Span<'static>, Option<String>)> = Vec::new();
        for run in runs {
            let style = inline_style(&run.style, base, self.theme);
            let link_url = run.style.link.clone();
            let rendered_math = if run.style.math {
                latex::render_inline_math(&run.text, self.streaming)
            } else {
                None
            };
            let text = rendered_math.as_deref().unwrap_or(&run.text);
            let mut parts = text.split('\n').peekable();
            while let Some(part) = parts.next() {
                if !part.is_empty() {
                    if let (Some(reg), Some(host)) = (self.tui_registry, self.tui_host)
                        && !run.style.code
                        && !run.style.math
                        && run.style.link.is_none()
                    {
                        let ctx = pi_tui_sdk::MarkdownContext {
                            width,
                            code_block_indent: self.code_block_indent,
                            chip_prefix: self.chip_prefix,
                            block_index: 0,
                            nested: self.nested,
                            theme: host.theme(),
                        };
                        for sw in reg.transform_markdown_inline(
                            vec![Span::styled(part.to_owned(), style)],
                            &ctx,
                        ) {
                            current.push((sw, None));
                        }
                    } else {
                        current.push((Span::styled(part.to_owned(), style), link_url.clone()));
                    }
                }
                if parts.peek().is_some() {
                    logical_lines.push(std::mem::take(&mut current));
                }
            }
            if !self.hyperlinks
                && let Some(href) = run.style.link.as_deref()
                && should_append_link_url(&run.text, href)
            {
                current.push((
                    Span::styled(format!(" ({href})"), self.theme.link_url),
                    None,
                ));
            }
        }
        logical_lines.push(current);

        for logical in logical_lines {
            let wrapped = if let Some(max_w) = width {
                wrap_annotated_spans(&logical, max_w.max(1))
            } else {
                vec![logical]
            };
            for row in wrapped {
                let line_idx = self.lines.len();
                let mut col = 0usize;
                let mut spans = Vec::with_capacity(row.len());
                for (span, url) in row {
                    let w = UnicodeWidthStr::width(span.content.as_ref());
                    if let Some(url) = url
                        && w > 0
                    {
                        self.push_rendered_link(line_idx, col, col + w, &url);
                    }
                    col += w;
                    spans.push(span);
                }
                self.lines.push(Line::from(spans));
            }
        }
    }
}

fn should_append_link_url(text: &str, href: &str) -> bool {
    let trimmed_text = text.trim();
    if trimmed_text.is_empty() || href.is_empty() {
        return false;
    }
    let href_cmp = href.strip_prefix("mailto:").unwrap_or(href);
    trimmed_text != href && trimmed_text != href_cmp
}

fn inline_style(style: &InlineStyle, base: Style, theme: MarkdownTheme) -> Style {
    let mut result = base;
    if style.bold {
        result = result.add_modifier(Modifier::BOLD);
    }
    if style.italic {
        result = result.add_modifier(Modifier::ITALIC);
    }
    if style.strikethrough {
        result = result.add_modifier(Modifier::CROSSED_OUT);
    }
    if style.link.is_some() {
        result = result.patch(theme.link).add_modifier(Modifier::UNDERLINED);
    }
    if style.code {
        result = result.patch(theme.code);
    }
    result
}

fn apply_code_block_surface(lines: &mut [Line<'static>], bg: Color, width: Option<usize>) {
    let pad_style = Style::default().bg(bg);
    for line in lines {
        for span in &mut line.spans {
            if span.style.bg.is_none() {
                span.style = span.style.bg(bg);
            }
        }
        if let Some(target_w) = width {
            let used: usize = line
                .spans
                .iter()
                .map(|s| UnicodeWidthStr::width(s.content.as_ref()))
                .sum();
            if used < target_w {
                line.spans
                    .push(Span::styled(" ".repeat(target_w - used), pad_style));
            }
        }
    }
}

fn table_border_line(
    left: char,
    junction: char,
    right: char,
    widths: &[usize],
    style: Style,
) -> Line<'static> {
    let mut text = String::from(left);
    for (index, width) in widths.iter().enumerate() {
        text.push_str(&"─".repeat(width.saturating_add(2)));
        text.push(if index + 1 == widths.len() {
            right
        } else {
            junction
        });
    }
    Line::from(Span::styled(text, style))
}

/// Wrap styled spans into display-width-bounded visual rows, preferring whitespace boundaries.
pub fn wrap_styled_spans(spans: &[Span<'static>], max_width: usize) -> Vec<Vec<Span<'static>>> {
    let annotated = spans
        .iter()
        .cloned()
        .map(|span| (span, None))
        .collect::<Vec<_>>();
    wrap_annotated_spans(&annotated, max_width)
        .into_iter()
        .map(|row| row.into_iter().map(|(span, _)| span).collect())
        .collect()
}

/// Wrap pre-built `Line`s to `width - 2*padding_x` and prepend `" ".repeat(padding_x)` on every
/// visual line so card padding is preserved across wrapped continuations.
pub fn wrap_lines_with_padding(
    lines: Vec<Line<'static>>,
    width: usize,
    padding_x: usize,
) -> Vec<Line<'static>> {
    let inner_width = width.saturating_sub(padding_x.saturating_mul(2)).max(1);
    let prefix = if padding_x > 0 {
        Some(" ".repeat(padding_x))
    } else {
        None
    };
    let mut out = Vec::with_capacity(lines.len());
    for line in lines {
        let line_style = line.style;
        let wrapped = wrap_styled_spans(&line.spans, inner_width);
        for mut row in wrapped {
            if let Some(ref pad) = prefix {
                row.insert(0, Span::raw(pad.clone()));
            }
            out.push(Line::from(row).style(line_style));
        }
    }
    out
}

fn wrap_annotated_spans(
    spans: &[(Span<'static>, Option<String>)],
    max_width: usize,
) -> Vec<Vec<(Span<'static>, Option<String>)>> {
    let max_width = max_width.max(1);
    let mut rows: Vec<Vec<(Span<'static>, Option<String>)>> = Vec::new();
    let mut current_row: Vec<(Span<'static>, Option<String>)> = Vec::new();
    let mut current_w = 0usize;

    // Flatten into atomic word / whitespace runs so we can break cleanly at spaces.
    let mut pieces: Vec<(String, Style, Option<String>, bool)> = Vec::new();
    for (span, url) in spans {
        let text = span.content.as_ref();
        if text.is_empty() {
            continue;
        }
        let mut iter = text.char_indices().peekable();
        while let Some((start, ch)) = iter.next() {
            let is_ws = ch.is_whitespace();
            let mut end = start + ch.len_utf8();
            while let Some(&(next_idx, next_ch)) = iter.peek() {
                if next_ch.is_whitespace() == is_ws {
                    end = next_idx + next_ch.len_utf8();
                    iter.next();
                } else {
                    break;
                }
            }
            pieces.push((text[start..end].to_owned(), span.style, url.clone(), is_ws));
        }
    }

    let push_chunk = |row: &mut Vec<(Span<'static>, Option<String>)>,
                      text: String,
                      style: Style,
                      url: Option<String>| {
        if let Some((last_span, last_url)) = row.last_mut()
            && last_span.style == style
            && *last_url == url
        {
            last_span.content.to_mut().push_str(&text);
            return;
        }
        row.push((Span::styled(text, style), url));
    };

    for (piece, style, url, is_ws) in pieces {
        let piece_w = UnicodeWidthStr::width(piece.as_str());
        if current_w + piece_w <= max_width {
            push_chunk(&mut current_row, piece, style, url);
            current_w += piece_w;
            continue;
        }
        if is_ws {
            // Drop trailing wrap whitespace and start a new row.
            if !current_row.is_empty() {
                rows.push(std::mem::take(&mut current_row));
                current_w = 0;
            }
            continue;
        }
        if piece_w <= max_width {
            if !current_row.is_empty() {
                rows.push(std::mem::take(&mut current_row));
            }
            push_chunk(&mut current_row, piece, style, url);
            current_w = piece_w;
            continue;
        }
        // Overlong word: break character-by-character across rows.
        if !current_row.is_empty() {
            rows.push(std::mem::take(&mut current_row));
            current_w = 0;
        }
        let mut chunk = String::new();
        let mut chunk_w = 0usize;
        for ch in piece.chars() {
            let cw = UnicodeWidthChar::width(ch).unwrap_or(0);
            if chunk_w + cw > max_width && !chunk.is_empty() {
                push_chunk(
                    &mut current_row,
                    std::mem::take(&mut chunk),
                    style,
                    url.clone(),
                );
                rows.push(std::mem::take(&mut current_row));
                chunk_w = 0;
            }
            chunk.push(ch);
            chunk_w += cw;
        }
        if !chunk.is_empty() {
            push_chunk(&mut current_row, chunk, style, url);
            current_w = chunk_w;
        }
    }

    if !current_row.is_empty() || rows.is_empty() {
        rows.push(current_row);
    }
    rows
}

fn is_inlineable_image_url(url: &str) -> bool {
    let trimmed = url.trim();
    if trimmed.is_empty() {
        return false;
    }
    if trimmed.starts_with("data:image/") && trimmed.contains(";base64,") {
        return true;
    }
    let lower = trimmed.to_ascii_lowercase();
    if lower.starts_with("http://") || lower.starts_with("https://") {
        return false;
    }
    matches!(
        std::path::Path::new(trimmed)
            .extension()
            .and_then(|e| e.to_str())
            .map(str::to_ascii_lowercase)
            .as_deref(),
        Some("png" | "jpg" | "jpeg" | "gif" | "webp" | "bmp")
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(lines: &[Line<'_>]) -> String {
        lines
            .iter()
            .map(Line::to_string)
            .collect::<Vec<_>>()
            .join("\n")
    }

    #[test]
    fn headings_match_legacy_pi_h1_underline_h2_bold_h3_hashes_and_md_heading_color() {
        let theme = DefaultTuiTheme::default();
        let md_theme = MarkdownTheme::from_tui_theme(&theme, None, None);
        let rendered = render("# One\n\n## Two\n\n### Three", false, md_theme);
        let h1 = &rendered.lines[0];
        let h2 = &rendered.lines[2];
        let h3 = &rendered.lines[4];

        assert_eq!(h1.to_string(), "One");
        assert!(h1.spans[0].style.add_modifier.contains(Modifier::BOLD));
        assert!(
            h1.spans[0]
                .style
                .add_modifier
                .contains(Modifier::UNDERLINED)
        );
        assert_eq!(h1.spans[0].style.fg, theme.fg_color(FgToken::MdHeading));

        assert_eq!(h2.to_string(), "Two");
        assert!(h2.spans[0].style.add_modifier.contains(Modifier::BOLD));
        assert!(
            !h2.spans[0]
                .style
                .add_modifier
                .contains(Modifier::UNDERLINED)
        );

        assert_eq!(h3.to_string(), "### Three");
        assert_eq!(h3.spans[0].style.fg, theme.fg_color(FgToken::MdHeading));
    }

    #[test]
    fn code_blocks_render_fences_transparent_bg_and_theme_syntax_tokens() {
        // System theme stays transparent (`None`), while named themes apply subtle code surfaces.
        let system = DefaultTuiTheme::default();
        let sys_md = MarkdownTheme::from_tui_theme(&system, None, None);
        let sys_rendered = render("Use `pi`:\n\n```rust\nfn main() {}\n```", false, sys_md);
        assert!(
            sys_rendered.lines[0]
                .spans
                .iter()
                .all(|s| s.style.bg.is_none())
        );
        assert!(
            sys_rendered.lines[3]
                .spans
                .iter()
                .all(|s| s.style.bg.is_none())
        );

        let theme = DefaultTuiTheme::default();
        let inline_bg = Some(Color::Rgb(40, 36, 56));
        let block_bg = Some(Color::Rgb(30, 28, 42));
        let md_theme = MarkdownTheme::from_tui_theme(&theme, inline_bg, block_bg);
        let rendered = render("```rust\nfn main() {}\n```", false, md_theme);
        assert_eq!(rendered.lines[0].to_string(), "```rust");
        assert_eq!(
            rendered.lines[0].spans[0].style.fg,
            theme.fg_color(FgToken::MdCodeBlockBorder)
        );
        assert_eq!(rendered.lines[0].spans[0].style.bg, block_bg);
        assert_eq!(rendered.lines[1].to_string(), "  fn main() {}");
        assert!(
            rendered.lines[1]
                .spans
                .iter()
                .all(|s| s.style.bg == block_bg)
        );
        assert!(
            rendered.lines[1]
                .spans
                .iter()
                .any(|s| s.content == "fn" && s.style.fg == theme.fg_color(FgToken::SyntaxKeyword))
        );
        assert_eq!(rendered.lines[2].to_string(), "```");

        let inline = render("Run `cargo test`", false, md_theme);
        assert!(inline.lines[0].spans.iter().any(|s| {
            s.content == "cargo test"
                && s.style.fg == theme.fg_color(FgToken::MdCode)
                && s.style.bg == inline_bg
        }));
    }

    #[test]
    fn links_append_url_without_osc8_and_record_link_spans_with_osc8() {
        let md_theme = MarkdownTheme::new(Appearance::Dark);
        let fallback = render_with_options(
            "See [docs](https://example.com) and https://same.dev",
            false,
            md_theme,
            MarkdownRenderOptions {
                hyperlinks: false,
                ..Default::default()
            },
        );
        let plain = text(&fallback.lines);
        assert!(plain.contains("docs (https://example.com)"));
        assert!(!plain.contains("https://same.dev (https://same.dev)"));

        let osc8 = render_with_options(
            "See [docs](https://example.com)",
            false,
            md_theme,
            MarkdownRenderOptions {
                hyperlinks: true,
                ..Default::default()
            },
        );
        let osc8_text = text(&osc8.lines);
        assert!(osc8_text.contains("docs"));
        assert!(!osc8_text.contains("(https://example.com)"));
        assert_eq!(osc8.links.len(), 1);
        assert_eq!(osc8.links[0].url, "https://example.com");
    }

    #[test]
    fn wide_tables_shrink_columns_and_wrap_cells_within_width() {
        let md = "| Column One | Column Two |\n| --- | --- |\n| alpha beta gamma delta | epsilon zeta eta theta |";
        let rendered = render_with_options(
            md,
            false,
            MarkdownTheme::new(Appearance::Dark),
            MarkdownRenderOptions {
                width: Some(32),
                ..Default::default()
            },
        );
        assert!(rendered.lines.len() > 5, "expected wrapped multi-line rows");
        for line in &rendered.lines {
            assert!(
                UnicodeWidthStr::width(line.to_string().as_str()) <= 32,
                "table row exceeded width 32: {:?}",
                line.to_string()
            );
        }
    }

    #[test]
    fn blockquotes_and_lists_preserve_prefixes_across_wrapped_lines() {
        let md = "> one two three four five six\n\n- bullet alpha beta gamma delta";
        let rendered = render_with_options(
            md,
            false,
            MarkdownTheme::new(Appearance::Dark),
            MarkdownRenderOptions {
                width: Some(16),
                ..Default::default()
            },
        );
        let quote_lines: Vec<_> = rendered
            .lines
            .iter()
            .take_while(|l| !l.spans.is_empty())
            .collect();
        assert!(quote_lines.len() >= 2);
        for line in quote_lines {
            assert!(line.to_string().starts_with("│ "));
        }
        let list_lines: Vec<_> = rendered
            .lines
            .iter()
            .skip_while(|l| !l.to_string().starts_with("• "))
            .collect();
        assert!(list_lines.len() >= 2);
        assert!(list_lines[0].to_string().starts_with("• "));
        assert!(list_lines[1].to_string().starts_with("  "));
    }

    #[test]
    fn unordered_list_bullets_vary_by_depth_and_fall_back_to_ascii() {
        let source = "- top\n  - nested\n    - deep\n1. ordered\n";
        let unicode = render_with_options(
            source,
            false,
            MarkdownTheme::new(Appearance::Dark),
            MarkdownRenderOptions::default(),
        );
        let unicode_lines: Vec<String> = unicode.lines.iter().map(ToString::to_string).collect();
        assert!(
            unicode_lines.iter().any(|l| l == "• top"),
            "{unicode_lines:?}"
        );
        assert!(
            unicode_lines.iter().any(|l| l == "    ◦ nested"),
            "{unicode_lines:?}"
        );
        assert!(
            unicode_lines.iter().any(|l| l == "        ▪ deep"),
            "{unicode_lines:?}"
        );
        assert!(
            unicode_lines.iter().any(|l| l == "1. ordered"),
            "{unicode_lines:?}"
        );

        let ascii = render_with_options(
            source,
            false,
            MarkdownTheme::new(Appearance::Dark),
            MarkdownRenderOptions {
                ascii_only: true,
                ..Default::default()
            },
        );
        let ascii_lines: Vec<String> = ascii.lines.iter().map(ToString::to_string).collect();
        assert!(ascii_lines.iter().any(|l| l == "- top"), "{ascii_lines:?}");
        assert!(
            ascii_lines.iter().any(|l| l == "    - nested"),
            "{ascii_lines:?}"
        );
        assert!(
            ascii_lines.iter().any(|l| l == "        - deep"),
            "{ascii_lines:?}"
        );
    }

    #[test]
    fn links_with_inline_code_and_table_cells_coalesce_exact_spans() {
        let md_theme = MarkdownTheme::new(Appearance::Dark);
        let rendered = render_with_options(
            "[查看 Deploy 部署单 #1042](https://deploy.example/1042) · [查看 `canary_rollout_r3` 频道](https://chat.example/canary)\n\n| Item | Link |\n| --- | --- |\n| A | [Docs](https://docs.example) |",
            false,
            md_theme,
            MarkdownRenderOptions {
                hyperlinks: true,
                ..Default::default()
            },
        );
        assert_eq!(rendered.links.len(), 3, "links={:?}", rendered.links);
        assert_eq!(rendered.links[0].line, 0);
        assert_eq!(rendered.links[0].col_start, 0);
        assert_eq!(
            rendered.links[0].col_end,
            UnicodeWidthStr::width("查看 Deploy 部署单 #1042")
        );
        assert_eq!(rendered.links[0].url, "https://deploy.example/1042");

        let second_start = UnicodeWidthStr::width("查看 Deploy 部署单 #1042 · ");
        let second_width = UnicodeWidthStr::width("查看 canary_rollout_r3 频道");
        assert_eq!(rendered.links[1].line, 0);
        assert_eq!(rendered.links[1].col_start, second_start);
        assert_eq!(rendered.links[1].col_end, second_start + second_width);
        assert_eq!(rendered.links[1].url, "https://chat.example/canary");

        let table_link = &rendered.links[2];
        assert_eq!(table_link.url, "https://docs.example");
        let table_line = rendered.lines[table_link.line].to_string();
        let before = table_line
            .split("Docs")
            .next()
            .expect("Docs rendered inside table row");
        assert_eq!(table_link.col_start, UnicodeWidthStr::width(before));
        assert_eq!(table_link.col_end, table_link.col_start + "Docs".len());
    }

    #[test]
    fn render_streaming_cached_matches_oneshot_and_reuses_settled_blocks() {
        let md_theme = MarkdownTheme::new(Appearance::Dark);
        let opts = MarkdownRenderOptions {
            width: Some(80),
            padding_x: 1,
            padding_y: 0,
            hyperlinks: true,
            ..Default::default()
        };
        let mut cache = StreamingMarkdownCache::new();
        let deltas = [
            "## Heading\n\nFirst paragraph with [Docs](https://docs.example).\n\n",
            "```rust\nfn main() {\n    println!(\"hi\");\n}\n```\n\n",
            "> A quoted note\n> second line\n\n",
            "Now streaming **bold tail",
            " still typing",
            "** done.",
        ];
        let mut doc = String::new();
        for delta in deltas {
            doc.push_str(delta);
            let incremental = render_streaming_cached(&mut cache, &doc, md_theme, opts);
            let oneshot = render_with_options(&doc, true, md_theme, opts);
            assert_eq!(
                incremental.lines, oneshot.lines,
                "lines mismatch for:\n{doc}"
            );
            assert_eq!(
                incremental.links, oneshot.links,
                "links mismatch for:\n{doc}"
            );
            assert_eq!(
                incremental.images, oneshot.images,
                "images mismatch for:\n{doc}"
            );
        }
        assert!(
            cache.settled_block_count() >= 4,
            "expected heading, paragraph, code block, and quote to stay settled: {}",
            cache.settled_block_count()
        );
    }
}
