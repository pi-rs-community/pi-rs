//! Deterministic benchmark harness for TUI streaming layout, frame painting, and session discovery.

use std::path::Path;
use std::time::Instant;

use pi_core::{Message, ToolCallId};
use pi_tui_kit::RgbColor;
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use ratatui::layout::Rect;

use super::session_catalog::discover_session_choices;
use super::state::App;
use super::terminal::UiPalette;
use super::text_selection::ScreenTextSurface;
use super::transcript::{ToolState, TranscriptItem, latest_context_usage};
use super::view;

#[doc(hidden)]
pub mod bench_support {
    use super::*;

    pub fn discover_session_choices_count(current_path: &Path, current_cwd: &Path) -> usize {
        discover_session_choices(current_path, current_cwd).len()
    }

    pub fn latest_context_usage_tokens(messages: &[Message]) -> u64 {
        latest_context_usage(messages).tokens
    }

    pub struct TranscriptBenchHarness {
        app: App,
        terminal: Terminal<TestBackend>,
        palette: UiPalette,
        base_streaming_text: String,
    }

    impl TranscriptBenchHarness {
        pub fn new(
            history_pairs: usize,
            light_appearance: bool,
            width: u16,
            height: u16,
        ) -> Result<Self, String> {
            let mut transcript = Vec::with_capacity(history_pairs * 3 + 1);
            for index in 0..history_pairs {
                transcript.push(TranscriptItem::User(format!(
                    "Investigate performance hotspot #{index} across streaming layout and context tokens."
                )));
                transcript.push(TranscriptItem::Assistant {
                    thinking: String::new(),
                    text: format!(
                        "## Step {index}\n\n- Checked module `pi_cli::tui::view`\n- Verified layout pass {index}\n\n```rust\nfn step_{index}(items: usize) -> usize {{\n    items.saturating_add({index})\n}}\n```"
                    ),
                    segments: Vec::new(),
                    streaming: false,
                    error: None,
                });
                transcript.push(TranscriptItem::Tool {
                    render_result: None,
                    id: ToolCallId::new(format!("call-{index}")),
                    name: "read".to_string(),
                    detail: Some("apps/pi-cli/src/tui/view.rs".to_string()),
                    input: Some("{\"path\":\"apps/pi-cli/src/tui/view.rs\"}".to_string()),
                    output: Some("cached_transcript_layout ok".to_string()),
                    state: ToolState::Succeeded,
                });
            }
            let base_streaming_text =
                "## Streaming Response\n\nAnalyzing frame budget and incremental markdown paint:\n"
                    .to_string();
            let streaming_index = transcript.len();
            transcript.push(TranscriptItem::Assistant {
                thinking: String::new(),
                text: base_streaming_text.clone(),
                segments: Vec::new(),
                streaming: true,
                error: None,
            });
            let background = if light_appearance {
                RgbColor::new(247, 247, 249)
            } else {
                RgbColor::new(23, 23, 25)
            };
            let palette = UiPalette::from_background(Some(background));
            let mut app = App::for_test();
            app.transcript.items = crate::transcript::TranscriptStore::from_vec(transcript);
            app.transcript.streaming_assistant = Some(streaming_index);
            app.transcript.working_started_at = Some(Instant::now());
            app.status = "Working…".to_string();
            app.session.session_tokens = 12_450;
            app.session.session_usage = pi_core::Usage {
                input: 8_450,
                output: 4_000,
                total_tokens: 12_450,
                ..pi_core::Usage::default()
            };
            app.session.context_tokens = Some(8_192);
            app.session.is_running = true;
            app.viewport.appearance.set(palette.terminal_appearance);
            app.viewport
                .has_terminal_background
                .set(palette.has_background());
            app.viewport.terminal_colors.set(palette.terminal_colors);
            let Ok(terminal) = Terminal::new(TestBackend::new(width, height));
            let mut harness = Self {
                app,
                terminal,
                palette,
                base_streaming_text,
            };
            harness.warm_cache()?;
            Ok(harness)
        }

        fn warm_cache(&mut self) -> Result<(), String> {
            let Ok(area) = self.terminal.size();
            let _ =
                view::extension_surface_areas(Rect::new(0, 0, area.width, area.height), &self.app);
            let Ok(_) = self
                .terminal
                .draw(|frame| view::draw(frame, &self.app, self.palette));
            Ok(())
        }

        pub fn reset_streaming_tail(&mut self) -> Result<(), String> {
            if let Some(index) = self.app.transcript.streaming_assistant
                && let Some(TranscriptItem::Assistant { text, .. }) =
                    self.app.transcript.items.get_mut(index)
            {
                text.clone_from(&self.base_streaming_text);
            }
            self.warm_cache()
        }

        pub fn step_streaming_delta(&mut self, delta: &str) -> Result<usize, String> {
            if let Some(index) = self.app.transcript.streaming_assistant
                && let Some(TranscriptItem::Assistant { text, .. }) =
                    self.app.transcript.items.get_mut(index)
            {
                text.push_str(delta);
            }
            let Ok(area) = self.terminal.size();
            let _ = std::hint::black_box(view::extension_surface_areas(
                Rect::new(0, 0, area.width, area.height),
                &self.app,
            ));
            let Ok(_) = self
                .terminal
                .draw(|frame| view::draw(frame, &self.app, self.palette));
            Ok(self.app.transcript.items.len())
        }

        pub fn draw_cached_frame(&mut self) -> Result<usize, String> {
            self.app.advance_animation();
            let Ok(completed) = self
                .terminal
                .draw(|frame| view::draw(frame, &self.app, self.palette));
            let areas = view::ui_areas(completed.area, &self.app);
            let surface = ScreenTextSurface::capture(completed.buffer);
            std::hint::black_box(&areas);
            std::hint::black_box(&surface);
            Ok(usize::from(completed.area.width) * usize::from(completed.area.height))
        }

        /// Simulates a plugin chrome/region/popover revision tick (e.g. footer probe or popover
        /// interaction) and verifies transcript layout cache stays hit without rebuild.
        pub fn step_plugin_chrome_tick(&mut self) -> Result<usize, String> {
            self.app.host.chrome_ui_revision = self.app.host.chrome_ui_revision.wrapping_add(1);
            let Ok(completed) = self
                .terminal
                .draw(|frame| view::draw(frame, &self.app, self.palette));
            Ok(usize::from(completed.area.width) * usize::from(completed.area.height))
        }

        /// Prepares a multi-block streaming assistant message (settled code/prose blocks + volatile tail)
        /// for benchmarking incremental streaming Markdown deltas.
        pub fn seed_long_streaming_markdown(
            &mut self,
            settled_sections: usize,
        ) -> Result<(), String> {
            let mut body = String::new();
            for i in 0..settled_sections {
                body.push_str(&format!(
                    "### Section {i}\n\nExplanation for section {i} with `inline_code` and **bold**.\n\n```rust\nfn section_{i}(x: usize) -> usize {{\n    x.saturating_add({i})\n}}\n```\n\n"
                ));
            }
            body.push_str("Streaming tail paragraph:");
            self.base_streaming_text = body;
            self.reset_streaming_tail()
        }

        /// Installs a Ratatui [`pi_tui_sdk::TuiRegistry`] (e.g. `TidyPlugin`) and warms
        /// the transcript layout cache.
        pub fn with_tui_registry(
            mut self,
            registry: std::sync::Arc<pi_tui_sdk::TuiRegistry>,
        ) -> Result<Self, String> {
            self.app.host.tui_registry = registry;
            self.warm_cache()?;
            Ok(self)
        }

        /// Switches between fullscreen alternate-screen mode (`true`) and `--no-fullscreen` inline
        /// viewport mode (`false`), re-warming layout caches.
        pub fn with_fullscreen(mut self, fullscreen: bool) -> Result<Self, String> {
            self.app.viewport.fullscreen = fullscreen;
            self.warm_cache()?;
            Ok(self)
        }

        /// Seeds the streaming assistant tail with an unclosed fenced Rust code block containing
        /// `open_code_lines` lines to benchmark incremental syntax highlighting + Tidy rendering.
        pub fn seed_open_code_block_streaming(
            &mut self,
            open_code_lines: usize,
        ) -> Result<(), String> {
            let mut body = String::from(
                "### Streaming Refactor\n\nApplying incremental highlight pass across the open code block:\n\n```rust\n",
            );
            for line in 0..open_code_lines {
                body.push_str(&format!(
                    "pub fn compute_frame_slot_{line}(acc: usize, delta: usize) -> usize {{ acc.wrapping_add(delta ^ {line}) }}\n"
                ));
            }
            self.base_streaming_text = body;
            self.reset_streaming_tail()
        }

        /// Appends a large tool result payload (e.g. 5 MiB) and warms layout caches to benchmark
        /// viewport painting and clamping under oversized tool output.
        pub fn seed_large_tool_payload(&mut self, bytes: usize) -> Result<(), String> {
            let chunk = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcde\n";
            let repeats = bytes / chunk.len() + 1;
            let mut payload = String::with_capacity(bytes + chunk.len());
            for _ in 0..repeats {
                payload.push_str(chunk);
            }
            payload.truncate(bytes);
            self.app.transcript.items.push(TranscriptItem::Tool {
                render_result: None,
                id: ToolCallId::new("call-5mb"),
                name: "bash".to_string(),
                detail: Some("cat large-5mb.log".to_string()),
                input: Some("{\"command\":\"cat large-5mb.log\"}".to_string()),
                output: Some(payload),
                state: ToolState::Succeeded,
            });
            self.warm_cache()
        }
    }
}
