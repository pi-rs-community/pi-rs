use std::io::IsTerminal;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use pi_coding::mcp_cli;
use pi_core::{AbortHandle, AbortSignal};
use pi_mcp::McpOAuthPrompt;

pub(crate) use pi_coding::mcp_cli::McpCommandContext;

pub(crate) async fn run(arguments: &[String], context: &McpCommandContext) -> Result<i32, String> {
    mcp_cli::run_with_prompt(arguments, context, Arc::new(ShellOAuthPrompt)).await
}

struct ShellOAuthPrompt;

#[async_trait]
impl McpOAuthPrompt for ShellOAuthPrompt {
    fn show_authorization_url(&self, url: &str) -> Result<(), String> {
        println!("Authorize MCP access in your browser:\n{url}");
        Ok(())
    }

    fn notify(&self, message: &str) -> Result<(), String> {
        eprintln!("{message}");
        Ok(())
    }

    async fn redirect_url(&self, signal: AbortSignal) -> Result<Option<String>, String> {
        if !std::io::stdin().is_terminal() {
            signal.wait().await;
            return Ok(None);
        }
        let (abort, stop) = AbortHandle::new();
        let (send, receive) = tokio::sync::oneshot::channel();
        let thread = std::thread::spawn(move || {
            let _ = send.send(read_pasted_redirect(stop));
        });
        let _reader = ShellReader {
            abort,
            thread: Some(thread),
        };
        tokio::select! {
            biased;
            () = signal.wait() => Ok(None),
            result = receive => result.map_err(|_| "MCP callback input stopped unexpectedly".to_string())?,
        }
    }
}

struct ShellReader {
    abort: AbortHandle,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Drop for ShellReader {
    fn drop(&mut self) {
        self.abort.abort();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

fn read_pasted_redirect(signal: AbortSignal) -> Result<Option<String>, String> {
    use crossterm::event::{self, Event, KeyCode, KeyEventKind, KeyModifiers};
    struct RawMode;
    impl Drop for RawMode {
        fn drop(&mut self) {
            if pi_tui_runtime::take_active_terminal_fullscreen().is_some() {
                let _ = crossterm::terminal::disable_raw_mode();
            }
        }
    }
    eprintln!(
        "Waiting for callback; or paste the complete redirect URL (hidden). Esc/Ctrl-C cancels."
    );
    pi_tui_runtime::install_terminal_panic_hook_once();
    crossterm::terminal::enable_raw_mode().map_err(|_| "Could not start MCP callback input")?;
    pi_tui_runtime::mark_raw_terminal_active(false);
    let _raw = RawMode;
    let mut value = String::new();
    while !signal.is_aborted() {
        if !event::poll(Duration::from_millis(25))
            .map_err(|_| "Could not read MCP callback input")?
        {
            continue;
        }
        match event::read().map_err(|_| "Could not read MCP callback input")? {
            Event::Key(key) if key.kind != KeyEventKind::Release => match key.code {
                KeyCode::Enter => return Ok((!value.trim().is_empty()).then_some(value)),
                KeyCode::Esc => return Ok(None),
                KeyCode::Char('c') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                    return Ok(None);
                }
                _ if pi_tui_kit::components::apply_single_line_delete_key(&mut value, key) => {}
                KeyCode::Char(ch)
                    if !key.modifiers.intersects(
                        KeyModifiers::CONTROL | KeyModifiers::ALT | KeyModifiers::SUPER,
                    ) =>
                {
                    value.push(ch)
                }
                _ => {}
            },
            Event::Paste(paste) => value.push_str(&paste),
            _ => {}
        }
        if value.len() > 16384 {
            return Err("MCP callback URL is too long".into());
        }
    }
    Ok(None)
}
