#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if let Ok(cmd) = std::str::from_utf8(data) {
        let _ = pi_agent::permissions::ShellLexer::tokenize(cmd);
        let _ = pi_agent::permissions::ShellLexer::tokenize_lossy(cmd);
        let _ = pi_agent::permissions::is_safe_readonly_shell_command(cmd);
    }
});
