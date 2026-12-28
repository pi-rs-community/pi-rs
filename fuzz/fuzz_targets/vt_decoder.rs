#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    #[cfg(unix)]
    {
        let _ = pi_tui_runtime::platform::input::fuzz_decode_vt_bytes(data);
    }
});
