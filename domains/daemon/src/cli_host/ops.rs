use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::time::Duration;

use pi_plugin::{AbortHandle, AbortSignal};

use super::DaemonCliEnv;
use super::daemon::resolve_agent_dir_only;
use super::supervisor::wait_for_termination_signal;

const TAIL_CHUNK_BYTES: usize = 64 * 1024;
const MAX_TAIL_READ_BYTES: u64 = 16 * 1024 * 1024;
const FOLLOW_POLL_INTERVAL: Duration = Duration::from_millis(150);
const FOLLOW_SLEEP_STEP: Duration = Duration::from_millis(25);
const MAX_PENDING_LINE_BYTES: usize = 1024 * 1024;
const MAX_ROTATED_ARCHIVE_LOOKBACK: usize = 5;

pub(crate) async fn run_logs(
    cli: &DaemonCliEnv,
    lines: usize,
    follow: bool,
) -> Result<i32, String> {
    let agent_dir = resolve_agent_dir_only(cli)?;
    let log_path = agent_dir.join("daemon").join("daemon.log");

    if !follow {
        match fs::symlink_metadata(&log_path) {
            Err(err) if err.kind() == ErrorKind::NotFound => {
                eprintln!(
                    "No daemon log found at {} (daemon has not started yet).",
                    log_path.display()
                );
                return Ok(0);
            }
            Err(err) => {
                return Err(format!("failed inspecting {}: {err}", log_path.display()));
            }
            Ok(_) => {}
        }

        let tailed = read_last_n_lines(&log_path, lines)?;
        let mut stdout = std::io::stdout().lock();
        for line in tailed {
            if let Err(err) = writeln!(stdout, "{line}") {
                if err.kind() == ErrorKind::BrokenPipe {
                    return Ok(0);
                }
                return Err(format!("failed writing log output: {err}"));
            }
        }
        if let Err(err) = stdout.flush()
            && err.kind() != ErrorKind::BrokenPipe
        {
            return Err(format!("failed flushing log output: {err}"));
        }
        return Ok(0);
    }

    let (abort_handle, cancel_signal) = AbortHandle::new();
    let signal_task = tokio::spawn({
        let abort_handle = abort_handle.clone();
        async move {
            wait_for_termination_signal().await;
            abort_handle.abort();
        }
    });

    let follow_res = tokio::task::spawn_blocking(move || {
        let mut stdout = std::io::stdout().lock();
        follow_log_stream(&log_path, lines, &mut stdout, cancel_signal)
    })
    .await
    .map_err(|err| format!("log follow task failed: {err}"))?;

    abort_handle.abort();
    signal_task.abort();
    follow_res?;
    Ok(0)
}

fn try_open_readonly_nofollow(path: &Path) -> Result<Option<File>, String> {
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(format!(
                    "refusing to read {}: symbolic links are not allowed",
                    path.display()
                ));
            }
            if !meta.is_file() {
                return Err(format!(
                    "refusing to read {}: expected a regular file",
                    path.display()
                ));
            }
        }
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(format!("failed inspecting {}: {err}", path.display())),
    }

    let mut opts = OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32);
    }
    let file = match opts.open(path) {
        Ok(file) => file,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(format!("failed opening {}: {err}", path.display())),
    };
    let opened_meta = file
        .metadata()
        .map_err(|err| format!("failed inspecting opened {}: {err}", path.display()))?;
    if !opened_meta.is_file() {
        return Err(format!(
            "refusing to read {}: expected a regular file",
            path.display()
        ));
    }
    Ok(Some(file))
}

pub(crate) fn read_last_n_lines(path: &Path, lines: usize) -> Result<Vec<String>, String> {
    let Some(mut file) = try_open_readonly_nofollow(path)? else {
        return Ok(Vec::new());
    };
    if lines == 0 {
        return Ok(Vec::new());
    }
    let len = file
        .metadata()
        .map_err(|err| format!("failed inspecting {}: {err}", path.display()))?
        .len();
    read_last_n_lines_within(&mut file, len, lines)
}

fn read_last_n_lines_within(
    file: &mut File,
    file_len: u64,
    lines: usize,
) -> Result<Vec<String>, String> {
    if file_len == 0 || lines == 0 {
        return Ok(Vec::new());
    }

    file.seek(SeekFrom::Start(file_len - 1))
        .map_err(|err| format!("failed seeking log tail: {err}"))?;
    let mut last_byte = [0_u8; 1];
    file.read_exact(&mut last_byte)
        .map_err(|err| format!("failed reading log tail byte: {err}"))?;
    let scan_end = if last_byte[0] == b'\n' {
        file_len - 1
    } else {
        file_len
    };
    if scan_end == 0 {
        return Ok(Vec::new());
    }

    let min_cursor = scan_end.saturating_sub(MAX_TAIL_READ_BYTES);
    let mut cursor = scan_end;
    let mut chunks: Vec<Vec<u8>> = Vec::new();
    let mut newline_count = 0usize;

    while cursor > min_cursor && newline_count < lines {
        let step = u64::try_from(TAIL_CHUNK_BYTES)
            .unwrap_or(u64::MAX)
            .min(cursor - min_cursor);
        let start = cursor - step;
        file.seek(SeekFrom::Start(start))
            .map_err(|err| format!("failed seeking log chunk: {err}"))?;
        let mut buf = vec![0_u8; usize::try_from(step).unwrap_or(TAIL_CHUNK_BYTES)];
        file.read_exact(&mut buf)
            .map_err(|err| format!("failed reading log chunk: {err}"))?;
        newline_count += buf.iter().filter(|&&b| b == b'\n').count();
        chunks.push(buf);
        cursor = start;
    }

    let total_len: usize = chunks.iter().map(Vec::len).sum();
    let mut combined = Vec::with_capacity(total_len);
    for chunk in chunks.into_iter().rev() {
        combined.extend_from_slice(&chunk);
    }

    let mut start_idx = 0usize;
    if newline_count >= lines {
        let mut seen = 0usize;
        for (idx, &byte) in combined.iter().enumerate().rev() {
            if byte == b'\n' {
                seen += 1;
                if seen == lines {
                    start_idx = idx + 1;
                    break;
                }
            }
        }
    }

    let out = combined[start_idx..]
        .split(|&b| b == b'\n')
        .map(|raw_line| {
            let trimmed = raw_line.strip_suffix(b"\r").unwrap_or(raw_line);
            String::from_utf8_lossy(trimmed).into_owned()
        })
        .collect();
    Ok(out)
}

struct FollowedFile {
    file: File,
    offset: u64,
    #[cfg(unix)]
    identity: (u64, u64),
    pending_line: Vec<u8>,
}

#[cfg(unix)]
fn unix_file_identity(meta: &fs::Metadata) -> (u64, u64) {
    use std::os::unix::fs::MetadataExt;
    (meta.dev(), meta.ino())
}

fn write_log_line(out: &mut dyn Write, raw_line: &[u8]) -> Result<bool, String> {
    let trimmed = raw_line.strip_suffix(b"\r").unwrap_or(raw_line);
    let text = String::from_utf8_lossy(trimmed);
    match writeln!(out, "{text}") {
        Ok(()) => Ok(true),
        Err(err) if err.kind() == ErrorKind::BrokenPipe => Ok(false),
        Err(err) => Err(format!("failed writing followed log line: {err}")),
    }
}

fn flush_out(out: &mut dyn Write) -> Result<bool, String> {
    match out.flush() {
        Ok(()) => Ok(true),
        Err(err) if err.kind() == ErrorKind::BrokenPipe => Ok(false),
        Err(err) => Err(format!("failed flushing log output: {err}")),
    }
}

fn drain_followed_handle(state: &mut FollowedFile, out: &mut dyn Write) -> Result<bool, String> {
    let mut chunk = [0_u8; 8192];
    let mut wrote_any = false;

    loop {
        match state.file.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => {
                state.offset = state.offset.saturating_add(n as u64);
                state.pending_line.extend_from_slice(&chunk[..n]);

                while let Some(pos) = state.pending_line.iter().position(|&b| b == b'\n') {
                    let line: Vec<u8> = state.pending_line.drain(..=pos).collect();
                    let line_body = &line[..line.len().saturating_sub(1)];
                    if !write_log_line(out, line_body)? {
                        return Ok(false);
                    }
                    wrote_any = true;
                }

                if state.pending_line.len() >= MAX_PENDING_LINE_BYTES {
                    let chunk_line = std::mem::take(&mut state.pending_line);
                    if !write_log_line(out, &chunk_line)? {
                        return Ok(false);
                    }
                    wrote_any = true;
                }
            }
            Err(err) if err.kind() == ErrorKind::Interrupted => continue,
            Err(err) => return Err(format!("failed reading daemon log: {err}")),
        }
    }

    Ok(!(wrote_any && !flush_out(out)?))
}

fn flush_pending_partial_line(
    state: &mut FollowedFile,
    out: &mut dyn Write,
) -> Result<bool, String> {
    if state.pending_line.is_empty() {
        return Ok(true);
    }
    let remainder = std::mem::take(&mut state.pending_line);
    if !write_log_line(out, &remainder)? {
        return Ok(false);
    }
    flush_out(out)
}

enum FollowOpen {
    Opened(FollowedFile),
    NotFound,
    BrokenPipe,
}

fn open_followed_at(
    path: &Path,
    emit_initial_lines: Option<usize>,
    out: &mut dyn Write,
) -> Result<FollowOpen, String> {
    let Some(mut file) = try_open_readonly_nofollow(path)? else {
        return Ok(FollowOpen::NotFound);
    };
    let meta = file
        .metadata()
        .map_err(|err| format!("failed inspecting {}: {err}", path.display()))?;
    let len = meta.len();

    let offset = if let Some(initial_lines) = emit_initial_lines {
        if initial_lines > 0 {
            let lines = read_last_n_lines_within(&mut file, len, initial_lines)?;
            for line in lines {
                match writeln!(out, "{line}") {
                    Ok(()) => {}
                    Err(err) if err.kind() == ErrorKind::BrokenPipe => {
                        return Ok(FollowOpen::BrokenPipe);
                    }
                    Err(err) => return Err(format!("failed writing initial log tail: {err}")),
                }
            }
            if !flush_out(out)? {
                return Ok(FollowOpen::BrokenPipe);
            }
        }
        file.seek(SeekFrom::Start(len))
            .map_err(|err| format!("failed seeking {}: {err}", path.display()))?;
        len
    } else {
        file.seek(SeekFrom::Start(0))
            .map_err(|err| format!("failed seeking {}: {err}", path.display()))?;
        0
    };

    Ok(FollowOpen::Opened(FollowedFile {
        file,
        offset,
        #[cfg(unix)]
        identity: unix_file_identity(&meta),
        pending_line: Vec::new(),
    }))
}

#[cfg(unix)]
fn rotated_archive_path(log_path: &Path, index: usize) -> std::path::PathBuf {
    let mut os = log_path.as_os_str().to_os_string();
    os.push(format!(".{index}"));
    std::path::PathBuf::from(os)
}

#[cfg(unix)]
fn drain_missed_rotated_archives(
    log_path: &Path,
    prior_identity: (u64, u64),
    out: &mut dyn Write,
) -> Result<bool, String> {
    let mut matched_index = None;
    for idx in 1..=MAX_ROTATED_ARCHIVE_LOOKBACK {
        let archive = rotated_archive_path(log_path, idx);
        let Ok(meta) = fs::symlink_metadata(&archive) else {
            continue;
        };
        if !meta.file_type().is_symlink()
            && meta.is_file()
            && unix_file_identity(&meta) == prior_identity
        {
            matched_index = Some(idx);
            break;
        }
    }

    let Some(k) = matched_index else {
        return Ok(true);
    };
    for idx in (1..k).rev() {
        let archive = rotated_archive_path(log_path, idx);
        match open_followed_at(&archive, None, out)? {
            FollowOpen::Opened(mut archived_state) => {
                if !drain_followed_handle(&mut archived_state, out)?
                    || !flush_pending_partial_line(&mut archived_state, out)?
                {
                    return Ok(false);
                }
            }
            FollowOpen::NotFound => {}
            FollowOpen::BrokenPipe => return Ok(false),
        }
    }
    Ok(true)
}

pub(crate) fn follow_log_stream(
    path: &Path,
    initial_lines: usize,
    out: &mut dyn Write,
    cancel: AbortSignal,
) -> Result<(), String> {
    let mut followed = match open_followed_at(path, Some(initial_lines), out)? {
        FollowOpen::Opened(file) => Some(file),
        FollowOpen::NotFound => None,
        FollowOpen::BrokenPipe => return Ok(()),
    };

    loop {
        if cancel.is_aborted() {
            if let Some(ref mut state) = followed {
                let _ = drain_followed_handle(state, out)?;
                let _ = flush_pending_partial_line(state, out)?;
            }
            return Ok(());
        }

        let mut slept = Duration::ZERO;
        while slept < FOLLOW_POLL_INTERVAL && !cancel.is_aborted() {
            let step = FOLLOW_SLEEP_STEP.min(FOLLOW_POLL_INTERVAL - slept);
            std::thread::sleep(step);
            slept += step;
        }

        match fs::symlink_metadata(path) {
            Ok(path_meta) => {
                if path_meta.file_type().is_symlink() {
                    return Err(format!(
                        "refusing to follow {}: symbolic links are not allowed",
                        path.display()
                    ));
                }
                if !path_meta.is_file() {
                    return Err(format!(
                        "refusing to follow {}: expected a regular file",
                        path.display()
                    ));
                }

                if let Some(ref mut state) = followed {
                    if !drain_followed_handle(state, out)? {
                        return Ok(());
                    }

                    let rotated = {
                        #[cfg(unix)]
                        {
                            unix_file_identity(&path_meta) != state.identity
                        }
                        #[cfg(not(unix))]
                        {
                            false
                        }
                    };

                    if rotated {
                        if !drain_followed_handle(state, out)?
                            || !flush_pending_partial_line(state, out)?
                        {
                            return Ok(());
                        }
                        #[cfg(unix)]
                        if !drain_missed_rotated_archives(path, state.identity, out)? {
                            return Ok(());
                        }
                        followed = match open_followed_at(path, None, out)? {
                            FollowOpen::Opened(mut fresh) => {
                                if !drain_followed_handle(&mut fresh, out)? {
                                    return Ok(());
                                }
                                Some(fresh)
                            }
                            FollowOpen::NotFound => None,
                            FollowOpen::BrokenPipe => return Ok(()),
                        };
                    } else if path_meta.len() < state.offset {
                        if !flush_pending_partial_line(state, out)? {
                            return Ok(());
                        }
                        state
                            .file
                            .seek(SeekFrom::Start(0))
                            .map_err(|err| format!("failed seeking {}: {err}", path.display()))?;
                        state.offset = 0;
                        if !drain_followed_handle(state, out)? {
                            return Ok(());
                        }
                    }
                } else {
                    followed = match open_followed_at(path, None, out)? {
                        FollowOpen::Opened(mut fresh) => {
                            if !drain_followed_handle(&mut fresh, out)? {
                                return Ok(());
                            }
                            Some(fresh)
                        }
                        FollowOpen::NotFound => None,
                        FollowOpen::BrokenPipe => return Ok(()),
                    };
                }
            }
            Err(err) if err.kind() == ErrorKind::NotFound => {
                if let Some(ref mut state) = followed
                    && !drain_followed_handle(state, out)?
                {
                    return Ok(());
                }
            }
            Err(err) => return Err(format!("failed inspecting {}: {err}", path.display())),
        }
    }
}

#[cfg(test)]
pub(super) mod tests {
    use std::fs::{self, OpenOptions};
    use std::io::{self, Write};
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    use crate::{DaemonLogOptions, DaemonLogWriter, PrivateDaemonDir};
    use pi_channel_sdk::ChannelLogLevel;
    use pi_plugin::AbortHandle;

    use super::{follow_log_stream, read_last_n_lines};

    #[derive(Clone, Default)]
    pub(crate) struct SharedBufWriter {
        inner: Arc<Mutex<Vec<u8>>>,
    }

    impl SharedBufWriter {
        pub(crate) fn snapshot(&self) -> String {
            let guard = self
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            String::from_utf8_lossy(&guard).into_owned()
        }
    }

    impl Write for SharedBufWriter {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            let mut guard = self
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn tail_last_n_lines_handles_missing_empty_and_multibyte_utf8_logs() {
        let temp = tempfile::tempdir().unwrap();
        let missing = temp.path().join("missing.log");
        assert_eq!(
            read_last_n_lines(&missing, 100).unwrap(),
            Vec::<String>::new()
        );
        assert!(!missing.exists());

        let empty = temp.path().join("empty.log");
        fs::write(&empty, b"").unwrap();
        assert_eq!(read_last_n_lines(&empty, 10).unwrap(), Vec::<String>::new());

        let large = temp.path().join("multibyte.log");
        let mut raw = Vec::new();
        for idx in 0..1_200 {
            let line = format!("line-{idx:04} 守护进程日志 🚀 alpha-beta-gamma-padding\n");
            raw.extend_from_slice(line.as_bytes());
        }
        raw.extend_from_slice("倒数第二行 中文Boundary 🎯\r\n".as_bytes());
        raw.extend_from_slice(b"final-\xff\xfe-invalid-bytes");
        fs::write(&large, &raw).unwrap();

        assert_eq!(read_last_n_lines(&large, 0).unwrap(), Vec::<String>::new());
        let tail = read_last_n_lines(&large, 3).unwrap();
        assert_eq!(
            tail,
            vec![
                "line-1199 守护进程日志 🚀 alpha-beta-gamma-padding".to_owned(),
                "倒数第二行 中文Boundary 🎯".to_owned(),
                "final-\u{FFFD}\u{FFFD}-invalid-bytes".to_owned(),
            ]
        );
    }

    #[test]
    fn follow_log_stream_continues_seamlessly_across_rotation_and_truncation() {
        let temp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(temp.path()).unwrap();
        let agent_dir = root.join("agent");
        let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
        let log_writer = DaemonLogWriter::open(
            &daemon_dir,
            DaemonLogOptions::default()
                .with_max_bytes(128)
                .with_max_archives(3),
        )
        .unwrap();
        let log_path = daemon_dir.log_path();

        log_writer.write_entry(ChannelLogLevel::Info, "test", "seed-line-00");

        let shared_buf = SharedBufWriter::default();
        let mut writer_clone = shared_buf.clone();
        let (abort, cancel) = AbortHandle::new();
        let path_for_thread = log_path.clone();

        let follower = std::thread::spawn(move || {
            follow_log_stream(&path_for_thread, 1, &mut writer_clone, cancel)
        });

        let wait_until = |needle: &str| {
            let deadline = Instant::now() + Duration::from_secs(5);
            while Instant::now() < deadline {
                if shared_buf.snapshot().contains(needle) {
                    return;
                }
                std::thread::sleep(Duration::from_millis(20));
            }
            panic!(
                "timed out waiting for `{needle}` in followed output:\n{}",
                shared_buf.snapshot()
            );
        };

        wait_until("seed-line-00");

        for idx in 1..=6 {
            log_writer.write_entry(
                ChannelLogLevel::Info,
                "rotate.test",
                &format!("post-rotation-entry-{idx:02}-padding-0123456789abcdef"),
            );
            if idx != 2 {
                wait_until(&format!("post-rotation-entry-{idx:02}"));
            }
        }

        {
            let mut truncated = OpenOptions::new()
                .write(true)
                .truncate(true)
                .open(&log_path)
                .unwrap();
            truncated
                .write_all(b"after-truncate-ok\nbad-utf8-\xff\xfe-line\n")
                .unwrap();
            truncated.flush().unwrap();
        }
        wait_until("bad-utf8-\u{FFFD}\u{FFFD}-line");

        abort.abort();
        let res = follower.join().expect("follower thread must not panic");
        assert!(res.is_ok(), "follow_log_stream returned error: {res:?}");

        let output = shared_buf.snapshot();
        for idx in 1..=6 {
            let marker = format!("post-rotation-entry-{idx:02}");
            assert!(
                output.contains(&marker),
                "missing `{marker}` across rotation:\n{output}"
            );
        }
        assert!(output.contains("after-truncate-ok"));
        assert!(output.contains("bad-utf8-\u{FFFD}\u{FFFD}-line"));
    }
}
