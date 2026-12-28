//! Local shell ownership and cancellation, including inherited output pipes.

#[cfg(unix)]
use std::collections::HashSet;
#[cfg(windows)]
use std::process::Stdio;
#[cfg(unix)]
use std::sync::{LazyLock, Mutex};

#[cfg(unix)]
static ACTIVE_SHELL_PGIDS: LazyLock<Mutex<HashSet<u32>>> =
    LazyLock::new(|| Mutex::new(HashSet::new()));

#[cfg(unix)]
fn register_active_pgid(pid: u32) {
    ACTIVE_SHELL_PGIDS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(pid);
}

#[cfg(unix)]
fn unregister_active_pgid(pid: u32) {
    ACTIVE_SHELL_PGIDS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .remove(&pid);
}

#[cfg(unix)]
fn suspend_active_shell_groups_with(mut send_stop: impl FnMut(u32) -> bool) -> Vec<u32> {
    let pgids: Vec<u32> = ACTIVE_SHELL_PGIDS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .iter()
        .copied()
        .collect();
    let mut stopped = Vec::with_capacity(pgids.len());
    for pid in pgids {
        if send_stop(pid) {
            stopped.push(pid);
        }
    }
    stopped
}

/// Suspends all active `pi-shell` Unix process groups (started with `process_group(0)`)
/// and returns the PGIDs that were signalled so the caller can resume them with
/// [`resume_shell_groups`] on `SIGCONT`.
///
/// Only shells tracked by [`ProcessTree`] are touched; detached daemons, completed shells,
/// clipboard helpers, and MCP stdio servers are never affected.
#[cfg(unix)]
pub fn suspend_active_shell_groups() -> Vec<u32> {
    suspend_active_shell_groups_with(|pid| {
        signal_group_unix(pid, nix::sys::signal::Signal::SIGSTOP)
    })
}

/// Resumes Unix shell process groups previously stopped by [`suspend_active_shell_groups`].
#[cfg(unix)]
pub fn resume_shell_groups(pgids: &[u32]) {
    for &pid in pgids {
        let _ = signal_group_unix(pid, nix::sys::signal::Signal::SIGCONT);
    }
}

#[cfg(not(unix))]
pub fn suspend_active_shell_groups() -> Vec<u32> {
    Vec::new()
}

#[cfg(not(unix))]
pub fn resume_shell_groups(_pgids: &[u32]) {}

/// Guard only unfinished invocations. A completed shell may intentionally have
/// launched a daemon; like Pi, successful completion does not kill that daemon.
pub(super) struct ProcessTree(Option<u32>);

impl ProcessTree {
    pub(super) fn new(pid: Option<u32>) -> Self {
        #[cfg(unix)]
        if let Some(pid) = pid {
            register_active_pgid(pid);
        }
        Self(pid)
    }

    pub(super) fn request_terminate(&self) -> bool {
        let Some(pid) = self.0 else { return false };
        #[cfg(unix)]
        {
            request_terminate_unix(pid);
            true
        }
        #[cfg(not(unix))]
        {
            terminate(pid);
            false
        }
    }

    pub(super) fn terminate(&self) {
        let Some(pid) = self.0 else { return };
        terminate(pid);
    }

    pub(super) fn has_live_members(&self) -> bool {
        #[cfg(unix)]
        {
            let Some(pid) = self.0 else { return false };
            let Ok(pid) = i32::try_from(pid) else {
                return false;
            };
            matches!(
                nix::sys::signal::killpg(nix::unistd::Pid::from_raw(pid), None),
                Ok(()) | Err(nix::errno::Errno::EPERM)
            )
        }
        #[cfg(not(unix))]
        {
            false
        }
    }

    pub(super) fn release(&mut self) {
        #[cfg(unix)]
        if let Some(pid) = self.0 {
            unregister_active_pgid(pid);
        }
        self.0 = None;
    }
}

impl Drop for ProcessTree {
    fn drop(&mut self) {
        #[cfg(unix)]
        if let Some(pid) = self.0 {
            unregister_active_pgid(pid);
        }
        self.terminate();
    }
}

#[cfg(unix)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UnixSignalTarget {
    Group(i32),
    Process(i32),
}

#[cfg(unix)]
fn request_terminate_unix_with(
    pid: i32,
    stop_group_first: bool,
    mut send: impl FnMut(UnixSignalTarget, nix::sys::signal::Signal) -> Result<(), ()>,
) {
    use nix::sys::signal::Signal;

    // On macOS, `killpg` signals younger children before the group-leader shell,
    // which can wake `/bin/bash` from `wait4()` before `SIGTERM` reaches `/bin/bash`
    // (causing it to emit `Terminated: 15` and advance `cmd1; cmd2` to `cmd2`).
    // Freezing the group first queues `SIGTERM` onto every member simultaneously
    // before `SIGCONT` resumes them to run `SIGTERM` traps or exit cleanly.
    let stopped = stop_group_first && send(UnixSignalTarget::Group(pid), Signal::SIGSTOP).is_ok();
    if send(UnixSignalTarget::Group(pid), Signal::SIGTERM).is_err() {
        let _ = send(UnixSignalTarget::Process(pid), Signal::SIGTERM);
    }
    if stopped && send(UnixSignalTarget::Group(pid), Signal::SIGCONT).is_err() {
        let _ = send(UnixSignalTarget::Process(pid), Signal::SIGCONT);
    }
}

#[cfg(unix)]
fn request_terminate_unix(pid: u32) {
    use nix::sys::signal::{kill, killpg};
    use nix::unistd::Pid;

    let Ok(pid) = i32::try_from(pid) else { return };
    request_terminate_unix_with(pid, cfg!(target_os = "macos"), |target, signal| {
        let result = match target {
            UnixSignalTarget::Group(pid) => killpg(Pid::from_raw(pid), signal),
            UnixSignalTarget::Process(pid) => kill(Pid::from_raw(pid), signal),
        };
        result.map_err(|_| ())
    });
}

#[cfg(unix)]
fn terminate_unix_with(
    pid: i32,
    stop_group_first: bool,
    mut send: impl FnMut(UnixSignalTarget, nix::sys::signal::Signal) -> Result<(), ()>,
) {
    use nix::sys::signal::Signal;

    // macOS can wake a waiting shell between signals to group members. Stop
    // the group first so cancellation cannot advance `command; next_command`.
    if stop_group_first {
        let _ = send(UnixSignalTarget::Group(pid), Signal::SIGSTOP);
    }
    if send(UnixSignalTarget::Group(pid), Signal::SIGKILL).is_err() {
        let _ = send(UnixSignalTarget::Process(pid), Signal::SIGKILL);
    }
}

#[cfg(unix)]
fn signal_group_unix_with(
    pid: i32,
    signal: nix::sys::signal::Signal,
    mut send: impl FnMut(UnixSignalTarget, nix::sys::signal::Signal) -> Result<(), ()>,
) -> bool {
    send(UnixSignalTarget::Group(pid), signal).is_ok()
        || send(UnixSignalTarget::Process(pid), signal).is_ok()
}

#[cfg(unix)]
fn signal_group_unix(pid: u32, signal: nix::sys::signal::Signal) -> bool {
    use nix::sys::signal::{kill, killpg};
    use nix::unistd::Pid;

    let Ok(pid) = i32::try_from(pid) else {
        return false;
    };
    signal_group_unix_with(pid, signal, |target, sig| {
        let result = match target {
            UnixSignalTarget::Group(pid) => killpg(Pid::from_raw(pid), sig),
            UnixSignalTarget::Process(pid) => kill(Pid::from_raw(pid), sig),
        };
        result.map_err(|_| ())
    })
}

#[cfg(unix)]
fn terminate(pid: u32) {
    use nix::sys::signal::{kill, killpg};
    use nix::unistd::Pid;

    let Ok(pid) = i32::try_from(pid) else { return };
    terminate_unix_with(pid, cfg!(target_os = "macos"), |target, signal| {
        let result = match target {
            UnixSignalTarget::Group(pid) => killpg(Pid::from_raw(pid), signal),
            UnixSignalTarget::Process(pid) => kill(Pid::from_raw(pid), signal),
        };
        result.map_err(|_| ())
    });
}

#[cfg(windows)]
fn terminate(pid: u32) {
    use std::os::windows::process::CommandExt;

    let root = std::env::var_os("SystemRoot").unwrap_or_else(|| "C:\\Windows".into());
    // Wait for taskkill to finish. If this guard is being dropped during
    // shutdown, returning first lets the OS job close the shell before
    // taskkill can discover its descendants.
    let _ = std::process::Command::new(std::path::Path::new(&root).join("System32/taskkill.exe"))
        .args(["/F", "/T", "/PID", &pid.to_string()])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .creation_flags(0x08000000)
        .status();
}

#[cfg(not(any(unix, windows)))]
fn terminate(_pid: u32) {}

/// The I/O tasks must not outlive a cancelled/dropped shell future.
pub(super) struct PipeReaders {
    pub(super) readers: [tokio::task::JoinHandle<std::io::Result<()>>; 2],
    pub(super) stdin: Option<tokio::task::JoinHandle<std::io::Result<()>>>,
}

impl Drop for PipeReaders {
    fn drop(&mut self) {
        for reader in &self.readers {
            reader.abort();
        }
        if let Some(stdin) = &self.stdin {
            stdin.abort();
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use nix::sys::signal::Signal;

    #[test]
    fn macos_graceful_terminate_stops_queues_sigterm_and_resumes_the_group() {
        let mut calls = Vec::new();
        request_terminate_unix_with(1234, true, |target, signal| {
            calls.push((target, signal));
            Ok(())
        });
        assert_eq!(
            calls,
            [
                (UnixSignalTarget::Group(1234), Signal::SIGSTOP),
                (UnixSignalTarget::Group(1234), Signal::SIGTERM),
                (UnixSignalTarget::Group(1234), Signal::SIGCONT),
            ]
        );
    }

    #[test]
    fn linux_graceful_terminate_sends_sigterm_without_a_stop() {
        let mut calls = Vec::new();
        request_terminate_unix_with(1234, false, |target, signal| {
            calls.push((target, signal));
            Ok(())
        });
        assert_eq!(calls, [(UnixSignalTarget::Group(1234), Signal::SIGTERM)]);
    }

    #[test]
    fn macos_stops_the_group_before_killing_it() {
        let mut calls = Vec::new();
        terminate_unix_with(1234, true, |target, signal| {
            calls.push((target, signal));
            Ok(())
        });
        assert_eq!(
            calls,
            [
                (UnixSignalTarget::Group(1234), Signal::SIGSTOP),
                (UnixSignalTarget::Group(1234), Signal::SIGKILL),
            ]
        );
    }

    #[test]
    fn macos_still_kills_the_group_when_stopping_fails() {
        let mut calls = Vec::new();
        terminate_unix_with(1234, true, |target, signal| {
            calls.push((target, signal));
            if signal == Signal::SIGSTOP {
                Err(())
            } else {
                Ok(())
            }
        });
        assert_eq!(
            calls,
            [
                (UnixSignalTarget::Group(1234), Signal::SIGSTOP),
                (UnixSignalTarget::Group(1234), Signal::SIGKILL),
            ]
        );
    }

    #[test]
    fn failed_group_kill_falls_back_to_the_shell() {
        let mut calls = Vec::new();
        terminate_unix_with(1234, true, |target, signal| {
            calls.push((target, signal));
            if target == UnixSignalTarget::Group(1234) && signal == Signal::SIGKILL {
                Err(())
            } else {
                Ok(())
            }
        });
        assert_eq!(
            calls,
            [
                (UnixSignalTarget::Group(1234), Signal::SIGSTOP),
                (UnixSignalTarget::Group(1234), Signal::SIGKILL),
                (UnixSignalTarget::Process(1234), Signal::SIGKILL),
            ]
        );
    }

    #[test]
    fn failures_of_every_signal_are_tolerated() {
        let mut calls = Vec::new();
        terminate_unix_with(1234, true, |target, signal| {
            calls.push((target, signal));
            Err(())
        });
        assert_eq!(calls.len(), 3);
    }

    #[test]
    fn linux_kills_the_group_without_a_stop() {
        let mut calls = Vec::new();
        terminate_unix_with(1234, false, |target, signal| {
            calls.push((target, signal));
            Ok(())
        });
        assert_eq!(calls, [(UnixSignalTarget::Group(1234), Signal::SIGKILL)]);
    }

    #[test]
    fn suspend_and_resume_group_signals_fall_back_to_process_when_group_fails() {
        let mut calls = Vec::new();
        assert!(signal_group_unix_with(
            4321,
            Signal::SIGSTOP,
            |target, signal| {
                calls.push((target, signal));
                if target == UnixSignalTarget::Group(4321) {
                    Err(())
                } else {
                    Ok(())
                }
            }
        ));
        assert!(signal_group_unix_with(
            4321,
            Signal::SIGCONT,
            |target, signal| {
                calls.push((target, signal));
                Ok(())
            }
        ));
        assert_eq!(
            calls,
            [
                (UnixSignalTarget::Group(4321), Signal::SIGSTOP),
                (UnixSignalTarget::Process(4321), Signal::SIGSTOP),
                (UnixSignalTarget::Group(4321), Signal::SIGCONT),
            ]
        );
    }

    #[test]
    fn process_tree_tracks_active_pgid_and_unregisters_on_release() {
        use std::os::unix::process::CommandExt;

        let mut child = std::process::Command::new("/bin/sh")
            .args(["-c", "sleep 30"])
            .process_group(0)
            .spawn()
            .expect("spawn child in own process group");
        let pid = child.id();
        let mut tree = ProcessTree::new(Some(pid));

        // Scope real SIGSTOP/SIGCONT to this test's child so parallel shell tests in
        // the same process are never frozen by global ACTIVE_SHELL_PGIDS traversal.
        let stopped = suspend_active_shell_groups_with(|target| {
            target == pid && signal_group_unix(target, Signal::SIGSTOP)
        });
        resume_shell_groups(&stopped);
        assert_eq!(
            stopped,
            vec![pid],
            "expected active shell PGID {pid} to be suspended"
        );

        // Releasing unregisters the PGID so later suspend calls ignore it.
        tree.release();
        let after_release = suspend_active_shell_groups_with(|target| target == pid);
        assert!(
            after_release.is_empty(),
            "released PGID {pid} must not be suspended again: {after_release:?}"
        );

        let _ = child.kill();
        let _ = child.wait();
    }
}
