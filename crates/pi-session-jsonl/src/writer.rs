use std::fs::{File, Metadata, OpenOptions, Permissions};
use std::io::{self, Write};
use std::path::Path;
use std::time::SystemTime;

/// One shared journal writer. Reading a store does not acquire write access.
pub(crate) struct JournalWriter {
    file: Option<File>,
    identity: same_file::Handle,
    stamp: FileStamp,
    pending_tail_repair: PendingTailRepair,
    needs_sync: bool,
    retired: bool,
    #[cfg(test)]
    pub(crate) append_opens: usize,
    #[cfg(test)]
    pub(crate) sync_count: usize,
    #[cfg(test)]
    pub(crate) fail_sync: bool,
}

#[derive(PartialEq, Eq)]
struct FileStamp {
    len: u64,
    modified: Option<SystemTime>,
    permissions: Permissions,
    #[cfg(unix)]
    identity: (u64, u64),
    #[cfg(unix)]
    owner: (u32, u32),
}

// ctime is deliberately excluded: moving the same journal away and back
// changes ctime even when its identity, contents and access mode are unchanged.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PendingTailRepair {
    None,
    AppendNewline,
    TruncateTo(u64),
}

impl FileStamp {
    fn read(metadata: &Metadata) -> Self {
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt;

        Self {
            len: metadata.len(),
            modified: metadata.modified().ok(),
            permissions: metadata.permissions(),
            #[cfg(unix)]
            identity: (metadata.dev(), metadata.ino()),
            #[cfg(unix)]
            owner: (metadata.uid(), metadata.gid()),
        }
    }
}

impl JournalWriter {
    pub(crate) fn unopened(path: &Path) -> io::Result<Self> {
        Self::unopened_with_tail_repair(path, PendingTailRepair::None)
    }

    pub(crate) fn unopened_with_tail_repair(
        path: &Path,
        pending_tail_repair: PendingTailRepair,
    ) -> io::Result<Self> {
        let identity = same_file::Handle::from_path(path)?;
        #[cfg(unix)]
        let metadata = identity.as_file().metadata()?;
        #[cfg(not(unix))]
        let metadata = std::fs::metadata(path)?;
        Ok(Self::new(None, identity, &metadata, pending_tail_repair))
    }

    /// The supplied file must have been opened in append mode.
    pub(crate) fn created(file: File) -> io::Result<Self> {
        let identity = same_file::Handle::from_file(file.try_clone()?)?;
        let metadata = file.metadata()?;
        Ok(Self::new(
            Some(file),
            identity,
            &metadata,
            PendingTailRepair::None,
        ))
    }

    /// Constructs the writer from the create-only staging handle after proving
    /// it is the same filesystem object retained by publication ownership.
    pub(crate) fn created_with_identity_and_tail_repair(
        file: File,
        expected: &same_file::Handle,
        pending_tail_repair: PendingTailRepair,
    ) -> io::Result<Self> {
        let identity = same_file::Handle::from_file(file.try_clone()?)?;
        if identity != *expected {
            return Err(changed_file());
        }
        let metadata = file.metadata()?;
        Ok(Self::new(
            Some(file),
            identity,
            &metadata,
            pending_tail_repair,
        ))
    }

    fn new(
        file: Option<File>,
        identity: same_file::Handle,
        metadata: &Metadata,
        pending_tail_repair: PendingTailRepair,
    ) -> Self {
        Self {
            file,
            identity,
            stamp: FileStamp::read(metadata),
            pending_tail_repair,
            needs_sync: false,
            retired: false,
            #[cfg(test)]
            append_opens: 0,
            #[cfg(test)]
            sync_count: 0,
            #[cfg(test)]
            fail_sync: false,
        }
    }

    pub(crate) fn retire(&mut self) {
        self.file = None;
        self.retired = true;
    }

    pub(crate) fn validate_staged_identity(
        &self,
        path: &Path,
        expected: &same_file::Handle,
    ) -> io::Result<()> {
        if self.retired
            || self.identity != *expected
            || !path_matches_stamp(&self.identity, path, &self.stamp)?
            || self.file.as_ref().is_some_and(|file| {
                !file_matches_stamp(&self.identity, file, &self.stamp).unwrap_or(false)
            })
        {
            return Err(changed_file());
        }
        Ok(())
    }

    pub(crate) fn append(&mut self, path: &Path, encoded: &[u8], sync: bool) -> io::Result<()> {
        if self.retired {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "session journal writer is permanently closed",
            ));
        }
        let result = self.append_checked(path, encoded, sync);
        if result.is_err() {
            // A failed write/sync may have left a prefix on disk. Never retry
            // that batch internally or keep using an unchecked descriptor.
            self.file = None;
        }
        result
    }

    pub(crate) fn sync(&mut self, path: &Path) -> io::Result<()> {
        if self.retired {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "session journal writer is permanently closed",
            ));
        }
        if !self.needs_sync {
            return Ok(());
        }
        let result = self.sync_checked(path);
        if result.is_err() {
            self.file = None;
        }
        result
    }

    fn sync_checked(&mut self, path: &Path) -> io::Result<()> {
        if !path_matches_stamp(&self.identity, path, &self.stamp)? {
            return Err(changed_file());
        }
        #[cfg(not(unix))]
        {
            self.file = None;
        }
        if self.file.is_none() {
            let file = OpenOptions::new().append(true).open(path)?;
            if !file_matches_stamp(&self.identity, &file, &self.stamp)? {
                return Err(changed_file());
            }
            self.file = Some(file);
        }
        let file = self.file.as_mut().expect("journal writer was opened");
        #[cfg(test)]
        if std::mem::take(&mut self.fail_sync) {
            return Err(io::Error::other("injected journal sync failure"));
        }
        file.sync_data()?;
        #[cfg(test)]
        {
            self.sync_count += 1;
        }
        let next = FileStamp::read(&file.metadata()?);
        if next != self.stamp || !path_matches_stamp(&self.identity, path, &next)? {
            return Err(changed_file());
        }
        self.needs_sync = false;
        Ok(())
    }

    fn append_checked(&mut self, path: &Path, encoded: &[u8], sync: bool) -> io::Result<()> {
        if !path_matches_stamp(&self.identity, path, &self.stamp)? {
            return Err(changed_file());
        }

        if let PendingTailRepair::TruncateTo(valid_len) = self.pending_tail_repair {
            // An append-only Windows handle need not carry FILE_WRITE_DATA and
            // can reject SetEndOfFile. Repair through a separately verified
            // truncate-capable handle before acquiring append access.
            self.file = None;
            let repair_file = OpenOptions::new().write(true).open(path)?;
            if !file_matches_stamp(&self.identity, &repair_file, &self.stamp)? {
                return Err(changed_file());
            }
            repair_file.set_len(valid_len)?;
            repair_file.sync_data()?;
            #[cfg(test)]
            {
                self.sync_count += 1;
            }
            let repaired = FileStamp::read(&repair_file.metadata()?);
            if !path_matches_stamp(&self.identity, path, &repaired)? {
                return Err(changed_file());
            }
            self.stamp = repaired;
            self.pending_tail_repair = PendingTailRepair::None;
        }

        #[cfg(not(unix))]
        {
            self.file = None;
        }
        if self.file.is_none() {
            let file = OpenOptions::new().append(true).open(path)?;
            #[cfg(test)]
            {
                self.append_opens += 1;
            }
            if !file_matches_stamp(&self.identity, &file, &self.stamp)? {
                return Err(changed_file());
            }
            self.file = Some(file);
        }

        let file = self.file.as_mut().expect("journal writer was opened");
        match self.pending_tail_repair {
            PendingTailRepair::None => {}
            PendingTailRepair::AppendNewline => file.write_all(b"\n")?,
            PendingTailRepair::TruncateTo(_) => {
                unreachable!("torn-tail repair completed before append access")
            }
        }
        if self.pending_tail_repair != PendingTailRepair::None {
            self.pending_tail_repair = PendingTailRepair::None;
            let repaired = FileStamp::read(&file.metadata()?);
            if !path_matches_stamp(&self.identity, path, &repaired)? {
                return Err(changed_file());
            }
            self.stamp = repaired;
            file.sync_data()?;
            #[cfg(test)]
            {
                self.sync_count += 1;
            }
        }
        enum AppendFault {
            WriteOrSync(io::Error),
            ExternalChange(io::Error),
        }

        let pre_append_len = self.stamp.len;
        let write_result = (|| -> std::result::Result<(), AppendFault> {
            let file = self.file.as_mut().expect("journal writer was opened");
            file.write_all(encoded).map_err(AppendFault::WriteOrSync)?;
            if sync {
                #[cfg(test)]
                if std::mem::take(&mut self.fail_sync) {
                    return Err(AppendFault::WriteOrSync(io::Error::other(
                        "injected journal sync failure",
                    )));
                }
                file.sync_data().map_err(AppendFault::WriteOrSync)?;
                #[cfg(test)]
                {
                    self.sync_count += 1;
                }
                self.needs_sync = false;
            } else {
                self.needs_sync = true;
            }
            let next = FileStamp::read(&file.metadata().map_err(AppendFault::WriteOrSync)?);
            if next.len != pre_append_len.saturating_add(encoded.len() as u64)
                || !path_matches_stamp(&self.identity, path, &next)
                    .map_err(AppendFault::WriteOrSync)?
            {
                return Err(AppendFault::ExternalChange(changed_file()));
            }
            self.stamp = next;
            Ok(())
        })();

        match write_result {
            Ok(()) => Ok(()),
            Err(AppendFault::WriteOrSync(err)) => {
                self.rollback_failed_append(path, pre_append_len);
                Err(err)
            }
            Err(AppendFault::ExternalChange(err)) => {
                // External concurrent writers modified the journal: drop our open handle and
                // leave both the file contents and `self.stamp` intact so callers must reopen.
                self.file = None;
                Err(err)
            }
        }
    }

    fn rollback_failed_append(&mut self, path: &Path, pre_append_len: u64) {
        self.file = None;
        let Ok(current_identity) = same_file::Handle::from_path(path) else {
            return;
        };
        if current_identity != self.identity {
            return;
        }
        let Ok(repair_file) = OpenOptions::new().write(true).open(path) else {
            return;
        };
        let Ok(cloned) = repair_file.try_clone() else {
            return;
        };
        if !same_file::Handle::from_file(cloned).is_ok_and(|handle| handle == self.identity) {
            return;
        }
        if let Ok(meta) = repair_file.metadata()
            && meta.len() > pre_append_len
            && repair_file.set_len(pre_append_len).is_ok()
        {
            let _ = repair_file.sync_data();
        }
        if let Ok(meta) = repair_file.metadata()
            && meta.len() == pre_append_len
        {
            self.stamp = FileStamp::read(&meta);
        }
    }

    #[cfg(test)]
    pub(crate) fn has_handle(&self) -> bool {
        self.file.is_some()
    }

    #[cfg(test)]
    pub(crate) fn needs_sync(&self) -> bool {
        self.needs_sync
    }
}

fn path_matches_stamp(
    identity: &same_file::Handle,
    path: &Path,
    expected_stamp: &FileStamp,
) -> io::Result<bool> {
    if FileStamp::read(&std::fs::metadata(path)?) != *expected_stamp {
        return Ok(false);
    }
    #[cfg(unix)]
    {
        // On Unix, `FileStamp` already verifies `(dev, ino)` from the same
        // `stat` call, avoiding an extra `open`/`fstat`/`close` via `same_file`.
        let _ = identity;
        Ok(true)
    }
    #[cfg(not(unix))]
    {
        path_has_expected_identity(identity, path)
    }
}

fn file_matches_stamp(
    identity: &same_file::Handle,
    file: &File,
    expected_stamp: &FileStamp,
) -> io::Result<bool> {
    if FileStamp::read(&file.metadata()?) != *expected_stamp {
        return Ok(false);
    }
    #[cfg(unix)]
    {
        let _ = identity;
        Ok(true)
    }
    #[cfg(not(unix))]
    {
        file_has_expected_identity(identity, file)
    }
}

#[cfg(not(unix))]
fn file_has_expected_identity(expected: &same_file::Handle, file: &File) -> io::Result<bool> {
    Ok(same_file::Handle::from_file(file.try_clone()?)? == *expected)
}

#[cfg(not(unix))]
fn path_has_expected_identity(expected: &same_file::Handle, path: &Path) -> io::Result<bool> {
    Ok(same_file::Handle::from_path(path)? == *expected)
}

fn changed_file() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "session journal changed outside this store; reopen it before appending",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn journal_writer_recovers_after_injected_sync_error() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("recover.jsonl");
        {
            let mut seed = OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&path)
                .unwrap();
            seed.write_all(b"{\"kind\":\"header\"}\n").unwrap();
            seed.sync_data().unwrap();
        }
        let file = OpenOptions::new().append(true).open(&path).unwrap();
        let mut writer = JournalWriter::created(file).unwrap();

        writer.fail_sync = true;
        let err = writer
            .append(&path, b"{\"seq\":1,\"failed\":true}\n", true)
            .expect_err("injected sync error must fail the append");
        assert!(err.to_string().contains("injected journal sync failure"));
        assert!(!writer.has_handle());

        writer
            .append(&path, b"{\"seq\":1,\"recovered\":true}\n", true)
            .expect("subsequent append must recover instead of wedging on stale stamp");
        let on_disk = std::fs::read_to_string(&path).unwrap();
        assert_eq!(
            on_disk,
            "{\"kind\":\"header\"}\n{\"seq\":1,\"recovered\":true}\n"
        );
    }

    #[test]
    fn concurrent_external_append_returns_changed_file_without_truncating_external_bytes() {
        use std::sync::Barrier;
        use std::sync::atomic::{AtomicBool, Ordering};

        let dir = tempfile::tempdir().unwrap();
        let mut saw_mid_append_race = false;

        for round in 0..64 {
            let path = dir.path().join(format!("concurrent-{round}.jsonl"));
            {
                let mut seed = OpenOptions::new()
                    .create_new(true)
                    .write(true)
                    .open(&path)
                    .unwrap();
                seed.write_all(b"{\"kind\":\"header\"}\n").unwrap();
                seed.sync_data().unwrap();
            }
            let file = OpenOptions::new().append(true).open(&path).unwrap();
            let mut writer = JournalWriter::created(file).unwrap();
            let barrier = Barrier::new(2);
            let done = AtomicBool::new(false);

            let external_line = format!("{{\"seq\":1,\"external\":{round}}}\n");
            let local_line = format!("{{\"seq\":1,\"local\":{round}}}\n");

            std::thread::scope(|scope| {
                let path_ref = &path;
                let barrier_ref = &barrier;
                let done_ref = &done;
                let ext_bytes = external_line.as_bytes();
                scope.spawn(move || {
                    let mut external = OpenOptions::new().append(true).open(path_ref).unwrap();
                    barrier_ref.wait();
                    if !done_ref.load(Ordering::Acquire) {
                        external.write_all(ext_bytes).unwrap();
                    }
                });

                barrier.wait();
                let res = writer.append(&path, local_line.as_bytes(), true);
                done.store(true, Ordering::Release);

                if let Err(err) = res {
                    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
                    let on_disk = std::fs::read_to_string(&path).unwrap();
                    if on_disk.contains(&local_line) || !on_disk.contains(&external_line) {
                        saw_mid_append_race = true;
                    }
                    assert!(
                        on_disk.contains(&external_line),
                        "JournalWriter truncated externally committed bytes on changed_file() in round {round}: {on_disk:?}"
                    );
                }
            });
            if saw_mid_append_race {
                break;
            }
        }
        assert!(
            saw_mid_append_race,
            "expected at least one round to hit post-precheck concurrent external append"
        );
    }
}
