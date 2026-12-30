//! Cross-platform advisory file locking backed by standard-library `std::fs::File::lock`.

use std::fs::{File, TryLockError};
use std::io;

/// Acquires a blocking exclusive advisory lock on `file`.
pub fn lock_exclusive(file: &File) -> io::Result<()> {
    file.lock()
}

/// Acquires a blocking shared advisory lock on `file`.
pub fn lock_shared(file: &File) -> io::Result<()> {
    file.lock_shared()
}

/// Attempts a non-blocking exclusive advisory lock on `file`.
///
/// Returns `Ok(true)` when acquired immediately, `Ok(false)` when contended
/// (`std::fs::TryLockError::WouldBlock`), and `Err(err)` on underlying OS errors.
pub fn try_lock_exclusive(file: &File) -> io::Result<bool> {
    match file.try_lock() {
        Ok(()) => Ok(true),
        Err(TryLockError::WouldBlock) => Ok(false),
        Err(TryLockError::Error(err)) => Err(err),
    }
}

/// Attempts a non-blocking shared advisory lock on `file`.
///
/// Returns `Ok(true)` when acquired immediately, `Ok(false)` when contended
/// (`std::fs::TryLockError::WouldBlock`), and `Err(err)` on underlying OS errors.
pub fn try_lock_shared(file: &File) -> io::Result<bool> {
    match file.try_lock_shared() {
        Ok(()) => Ok(true),
        Err(TryLockError::WouldBlock) => Ok(false),
        Err(TryLockError::Error(err)) => Err(err),
    }
}

/// Releases an advisory lock held on `file`.
pub fn unlock(file: &File) -> io::Result<()> {
    file.unlock()
}

#[cfg(test)]
mod tests {
    use std::fs::OpenOptions;

    use super::*;

    #[test]
    fn exclusive_and_shared_locks_contend_and_release_across_independent_file_handles() {
        let dir = std::env::temp_dir().join(format!(
            "pi-core-fs-lock-{}-{}",
            std::process::id(),
            crate::time::unix_timestamp_ms_u64()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let lock_path = dir.join("contended.lock");
        let open = || {
            OpenOptions::new()
                .create(true)
                .truncate(false)
                .read(true)
                .write(true)
                .open(&lock_path)
                .unwrap()
        };

        let a = open();
        let b = open();

        assert!(try_lock_exclusive(&a).unwrap());
        assert!(
            !try_lock_exclusive(&b).unwrap(),
            "second handle must observe contention while handle A holds exclusive lock"
        );
        assert!(
            !try_lock_shared(&b).unwrap(),
            "shared lock must also contend against exclusive lock"
        );

        unlock(&a).unwrap();
        assert!(
            try_lock_exclusive(&b).unwrap(),
            "second handle must acquire exclusive lock once handle A unlocks"
        );
        unlock(&b).unwrap();

        // Shared locks coexist across handles while blocking exclusive locks.
        lock_shared(&a).unwrap();
        assert!(try_lock_shared(&b).unwrap());
        let c = open();
        assert!(!try_lock_exclusive(&c).unwrap());
        unlock(&a).unwrap();
        unlock(&b).unwrap();
        assert!(try_lock_exclusive(&c).unwrap());
        unlock(&c).unwrap();
        drop((a, b, c));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
