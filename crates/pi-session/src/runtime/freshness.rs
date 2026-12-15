//! External-input staleness probe for one immutable session generation.

use super::Generation;
use crate::SessionError;

impl Generation {
    pub(crate) fn generation_is_stale(&self) -> Result<bool, SessionError> {
        self.generation_freshness
            .as_ref()
            .map_or(Ok(false), |check| check.is_stale())
    }
}
