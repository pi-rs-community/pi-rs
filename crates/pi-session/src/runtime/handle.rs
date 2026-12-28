//! Read-only, observation-only handle to one immutable session generation.

use std::sync::{Arc, Weak};

use super::Generation;
use crate::{
    CursorDeliveryMode, SessionCatalog, SessionError, SessionEventCursor, SessionHistory,
    SessionLocation,
};

/// Read-only, observation-only handle to one immutable session generation.
///
/// Pre-activation bindings (before `session_start`) and read-only observers hold
/// this handle instead of the internal `Generation`, so mutation, execution,
/// abort, and shutdown remain routed exclusively through [`crate::Session`].
#[derive(Clone)]
pub struct GenerationHandle(Arc<Generation>);

/// Non-owning counterpart of [`GenerationHandle`].
#[derive(Clone)]
pub struct WeakGenerationHandle(Weak<Generation>);

impl std::fmt::Debug for GenerationHandle {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("GenerationHandle")
            .field("id", &self.id())
            .field("closed", &self.is_closed())
            .finish()
    }
}

impl std::fmt::Debug for WeakGenerationHandle {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("WeakGenerationHandle")
            .field("alive", &(self.0.strong_count() > 0))
            .finish()
    }
}

impl GenerationHandle {
    pub(crate) fn new(generation: Arc<Generation>) -> Self {
        Self(generation)
    }

    pub fn id(&self) -> &str {
        self.0.store().id()
    }

    pub fn location(&self) -> SessionLocation {
        self.0.store().location()
    }

    pub fn history(&self) -> SessionHistory {
        self.0.history()
    }

    pub fn catalog(&self) -> SessionCatalog {
        self.0.catalog()
    }

    pub fn desired_active_tools(&self) -> Result<Vec<String>, SessionError> {
        self.0.desired_active_tools()
    }

    pub fn is_closed(&self) -> bool {
        self.0.is_closed()
    }

    pub fn subscribe(&self, mode: CursorDeliveryMode) -> SessionEventCursor {
        self.0.subscribe_cursor(mode)
    }

    pub fn downgrade(&self) -> WeakGenerationHandle {
        WeakGenerationHandle(Arc::downgrade(&self.0))
    }

    pub fn ptr_eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl WeakGenerationHandle {
    pub(crate) fn from_weak(weak: Weak<Generation>) -> Self {
        Self(weak)
    }

    pub fn upgrade(&self) -> Option<GenerationHandle> {
        self.0.upgrade().map(GenerationHandle)
    }

    pub fn ptr_eq(&self, other: &Self) -> bool {
        Weak::ptr_eq(&self.0, &other.0)
    }
}
