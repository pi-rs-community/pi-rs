use std::borrow::{Borrow, Cow};
use std::fmt::{Display, Formatter};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize};

/// Converts common string types into `Arc<str>`, preserving zero-copy sharing for `Arc<str>`.
pub trait IntoIdStr {
    fn into_arc_str(self) -> Arc<str>;
}

impl IntoIdStr for Arc<str> {
    fn into_arc_str(self) -> Arc<str> {
        self
    }
}

impl IntoIdStr for &Arc<str> {
    fn into_arc_str(self) -> Arc<str> {
        Arc::clone(self)
    }
}

impl IntoIdStr for &str {
    fn into_arc_str(self) -> Arc<str> {
        Arc::from(self)
    }
}

impl IntoIdStr for String {
    fn into_arc_str(self) -> Arc<str> {
        Arc::from(self)
    }
}

impl IntoIdStr for &String {
    fn into_arc_str(self) -> Arc<str> {
        Arc::from(self.as_str())
    }
}

impl IntoIdStr for Box<str> {
    fn into_arc_str(self) -> Arc<str> {
        Arc::from(self)
    }
}

impl IntoIdStr for Cow<'_, str> {
    fn into_arc_str(self) -> Arc<str> {
        Arc::from(self)
    }
}

macro_rules! string_id {
    ($name:ident) => {
        #[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(Arc<str>);

        impl $name {
            pub fn new(value: impl IntoIdStr) -> Self {
                Self(value.into_arc_str())
            }

            pub fn as_str(&self) -> &str {
                &self.0
            }

            pub fn as_arc_str(&self) -> &Arc<str> {
                &self.0
            }
        }

        impl Display for $name {
            fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
                formatter.write_str(&self.0)
            }
        }

        impl AsRef<str> for $name {
            fn as_ref(&self) -> &str {
                &self.0
            }
        }

        impl Borrow<str> for $name {
            fn borrow(&self) -> &str {
                &self.0
            }
        }

        impl From<&str> for $name {
            fn from(value: &str) -> Self {
                Self::new(value)
            }
        }

        impl From<String> for $name {
            fn from(value: String) -> Self {
                Self::new(value)
            }
        }

        impl From<&String> for $name {
            fn from(value: &String) -> Self {
                Self::new(value)
            }
        }

        impl From<Arc<str>> for $name {
            fn from(value: Arc<str>) -> Self {
                Self(value)
            }
        }

        impl From<Box<str>> for $name {
            fn from(value: Box<str>) -> Self {
                Self::new(value)
            }
        }

        impl From<Cow<'_, str>> for $name {
            fn from(value: Cow<'_, str>) -> Self {
                Self::new(value)
            }
        }
    };
}

string_id!(PluginId);
string_id!(ProviderId);
string_id!(ModelId);
string_id!(ToolCallId);
string_id!(RunId);

impl RunId {
    pub fn next() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        Self::new(format!("run-{}", NEXT.fetch_add(1, Ordering::Relaxed)))
    }
}
