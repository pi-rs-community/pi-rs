use std::collections::VecDeque;
use std::sync::{Mutex, RwLock};

use pi_core::Message;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum QueueMode {
    All,
    #[default]
    OneAtATime,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueueDestination {
    Steering,
    FollowUp,
    /// System/plugin notifications delivered at the steering (tool/turn) boundary.
    /// Always coalesced all-at-once and isolated from user queue clears/edits.
    SystemSteering,
    /// System/plugin notifications delivered at the follow-up (post-run) boundary.
    /// Always coalesced all-at-once and isolated from user queue clears/edits.
    SystemFollowUp,
}

#[derive(Debug, Default)]
pub struct PendingMessageQueue {
    mode: RwLock<QueueMode>,
    messages: Mutex<VecDeque<(Option<String>, Message)>>,
}

impl PendingMessageQueue {
    pub fn new(mode: QueueMode) -> Self {
        Self {
            mode: RwLock::new(mode),
            messages: Mutex::new(VecDeque::new()),
        }
    }

    pub fn set_mode(&self, mode: QueueMode) {
        *self
            .mode
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = mode;
    }

    pub fn mode(&self) -> QueueMode {
        *self
            .mode
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub fn enqueue(&self, message: Message) {
        self.enqueue_with_id(None, message);
    }

    pub(crate) fn enqueue_with_id(&self, id: Option<String>, message: Message) {
        self.messages
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push_back((id, message));
    }

    /// Returns whether the queue's current entries match the expected identity sequence.
    pub(crate) fn matches_identities(&self, expected: &[String]) -> bool {
        let messages = self
            .messages
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        messages.len() == expected.len()
            && messages
                .iter()
                .zip(expected)
                .all(|((id, _), expected)| id.as_ref() == Some(expected))
    }

    /// Replaces the entire queue with a new sequence of identified messages.
    pub(crate) fn replace_all_identified(&self, replacement: Vec<(String, Message)>) {
        let mut messages = self
            .messages
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *messages = replacement
            .into_iter()
            .map(|(id, message)| (Some(id), message))
            .collect();
    }

    pub fn drain(&self) -> Vec<Message> {
        let mut messages = self
            .messages
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match self.mode() {
            QueueMode::All => messages.drain(..).map(|(_, message)| message).collect(),
            QueueMode::OneAtATime => messages
                .pop_front()
                .map(|(_, message)| message)
                .into_iter()
                .collect(),
        }
    }

    pub(crate) fn identities(&self) -> Vec<String> {
        self.messages
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .filter_map(|(id, _)| id.clone())
            .collect()
    }

    pub fn peek(&self) -> Vec<Message> {
        self.messages
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .map(|(_, message)| message.clone())
            .collect()
    }

    pub fn clear(&self) {
        self.messages
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
    }

    pub fn has_items(&self) -> bool {
        !self
            .messages
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pi_core::UserMessage;

    fn user(text: &str, timestamp_ms: i64) -> Message {
        Message::user(UserMessage::text(text, timestamp_ms))
    }

    #[test]
    fn one_at_a_time_is_fifo_and_reports_pending_state() {
        let queue = PendingMessageQueue::new(QueueMode::OneAtATime);
        queue.enqueue(user("one", 1));
        queue.enqueue(user("two", 2));

        assert!(queue.has_items());
        assert_eq!(queue.drain(), vec![user("one", 1)]);
        assert!(queue.has_items());
        assert_eq!(queue.drain(), vec![user("two", 2)]);
        assert!(!queue.has_items());
        assert!(queue.drain().is_empty());
    }

    #[test]
    fn all_mode_drains_the_complete_queue_in_source_order() {
        let queue = PendingMessageQueue::new(QueueMode::All);
        queue.enqueue(user("one", 1));
        queue.enqueue(user("two", 2));

        assert_eq!(queue.drain(), vec![user("one", 1), user("two", 2)]);
        assert!(!queue.has_items());
    }

    #[test]
    fn mode_changes_preserve_items_and_clear_discards_them() {
        let queue = PendingMessageQueue::new(QueueMode::OneAtATime);
        queue.enqueue(user("one", 1));
        queue.enqueue(user("two", 2));
        queue.set_mode(QueueMode::All);

        assert_eq!(queue.mode(), QueueMode::All);
        assert_eq!(queue.drain(), vec![user("one", 1), user("two", 2)]);
        queue.enqueue(user("three", 3));
        queue.clear();
        assert!(!queue.has_items());
    }

    #[test]
    fn identity_checks_detect_drained_items_and_preserve_order_on_replace() {
        let queue = PendingMessageQueue::default();
        queue.enqueue_with_id(Some("first".into()), user("identical", 1));
        queue.enqueue_with_id(Some("second".into()), user("identical", 1));
        let ids = vec!["first".into(), "second".into()];
        assert!(queue.matches_identities(&ids));
        queue.drain();
        assert!(!queue.matches_identities(&ids));
        assert!(queue.matches_identities(&["second".into()]));
        queue.replace_all_identified(vec![("third".into(), user("replaced", 2))]);
        assert!(queue.matches_identities(&["third".into()]));
        assert_eq!(queue.peek(), vec![user("replaced", 2)]);
    }
}
