//! Interactive composer prompt history navigation.

use crate::transcript::TranscriptItem;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct InputHistory {
    pub entries: Vec<String>,
    cursor: Option<usize>,
    draft: String,
}

impl InputHistory {
    pub fn from_transcript(transcript: &[TranscriptItem]) -> Self {
        let mut history = Self::default();
        for item in transcript {
            if let TranscriptItem::User(input) = item {
                history.record(input);
            }
        }
        history
    }

    pub fn record(&mut self, input: &str) {
        let input = input.trim();
        if input.is_empty() {
            return;
        }
        if self.entries.last().is_none_or(|previous| previous != input) {
            self.entries.push(input.to_string());
        }
        self.reset_navigation();
    }

    pub fn older(&mut self, current: &str) -> Option<String> {
        if self.entries.is_empty() {
            return None;
        }
        let index = match self.cursor {
            Some(index) => index.saturating_sub(1),
            None => {
                self.draft = current.to_string();
                self.entries.len() - 1
            }
        };
        self.cursor = Some(index);
        Some(self.entries[index].clone())
    }

    pub fn newer(&mut self) -> Option<String> {
        let index = self.cursor?;
        if index + 1 < self.entries.len() {
            let next = index + 1;
            self.cursor = Some(next);
            Some(self.entries[next].clone())
        } else {
            self.cursor = None;
            Some(std::mem::take(&mut self.draft))
        }
    }

    pub fn reset_navigation(&mut self) {
        self.cursor = None;
        self.draft.clear();
    }

    pub fn is_browsing(&self) -> bool {
        self.cursor.is_some()
    }
}
