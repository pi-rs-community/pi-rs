//! Per-invocation consecutive consolidation failure budget.

use std::sync::Mutex;

use crate::hermes::core_memory::MemoryResult;

/// Three consecutive consolidation failures may retry; the fourth stops retrying.
#[derive(Default)]
pub(crate) struct ConsolidationBudget(Mutex<u32>);

impl ConsolidationBudget {
    pub(crate) fn observe(&self, result: MemoryResult) -> MemoryResult {
        let mut failures = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if result.success {
            *failures = 0;
        } else if result.consolidation_failure {
            *failures = failures.saturating_add(1);
            if *failures > 3 {
                return MemoryResult {
                    success: false,
                    done: Some(true),
                    error: Some(format!(
                        "Memory consolidation failed {failures} times this turn. Stop retrying memory calls — leave memory unchanged for now and continue with your reply to the user. The fact can be saved in a later turn."
                    )),
                    ..MemoryResult::default()
                };
            }
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn failure() -> MemoryResult {
        MemoryResult::consolidation_error("No matching entry")
    }

    #[test]
    fn successful_write_resets_consecutive_failures_but_validation_does_not() {
        let budget = ConsolidationBudget::default();
        for _ in 0..3 {
            assert_eq!(budget.observe(failure()).done, None);
        }
        let invalid = budget.observe(MemoryResult {
            error: Some("Invalid content".into()),
            ..MemoryResult::default()
        });
        assert_eq!(invalid.done, None);
        assert_eq!(budget.observe(failure()).done, Some(true));
        let success = budget.observe(MemoryResult {
            success: true,
            ..MemoryResult::default()
        });
        assert!(success.success);
        assert_eq!(budget.observe(failure()).done, None);
    }
}
