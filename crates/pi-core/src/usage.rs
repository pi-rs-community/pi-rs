use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Usage {
    pub input: u64,
    pub output: u64,
    pub cache_read: u64,
    pub cache_write: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cache_write_1h: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reasoning: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image_output: Option<u64>,
    pub total_tokens: u64,
    #[serde(default)]
    pub cost: UsageCost,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UsageCost {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total_from_provider: Option<bool>,
    pub input: f64,
    pub output: f64,
    pub cache_read: f64,
    pub cache_write: f64,
    pub total: f64,
}

impl Usage {
    /// Accumulates `rhs` token counts and costs into `self` using saturating integer addition.
    pub fn saturating_add_assign(&mut self, rhs: &Self) {
        self.input = self.input.saturating_add(rhs.input);
        self.output = self.output.saturating_add(rhs.output);
        self.cache_read = self.cache_read.saturating_add(rhs.cache_read);
        self.cache_write = self.cache_write.saturating_add(rhs.cache_write);
        if let Some(value) = rhs.cache_write_1h {
            self.cache_write_1h = Some(self.cache_write_1h.unwrap_or(0).saturating_add(value));
        }
        if let Some(value) = rhs.reasoning {
            self.reasoning = Some(self.reasoning.unwrap_or(0).saturating_add(value));
        }
        if let Some(value) = rhs.image_output {
            self.image_output = Some(self.image_output.unwrap_or(0).saturating_add(value));
        }
        self.total_tokens = self.total_tokens.saturating_add(rhs.total_tokens);
        self.cost.total_from_provider = None;
        self.cost.input += rhs.cost.input;
        self.cost.output += rhs.cost.output;
        self.cost.cache_read += rhs.cost.cache_read;
        self.cost.cache_write += rhs.cost.cache_write;
        self.cost.total += rhs.cost.total;
    }
}

#[cfg(test)]
mod tests {
    use super::{Usage, UsageCost};

    #[test]
    fn saturating_add_assign_accumulates_all_optional_buckets_and_costs() {
        let mut total = Usage {
            input: u64::MAX - 2,
            output: 10,
            cache_read: 3,
            cache_write: 4,
            cache_write_1h: None,
            reasoning: Some(7),
            image_output: None,
            total_tokens: 24,
            cost: UsageCost {
                total_from_provider: Some(true),
                input: 0.1,
                output: 0.2,
                cache_read: 0.01,
                cache_write: 0.02,
                total: 0.33,
            },
        };
        let rhs = Usage {
            input: 10,
            output: 5,
            cache_read: 1,
            cache_write: 2,
            cache_write_1h: Some(9),
            reasoning: Some(8),
            image_output: Some(3),
            total_tokens: 38,
            cost: UsageCost {
                total_from_provider: Some(true),
                input: 0.4,
                output: 0.5,
                cache_read: 0.03,
                cache_write: 0.04,
                total: 0.97,
            },
        };

        total.saturating_add_assign(&rhs);
        assert_eq!(total.input, u64::MAX);
        assert_eq!(total.output, 15);
        assert_eq!(total.cache_read, 4);
        assert_eq!(total.cache_write, 6);
        assert_eq!(total.cache_write_1h, Some(9));
        assert_eq!(total.reasoning, Some(15));
        assert_eq!(total.image_output, Some(3));
        assert_eq!(total.total_tokens, 62);
        assert_eq!(total.cost.total_from_provider, None);
        assert!((total.cost.total - 1.30).abs() < 1e-9);
    }
}
