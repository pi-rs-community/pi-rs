use std::hint::black_box;

use pi_bench::{BenchConfig, BenchResult, BenchmarkReport, fixture_hash, measure, parameter_map};
use pi_core::{Message, UserMessage};
use pi_session::{AgentMessage, SessionEntry, SessionHeader, SessionStore};

fn main() -> BenchResult<()> {
    let config = BenchConfig::from_env(5, 50)?;
    let executor = tokio::runtime::Runtime::new()?;
    let mut report = BenchmarkReport::new("session_commit");

    for initial_entries in [64, 1_024, 4_096, 16_384] {
        let mut fixture = EphemeralCommitFixture::create(&executor, initial_entries, 128)?;
        let parameters = parameter_map(&[
            ("initial_entries", initial_entries.to_string()),
            ("payload_bytes", fixture.payload_bytes.to_string()),
            ("persistence", "ephemeral".to_string()),
        ]);
        report.push(measure(
            format!("append_after_{initial_entries}_entries"),
            config,
            fixture_hash(format!(
                "session-commit:v1:{initial_entries}:{}",
                fixture.payload_bytes
            )),
            parameters,
            || fixture.append(),
        )?);
        fixture.verify(config.warmup_iterations + config.sample_iterations)?;
        report.push(measure(
            format!("owned_snapshot_after_{initial_entries}_entries"),
            config,
            fixture_hash(format!(
                "session-snapshot:v1:{initial_entries}:{}",
                fixture.payload_bytes
            )),
            parameter_map(&[
                ("initial_entries", initial_entries.to_string()),
                ("payload_bytes", fixture.payload_bytes.to_string()),
                ("persistence", "ephemeral".to_string()),
            ]),
            || fixture.snapshot(),
        )?);
        report.push(measure(
            format!("shared_snapshot_after_{initial_entries}_entries"),
            config,
            fixture_hash(format!(
                "session-shared-snapshot:v1:{initial_entries}:{}",
                fixture.payload_bytes
            )),
            parameter_map(&[
                ("initial_entries", initial_entries.to_string()),
                ("payload_bytes", fixture.payload_bytes.to_string()),
                ("snapshot", "shared-warm".to_string()),
            ]),
            || fixture.shared_snapshot(),
        )?);
        let mut refresh_fixture = EphemeralCommitFixture::create(&executor, initial_entries, 128)?;
        report.push(measure(
            format!("refresh_shared_snapshot_after_{initial_entries}_entries"),
            config,
            fixture_hash(format!(
                "session-refresh-shared-snapshot:v1:{initial_entries}:{}",
                refresh_fixture.payload_bytes
            )),
            parameter_map(&[
                ("initial_entries", initial_entries.to_string()),
                ("payload_bytes", refresh_fixture.payload_bytes.to_string()),
                ("snapshot", "shared-after-mutation".to_string()),
            ]),
            || refresh_fixture.append_and_shared_snapshot(),
        )?);
    }

    report.finish()
}

struct EphemeralCommitFixture<'a> {
    executor: &'a tokio::runtime::Runtime,
    store: SessionStore,
    initial_entries: usize,
    appended_entries: usize,
    payload: String,
    payload_bytes: usize,
}

impl<'a> EphemeralCommitFixture<'a> {
    fn create(
        executor: &'a tokio::runtime::Runtime,
        initial_entries: usize,
        payload_bytes: usize,
    ) -> BenchResult<Self> {
        let store = SessionStore::ephemeral(
            SessionHeader::new("bench-commit"),
            executor.handle().clone(),
        )?;
        let payload = "x".repeat(payload_bytes);
        executor.block_on(store.append_batch((0..initial_entries).map(|index| {
            session_entry(Message::user(UserMessage::text(
                format!("seed-{index}:{payload}"),
                i64::try_from(index).unwrap_or(i64::MAX),
            )))
        })))?;
        Ok(Self {
            executor,
            store,
            initial_entries,
            appended_entries: 0,
            payload,
            payload_bytes,
        })
    }

    fn append(&mut self) -> Result<(), String> {
        let index = self.appended_entries;
        let id = self
            .executor
            .block_on(self.store.append_message(Message::user(UserMessage::text(
                format!("append-{index}:{}", self.payload),
                i64::try_from(self.initial_entries + index).unwrap_or(i64::MAX),
            ))))
            .map_err(|error| error.to_string())?;
        self.appended_entries += 1;
        black_box(id);
        Ok(())
    }

    fn verify(&self, expected_appends: usize) -> Result<(), String> {
        if self.appended_entries != expected_appends {
            return Err(format!(
                "appended {} entries, expected {expected_appends}",
                self.appended_entries
            ));
        }
        let expected_messages = u64::try_from(self.initial_entries + expected_appends)
            .map_err(|error| error.to_string())?;
        let actual_messages = self.store.stats().message_count;
        if actual_messages != expected_messages {
            return Err(format!(
                "session contains {actual_messages} messages, expected {expected_messages}"
            ));
        }
        Ok(())
    }

    fn snapshot(&self) -> Result<(), String> {
        black_box(self.store.load().map_err(|error| error.to_string())?);
        Ok(())
    }

    fn shared_snapshot(&self) -> Result<(), String> {
        black_box(
            self.store
                .shared_document()
                .map_err(|error| error.to_string())?,
        );
        Ok(())
    }

    fn append_and_shared_snapshot(&mut self) -> Result<(), String> {
        self.append()?;
        self.shared_snapshot()
    }
}

fn session_entry(message: Message) -> SessionEntry {
    SessionEntry::message(
        AgentMessage::from_message(message).expect("benchmark standard message must be valid"),
    )
}
