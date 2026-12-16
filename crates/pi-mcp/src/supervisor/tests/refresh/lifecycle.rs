use super::cases::initialized;
use super::*;

#[tokio::test]
async fn aborting_refresh_cancels_only_that_request_and_transport_remains_usable() {
    let fixture = ChangingFixture::new().await;
    let supervisor = McpSupervisor::new();
    let inventory = initialized(&fixture, &supervisor).await;
    let task = tokio::spawn({
        let connection = inventory.connection.clone();
        async move { connection.refresh_tools(Duration::from_secs(30)).await }
    });
    fixture.listed(2).await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    tokio::time::timeout(Duration::from_secs(3), async {
        while fixture.state.cancelled_lists.load(Ordering::Acquire) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("server did not observe request cancellation");
    // The next list uses the same transport after control cleanup; no initialization replay.
    fixture.state.gate.add_permits(1);
    let tools = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            match inventory
                .connection
                .refresh_tools(Duration::from_secs(3))
                .await
            {
                Ok(tools) => break tools,
                Err(error) => assert!(
                    error.to_string().contains("cancellation incomplete"),
                    "{error}"
                ),
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(tools, inventory.tools);
    assert_eq!(fixture.state.initializes.load(Ordering::Acquire), 1);
    assert!(!inventory.connection.is_closed());
    supervisor.close().await.unwrap();
}

#[tokio::test]
async fn reconnect_fences_old_notifications_and_both_epoch_and_connection_completion() {
    let fixture = ChangingFixture::new().await;
    let supervisor = McpSupervisor::new();
    let original = initialized(&fixture, &supervisor).await;
    let source = generation(supervisor.clone());
    source.downgrade().publish();
    let old_slot = supervisor.inner.state.lock().unwrap().entries["server"].clone();
    let old_epoch = old_slot.state.lock().unwrap().epoch;
    fixture.notify().await;
    fixture.listed(2).await;
    *fixture.state.tools.lock().unwrap() = vec![tool("after_reconnect", "number")];
    *fixture.state.instructions.lock().unwrap() = "new instructions".into();
    supervisor.reconnect("server").unwrap();
    closed(&original.connection).await;
    fixture.listed(3).await;
    // Release both retired server work and current discovery; the old response must be ignored.
    fixture.state.gate.add_permits(2);
    let replacement = ready(&supervisor, "server").await;
    assert_eq!(
        replacement.connection.metadata().instructions(),
        Some("new instructions")
    );
    assert_eq!(fixture.state.initializes.load(Ordering::Acquire), 2);
    let new_slot = supervisor.inner.state.lock().unwrap().entries["server"].clone();
    let epoch = new_slot.state.lock().unwrap().epoch;
    let baseline = supervisor.revision();
    assert!(!old_slot.complete_refresh(
        old_epoch,
        &original.connection,
        99,
        Ok(vec![remote_tool("stale", "string")])
    ));
    assert!(!new_slot.complete_refresh(
        epoch,
        &original.connection,
        99,
        Ok(vec![remote_tool("wrong_connection", "string")])
    ));
    assert!(!new_slot.complete_refresh(
        epoch + 1,
        &replacement.connection,
        99,
        Ok(vec![remote_tool("wrong_epoch", "string")])
    ));
    assert_eq!(supervisor.revision(), baseline);
    assert_eq!(
        ready(&supervisor, "server").await.tools[0].name,
        "after_reconnect"
    );
    supervisor.close().await.unwrap();
}

#[tokio::test]
async fn historical_refresh_can_conservatively_dirty_candidate_but_drain_stops_old_worker() {
    let old_fixture = ChangingFixture::new().await;
    let new_fixture = ChangingFixture::new().await;
    let supervisor = McpSupervisor::new();
    let old_inventory = initialized(&old_fixture, &supervisor).await;
    let old_source = generation(supervisor.clone());
    old_source.downgrade().publish();
    let old_slot = Arc::downgrade(&supervisor.inner.state.lock().unwrap().entries["server"]);
    let new_inventory = initialized(&new_fixture, &supervisor).await;
    let candidate = generation(supervisor.clone());
    *old_fixture.state.tools.lock().unwrap() = vec![tool("historical_update", "number")];
    old_fixture.notify().await;
    old_fixture.listed(2).await;
    old_fixture.state.gate.add_permits(1);
    tokio::time::timeout(Duration::from_secs(3), async {
        while !old_slot
            .upgrade()
            .is_some_and(|slot| slot.state.lock().unwrap().refresh_seen == 1)
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(
        candidate.changed(),
        "global revision conservatively includes published historical changes"
    );
    candidate.downgrade().publish();
    drop(old_source);
    closed(&old_inventory.connection).await;
    assert!(
        old_slot.upgrade().is_none(),
        "retained raw inventory cannot pin the old refresh worker"
    );
    let next_idle = generation(supervisor.clone());
    next_idle.downgrade().publish();
    drop(candidate);
    assert!(!next_idle.changed());
    assert!(!new_inventory.connection.is_closed());
    assert_eq!(old_fixture.state.lists.load(Ordering::Acquire), 2);
    assert_eq!(new_fixture.state.lists.load(Ordering::Acquire), 1);
    supervisor.close().await.unwrap();
}
