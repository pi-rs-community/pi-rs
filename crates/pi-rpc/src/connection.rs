//! Unified async connection driver shared by JSON-RPC 2.0 and legacy `--mode rpc` v1 frames.

use std::future::{Future, poll_fn};
use std::sync::Arc;
use std::task::Poll;

use pi_session::Session;

use crate::ui::{RpcConnection, RpcInput, RpcUiBridge};

/// Runs a bounded-concurrency RPC connection loop over `connection`, polling each inbound
/// handler once synchronously on arrival (so fast queries enqueue responses before stdin EOF)
/// and spawning pending futures onto a supervised [`tokio::task::JoinSet`].
pub(crate) async fn run_connection_driver<H, Fut>(
    session: Session,
    mut connection: RpcConnection,
    shutdown: impl Future<Output = ()>,
    max_concurrent: usize,
    handler: H,
) -> Result<(), String>
where
    H: Fn(Session, Arc<RpcUiBridge>, RpcInput) -> Fut + Clone + Send + Sync + 'static,
    Fut: Future<Output = Result<(), String>> + Send + 'static,
{
    let output = connection.bridge.output.clone();
    connection.bridge.set_session_id(session.id());
    connection
        .bridge
        .bind_generation(&session.current_generation());
    let command_permits = Arc::new(tokio::sync::Semaphore::new(max_concurrent.max(1)));
    let mut commands = tokio::task::JoinSet::new();
    tokio::pin!(shutdown);
    let mut shutdown_requested = false;
    let result = async {
        loop {
            while let Some(result) = commands.try_join_next() {
                result.map_err(|error| error.to_string())??;
            }
            connection
                .bridge
                .bind_generation(&session.current_generation());
            let line = tokio::select! {
                biased;
                // Read commands already delivered before an idle shutdown request.
                line = connection.commands.recv() => match line {
                    Some(line) => line,
                    None => break,
                },
                () = output.closed() => return Err("RPC output closed".to_string()),
                result = commands.join_next(), if !commands.is_empty() => {
                    if let Some(result) = result {
                        result.map_err(|error| error.to_string())??;
                    }
                    continue;
                },
                () = &mut shutdown, if !shutdown_requested => {
                    shutdown_requested = true;
                    continue;
                },
                () = session.wait_for_idle(), if shutdown_requested && commands.is_empty() => break,
            };
            let input = line?;
            let permit = tokio::select! {
                biased;
                () = output.closed() => return Err("RPC output closed".to_string()),
                permit = Arc::clone(&command_permits).acquire_owned() => {
                    permit.map_err(|_| "RPC command semaphore closed".to_string())?
                }
            };
            let command_session = session.clone();
            let command_bridge = connection.bridge.clone();
            let handler = handler.clone();
            let mut command = Box::pin(async move {
                let _permit = permit;
                handler(command_session, command_bridge, input).await
            });
            match poll_fn(|cx| Poll::Ready(command.as_mut().poll(cx))).await {
                Poll::Ready(result) => result?,
                Poll::Pending => {
                    commands.spawn(command);
                }
            }
        }
        Ok::<(), String>(())
    }
    .await;

    connection.bridge.close_events();
    connection.bridge.cancel_pending();
    session.abort();
    session.abort_shell();
    commands.abort_all();
    while commands.join_next().await.is_some() {}
    let flushed = output.flush().await;
    result.and(flushed)
}
