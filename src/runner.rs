//! Runs harness loops across replicas.
//!
//! [`SessionRunner::kick`] is the single entry point for "this session may
//! have work to do" (new session, new message, human answer, sweeper). It
//! starts a loop only if this replica can take the session's **lease** in
//! the store; otherwise the replica that holds it will pick the new input up
//! from the inbox. Per loop, a heartbeat renews the lease; losing it cancels
//! the loop.
//!
//! The **sweeper** periodically resumes sessions whose lease is free or
//! expired but which still have work (non-terminal, or undelivered inbox):
//! sessions left behind by a crashed or SIGTERMed replica continue on a
//! surviving one.
//!
//! [`SessionRunner::shutdown`] is the graceful-shutdown half: loops observe
//! the (cancelled) shutdown token, stop at the next step boundary, and their
//! leases are released so other replicas can resume them immediately.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::engine::{LoopContext, LoopExit, run_harness_loop};
use crate::store::DbError;

/// Result of [`SessionRunner::kick`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KickOutcome {
    /// A loop was started on this replica.
    Started,
    /// A loop for the session already runs here; it will see new input.
    AlreadyRunningHere,
    /// Another replica holds the lease; it will see new input.
    RunningElsewhere,
    /// This replica is shutting down; another one will resume the session.
    ShuttingDown,
}

impl KickOutcome {
    /// API-facing description of how queued input will be delivered.
    pub fn delivery(&self) -> &'static str {
        match self {
            KickOutcome::Started => "started",
            _ => "queued",
        }
    }
}

struct Slot {
    generation: u64,
    handle: Option<JoinHandle<()>>,
    /// Set when a kick arrives while the loop runs: re-check the inbox once
    /// the loop thinks it is done (closes the "message arrived just after
    /// the last inbox check" race on this replica; the sweeper covers it
    /// across replicas).
    rekick: bool,
}

#[derive(Default)]
struct Slots {
    map: HashMap<String, Slot>,
    next_generation: u64,
}

#[derive(Clone)]
pub struct SessionRunner {
    ctx: LoopContext,
    shutdown: CancellationToken,
    lease_ttl: Duration,
    slots: Arc<Mutex<Slots>>,
}

impl SessionRunner {
    pub fn new(ctx: LoopContext, shutdown: CancellationToken, lease_ttl: Duration) -> Self {
        Self {
            ctx,
            shutdown,
            lease_ttl,
            slots: Arc::new(Mutex::new(Slots::default())),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Slots> {
        self.slots.lock().unwrap_or_else(|p| p.into_inner())
    }

    pub fn owner(&self) -> &str {
        &self.ctx.owner
    }

    pub fn is_running_here(&self, session_id: &str) -> bool {
        self.lock().map.contains_key(session_id)
    }

    pub fn running_count(&self) -> usize {
        self.lock().map.len()
    }

    /// Make sure someone runs `session_id`'s loop. See [`KickOutcome`].
    pub async fn kick(&self, session_id: &str) -> Result<KickOutcome, DbError> {
        if self.shutdown.is_cancelled() {
            return Ok(KickOutcome::ShuttingDown);
        }

        // Reserve the local slot synchronously, before any await.
        let generation = {
            let mut slots = self.lock();
            if let Some(slot) = slots.map.get_mut(session_id) {
                slot.rekick = true;
                return Ok(KickOutcome::AlreadyRunningHere);
            }
            slots.next_generation += 1;
            let generation = slots.next_generation;
            slots.map.insert(
                session_id.to_string(),
                Slot {
                    generation,
                    handle: None,
                    rekick: false,
                },
            );
            generation
        };

        match self.acquire_and_load(session_id).await {
            Ok(Some(session)) => {
                let runner = self.clone();
                let id = session_id.to_string();
                let handle = tokio::spawn(async move {
                    runner.drive(id, generation, session).await;
                });
                let mut slots = self.lock();
                match slots.map.get_mut(session_id) {
                    // Still our reservation: remember the handle for shutdown.
                    Some(slot) if slot.generation == generation => slot.handle = Some(handle),
                    // The loop already finished and cleaned up.
                    _ => {}
                }
                Ok(KickOutcome::Started)
            }
            Ok(None) => {
                self.remove_slot(session_id, generation);
                Ok(KickOutcome::RunningElsewhere)
            }
            Err(e) => {
                self.remove_slot(session_id, generation);
                Err(e)
            }
        }
    }

    async fn acquire_and_load(
        &self,
        session_id: &str,
    ) -> Result<Option<crate::state::Session>, DbError> {
        let store = &self.ctx.store;
        if !store.try_acquire_lease(session_id, &self.ctx.owner).await? {
            return Ok(None);
        }
        // Always start from the persisted state: only the outstanding work
        // is redone.
        match store.load_session(session_id).await {
            Ok(session) => Ok(Some(session)),
            Err(e) => {
                let _ = store.release_lease(session_id, &self.ctx.owner).await;
                Err(e)
            }
        }
    }

    fn remove_slot(&self, session_id: &str, generation: u64) {
        let mut slots = self.lock();
        if slots
            .map
            .get(session_id)
            .is_some_and(|s| s.generation == generation)
        {
            slots.map.remove(session_id);
        }
    }

    /// Body of a loop task: run, release, and re-run if input arrived in the
    /// meantime. Holds the slot for its whole lifetime.
    async fn drive(self, id: String, generation: u64, mut session: crate::state::Session) {
        let store = self.ctx.store.clone();
        let owner = self.ctx.owner.clone();
        loop {
            let cancel = self.shutdown.child_token();
            let heartbeat = self.spawn_heartbeat(&id, cancel.clone());
            let exit = run_harness_loop(session, &self.ctx, &cancel).await;
            heartbeat.abort();
            if let Err(e) = store.release_lease(&id, &owner).await {
                eprintln!("runner: releasing lease on `{id}` failed: {e}");
            }

            let rekick = {
                let mut slots = self.lock();
                match slots.map.get_mut(&id) {
                    Some(slot) if slot.generation == generation && slot.rekick => {
                        slot.rekick = false;
                        true
                    }
                    _ => false,
                }
            };
            if !rekick || exit != LoopExit::Finished || self.shutdown.is_cancelled() {
                break;
            }
            match self.acquire_and_load(&id).await {
                Ok(Some(next)) => session = next,
                // Another replica took it (it will drain the inbox), or the
                // store failed (the sweeper will retry).
                Ok(None) => break,
                Err(e) => {
                    eprintln!("runner: re-running `{id}` failed: {e}");
                    break;
                }
            }
        }
        self.remove_slot(&id, generation);
    }

    fn spawn_heartbeat(&self, id: &str, cancel: CancellationToken) -> JoinHandle<()> {
        let store = self.ctx.store.clone();
        let owner = self.ctx.owner.clone();
        let id = id.to_string();
        let every = (self.lease_ttl / 3).max(Duration::from_millis(100));
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    _ = tokio::time::sleep(every) => {}
                }
                match store.renew_lease(&id, &owner).await {
                    Ok(true) => {}
                    Ok(false) => {
                        eprintln!("runner: lease on `{id}` lost; cancelling its loop");
                        cancel.cancel();
                        break;
                    }
                    // Transient DB trouble: keep trying until the lease
                    // actually expires; saves will fail loudly if it does.
                    Err(e) => eprintln!("runner: renewing lease on `{id}` failed: {e}"),
                }
            }
        })
    }

    /// One sweep: resume up to `limit` orphaned sessions. Returns how many
    /// loops were started here.
    pub async fn sweep(&self, limit: i64) -> Result<usize, DbError> {
        let mut started = 0;
        for id in self.ctx.store.list_resumable_sessions(limit).await? {
            if self.shutdown.is_cancelled() {
                break;
            }
            match self.kick(&id).await {
                Ok(KickOutcome::Started) => {
                    println!("runner: resumed session `{id}`");
                    started += 1;
                }
                Ok(_) => {}
                Err(e) => eprintln!("runner: resuming `{id}` failed: {e}"),
            }
        }
        Ok(started)
    }

    /// Sweep now and then every `interval` until shutdown.
    pub fn spawn_sweeper(&self, interval: Duration, batch: i64) -> JoinHandle<()> {
        let runner = self.clone();
        tokio::spawn(async move {
            loop {
                if let Err(e) = runner.sweep(batch).await {
                    eprintln!("runner: sweep failed: {e}");
                }
                tokio::select! {
                    _ = runner.shutdown.cancelled() => break,
                    _ = tokio::time::sleep(interval) => {}
                }
            }
        })
    }

    /// Graceful-shutdown half. Call after the shutdown token is cancelled:
    /// waits up to `grace` for loops to reach a step boundary, aborts the
    /// rest, and releases every lease this replica still holds.
    pub async fn shutdown(&self, grace: Duration) {
        let deadline = tokio::time::Instant::now() + grace;
        let handles: Vec<(String, JoinHandle<()>)> = {
            let mut slots = self.lock();
            slots
                .map
                .iter_mut()
                .filter_map(|(id, slot)| slot.handle.take().map(|h| (id.clone(), h)))
                .collect()
        };
        for (id, mut handle) in handles {
            if tokio::time::timeout_at(deadline, &mut handle)
                .await
                .is_err()
            {
                eprintln!(
                    "shutdown: loop for `{id}` did not stop within the grace period; aborting"
                );
                handle.abort();
            }
        }
        match self.ctx.store.release_all_leases(&self.ctx.owner).await {
            Ok(0) => {}
            Ok(n) => println!("shutdown: released {n} remaining lease(s)"),
            Err(e) => eprintln!("shutdown: releasing leases failed: {e}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent::{AgentClient, AgentError, AgentTurn, MockAgent};
    use crate::chat::ChatMessage;
    use crate::events::EventBus;
    use crate::state::{HarnessState, Session};
    use crate::store::{MemoryStore, SessionMeta, SessionStore};
    use crate::tools::ToolRegistry;
    use async_trait::async_trait;

    fn runner(
        store: Arc<MemoryStore>,
        agent: Arc<dyn AgentClient>,
        owner: &str,
        shutdown: CancellationToken,
    ) -> SessionRunner {
        let ctx = LoopContext {
            store: store.clone(),
            agent,
            tools: ToolRegistry::new(),
            events: EventBus::new(store),
            answer_validator: None,
            owner: owner.to_string(),
        };
        SessionRunner::new(ctx, shutdown, Duration::from_secs(60))
    }

    async fn wait_until<F: Fn() -> bool>(f: F) {
        for _ in 0..200 {
            if f() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("condition not reached");
    }

    async fn new_store(ids: &[&str]) -> Arc<MemoryStore> {
        let store = Arc::new(MemoryStore::default());
        for id in ids {
            store
                .create_session(&Session::new(*id), &SessionMeta::default())
                .await
                .unwrap();
        }
        store
    }

    #[tokio::test]
    async fn kick_runs_once_and_releases_the_lease() {
        let store = new_store(&["s1"]).await;
        let r = runner(
            store.clone(),
            Arc::new(MockAgent::new(vec![])),
            "pod-a",
            CancellationToken::new(),
        );
        assert_eq!(r.kick("s1").await.unwrap(), KickOutcome::Started);
        wait_until(|| r.running_count() == 0).await;
        let s = store.load_session("s1").await.unwrap();
        assert_eq!(s.current_state, HarnessState::Completed);
        assert_eq!(store.lease_owner("s1"), None);
        assert!(matches!(r.kick("missing").await, Err(DbError::NotFound(_))));
        assert_eq!(r.running_count(), 0);
    }

    #[tokio::test]
    async fn only_one_replica_runs_a_session() {
        let store = new_store(&["s1"]).await;
        assert!(store.try_acquire_lease("s1", "pod-b").await.unwrap());
        let r = runner(
            store.clone(),
            Arc::new(MockAgent::new(vec![])),
            "pod-a",
            CancellationToken::new(),
        );
        assert_eq!(r.kick("s1").await.unwrap(), KickOutcome::RunningElsewhere);
        assert_eq!(r.running_count(), 0);
        // The sweeper leaves leased sessions alone, picks up free ones.
        assert_eq!(r.sweep(10).await.unwrap(), 0);
        store.release_lease("s1", "pod-b").await.unwrap();
        assert_eq!(r.sweep(10).await.unwrap(), 1);
        wait_until(|| r.running_count() == 0).await;
        assert_eq!(
            store.load_session("s1").await.unwrap().current_state,
            HarnessState::Completed
        );
    }

    /// Blocks every completion until released, then answers.
    struct GatedAgent {
        gate: tokio::sync::Semaphore,
        calls: std::sync::atomic::AtomicUsize,
    }

    impl GatedAgent {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                gate: tokio::sync::Semaphore::new(0),
                calls: Default::default(),
            })
        }

        fn calls(&self) -> usize {
            self.calls.load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    #[async_trait]
    impl AgentClient for GatedAgent {
        async fn complete(&self, ctx: &[ChatMessage]) -> Result<AgentTurn, AgentError> {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.gate.acquire().await.unwrap().forget();
            Ok(AgentTurn::FinalAnswer {
                text: format!("seen {} messages", ctx.len()),
            })
        }
    }

    #[tokio::test]
    async fn messages_queued_while_running_are_delivered() {
        let store = new_store(&["s1"]).await;
        let agent = GatedAgent::new();
        let r = runner(
            store.clone(),
            agent.clone(),
            "pod-a",
            CancellationToken::new(),
        );
        assert_eq!(r.kick("s1").await.unwrap(), KickOutcome::Started);
        wait_until(|| agent.calls() == 1).await;

        // While the agent is mid-call (past the inbox check), a message
        // arrives: the run finishes, then the session reopens for it.
        store.enqueue_message("s1", "one more thing").await.unwrap();
        assert_eq!(r.kick("s1").await.unwrap(), KickOutcome::AlreadyRunningHere);

        agent.gate.add_permits(10);
        wait_until(|| r.running_count() == 0).await;
        let s = store.load_session("s1").await.unwrap();
        assert_eq!(s.current_state, HarnessState::Completed);
        assert!(
            s.context_memory
                .iter()
                .any(|m| m.content.as_deref() == Some("one more thing"))
        );
        // A second run answered after seeing the message (+ first answer).
        assert_eq!(agent.calls(), 2);
        assert!(
            s.context_memory
                .last()
                .unwrap()
                .content
                .as_deref()
                .unwrap()
                .starts_with("seen 2")
        );
    }

    #[tokio::test]
    async fn shutdown_cancels_loops_and_releases_leases() {
        let store = new_store(&["s1", "s2"]).await;
        let agent = GatedAgent::new();
        let shutdown = CancellationToken::new();
        let r = runner(store.clone(), agent, "pod-a", shutdown.clone());
        r.kick("s1").await.unwrap();
        r.kick("s2").await.unwrap();
        wait_until(|| store.lease_owner("s1").is_some() && store.lease_owner("s2").is_some()).await;

        shutdown.cancel();
        assert_eq!(r.kick("s1").await.unwrap(), KickOutcome::ShuttingDown);
        tokio::time::timeout(Duration::from_secs(2), r.shutdown(Duration::from_secs(1)))
            .await
            .expect("shutdown must finish within its grace period");

        for id in ["s1", "s2"] {
            assert_eq!(store.lease_owner(id), None);
            let s = store.load_session(id).await.unwrap();
            assert!(!s.current_state.is_terminal(), "resumable elsewhere");
        }
        assert_eq!(
            store.list_resumable_sessions(10).await.unwrap().len(),
            2,
            "another replica's sweeper can pick both up"
        );
    }
}
