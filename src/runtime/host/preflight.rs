//! Shared bounded mining CPU jobs; actor retains all admission authority.
use super::*;
/// What an RPC waits on runs first: a submitted transaction, a template.
pub(super) fn awaited(work: &Work) -> bool {
    match work {
        Work::Mining(effect) | Work::ChildMining(_, effect) => match effect.as_ref() {
            MiningEffect::Preflight(job) => job.awaited,
            MiningEffect::BuildTemplate(_) => true,
            _ => false,
        },
        _ => false,
    }
}
pub(super) enum Completion {
    Root(PreflightCompletion),
    Child(Vec<String>, PreflightCompletion),
    Template(Box<templates::TemplateCompletion>),
    Connection(connections::ConnectionRunCompletion),
    ChildConnection(Box<child_connections::Completion>),
}
const MAX_WORKERS: usize = 4;
pub(super) struct Preflights {
    jobs: tokio::task::JoinSet<Result<Completion, crate::storage::StoreError>>,
    width: usize,
}
impl Default for Preflights {
    fn default() -> Self {
        Self {
            jobs: tokio::task::JoinSet::new(),
            width: std::thread::available_parallelism()
                .map_or(1, usize::from)
                .min(MAX_WORKERS),
        }
    }
}
impl Preflights {
    pub(super) fn full(&self) -> bool {
        self.jobs.len() >= self.width
    }
    pub(super) fn active(&self) -> bool {
        !self.jobs.is_empty()
    }
    pub(super) fn start(&mut self, task: PreflightTask) {
        self.spawn(move || task.run(now()).map(Completion::Root));
    }
    pub(super) fn start_child(&mut self, path: Vec<String>, task: PreflightTask) {
        self.spawn(move || task.run(now()).map(|done| Completion::Child(path, done)));
    }
    pub(super) fn start_template(&mut self, task: templates::TemplateTask) {
        self.spawn(move || Ok(Completion::Template(Box::new(task.run()))));
    }
    pub(super) fn start_child_connection(&mut self, task: child_connections::Task) {
        self.spawn(move || {
            task.run()
                .map(|done| Completion::ChildConnection(Box::new(done)))
        });
    }
    pub(super) fn start_connection(&mut self, task: connections::ConnectionRun) {
        self.spawn(move || task.run().map(Completion::Connection));
    }
    pub(super) fn spawn(
        &mut self,
        run: impl FnOnce() -> Result<Completion, crate::storage::StoreError> + Send + 'static,
    ) {
        assert!(!self.full());
        // Aborting a JoinSet cannot stop a running blocking task. The task,
        // rather than its join handle, owns the snapshot and directory lease,
        // so cancellation/panic cannot release content under a live reader.
        self.jobs.spawn_blocking(run);
    }
    pub(super) async fn next(&mut self) -> anyhow::Result<Completion> {
        Ok(self.jobs.join_next().await.expect("active preflight")??)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test(flavor = "current_thread")]
    async fn full_workers_leave_actor_runtime_responsive_and_hold_leases_until_exit() {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        struct Lease(Arc<AtomicUsize>);
        impl Drop for Lease {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::SeqCst);
            }
        }
        let live = Arc::new(AtomicUsize::new(0));
        let mut workers = Preflights {
            jobs: tokio::task::JoinSet::new(),
            width: 2,
        };
        let mut releases = vec![];
        let (started_tx, mut started) = tokio::sync::mpsc::unbounded_channel();
        for _ in 0..2 {
            let (release, wait) = std::sync::mpsc::channel();
            releases.push(release);
            let live = live.clone();
            let started = started_tx.clone();
            workers.spawn(move || {
                live.fetch_add(1, Ordering::SeqCst);
                let _lease = Lease(live);
                started.send(()).unwrap();
                wait.recv().unwrap();
                Err(crate::storage::StoreError::InvalidConfiguration(
                    "test worker".into(),
                ))
            });
        }
        for _ in 0..2 {
            started.recv().await.unwrap();
        }
        assert!(workers.full());
        assert_eq!(live.load(Ordering::SeqCst), 2);
        // The single runtime/actor thread can process another event even while
        // both blocking workers are deliberately held indefinitely.
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            tokio::task::yield_now().await;
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        })
        .await
        .unwrap();
        drop(workers);
        assert_eq!(live.load(Ordering::SeqCst), 2);
        for release in releases {
            release.send(()).unwrap();
        }
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while live.load(Ordering::SeqCst) != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }
}
