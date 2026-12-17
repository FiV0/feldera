//! Pinned single-worker circuits sharing foreground and merger threads.

use super::CircuitConfig;
use super::dbsp_async_handle::{DBSPAsyncHandle, PoolCommand, PoolRequest, PoolResponse};
use super::dbsp_handle::Mode;
use super::runtime::{RuntimeHandle, WorkerPanicInfo};
use crate::profile::{Profiler, RuntimeIdle};
use crate::{Error, RootCircuit, Runtime, RuntimeError};
use crossbeam::channel::{Receiver, Select, Sender, bounded, unbounded};
use feldera_buffer_cache::ThreadType;
use feldera_types::config::dev_tweaks::{BufferCacheAllocationStrategy, BufferCacheStrategy};
use feldera_types::size::ConfigSize;
use std::collections::{HashMap, VecDeque};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::oneshot;

/// Physical resources shared by all circuits attached to a pool.
#[derive(Clone, Debug)]
pub struct PoolConfig {
    threads: usize,
    merger_threads: usize,
    cache_mib: usize,
    max_rss_bytes: Option<u64>,
    reserved_memory_bytes: u64,
    pin_cpus: Vec<usize>,
    buffer_cache_strategy: Option<BufferCacheStrategy>,
    buffer_max_buckets: Option<usize>,
    buffer_cache_allocation_strategy: Option<BufferCacheAllocationStrategy>,
    fbuf_slab_size_per_class: Option<ConfigSize>,
    adaptive_bloom_filter: bool,
}

impl PoolConfig {
    /// Create a pool configuration with `threads` foreground and merger threads.
    pub fn with_threads(threads: usize) -> Self {
        Self {
            threads,
            merger_threads: threads,
            cache_mib: 256,
            max_rss_bytes: None,
            reserved_memory_bytes: 0,
            pin_cpus: Vec::new(),
            buffer_cache_strategy: None,
            buffer_max_buckets: None,
            buffer_cache_allocation_strategy: None,
            fbuf_slab_size_per_class: None,
            adaptive_bloom_filter: false,
        }
    }
    /// Set the shared merger thread count.
    pub fn with_merger_threads(mut self, threads: usize) -> Self {
        self.merger_threads = threads;
        self
    }
    /// Set the total foreground/background buffer-cache budget in MiB.
    pub fn with_cache_mib(mut self, mib: usize) -> Self {
        self.cache_mib = mib;
        self
    }
    /// Set the process RSS limit used by the shared memory-pressure monitor.
    pub fn with_max_rss_bytes(mut self, bytes: Option<u64>) -> Self {
        self.max_rss_bytes = bytes;
        self
    }
    /// Set the memory reserved outside DBSP when computing the effective RSS limit.
    pub fn with_reserved_memory_bytes(mut self, bytes: u64) -> Self {
        self.reserved_memory_bytes = bytes;
        self
    }
    /// Pin physical foreground and merger threads using DBSP's CPU mapping.
    pub fn with_pin_cpus(mut self, cpus: Vec<usize>) -> Self {
        self.pin_cpus = cpus;
        self
    }
    /// Set the buffer-cache eviction strategy (`s3_fifo` or `lru`).
    pub fn with_buffer_cache_strategy(mut self, strategy: BufferCacheStrategy) -> Self {
        self.buffer_cache_strategy = Some(strategy);
        self
    }
    /// Set the maximum shard buckets for sharded buffer caches.
    pub fn with_buffer_max_buckets(mut self, buckets: usize) -> Self {
        self.buffer_max_buckets = Some(buckets);
        self
    }
    /// Set how buffer caches are assigned to foreground and background threads.
    pub fn with_buffer_cache_allocation_strategy(
        mut self,
        strategy: BufferCacheAllocationStrategy,
    ) -> Self {
        self.buffer_cache_allocation_strategy = Some(strategy);
        self
    }
    /// Set the target retained size per `FBuf` slab size class.
    pub fn with_fbuf_slab_size_per_class(mut self, size: ConfigSize) -> Self {
        self.fbuf_slab_size_per_class = Some(size);
        self
    }
    /// Enable or disable the shared adaptive Bloom filter manager.
    pub fn with_adaptive_bloom_filter(mut self, enabled: bool) -> Self {
        self.adaptive_bloom_filter = enabled;
        self
    }
}

/// Aggregate pool counters. Queue time and execution time are cumulative.
#[derive(Debug, Clone)]
pub struct PoolStats {
    pub registered_circuits: usize,
    pub foreground_threads: usize,
    pub merger_threads: usize,
    pub completed_steps: u64,
    pub queue_time: Duration,
    pub execution_time: Duration,
}

#[derive(Default, Debug)]
struct Counters {
    steps: AtomicU64,
    queue_nanos: AtomicU64,
    execution_nanos: AtomicU64,
}

type Constructor = Box<dyn FnOnce(&Rc<tokio::runtime::Runtime>) -> Option<Entry> + Send>;
enum Message {
    Create(u64, Constructor),
    Wake(u64),
    Remove(u64, Option<Sender<()>>),
    Shutdown,
}

#[derive(Clone)]
struct ShutdownSignal {
    tx: Arc<Mutex<Option<Sender<()>>>>,
    rx: Receiver<()>,
    senders: Vec<Sender<Message>>,
}

impl ShutdownSignal {
    fn new(senders: Vec<Sender<Message>>) -> Self {
        let (tx, rx) = bounded(0);
        Self {
            tx: Arc::new(Mutex::new(Some(tx))),
            rx,
            senders,
        }
    }

    fn receiver(&self) -> &Receiver<()> {
        &self.rx
    }

    fn notify(&self) {
        let tx = self.tx.lock().unwrap().take();
        if tx.is_some() {
            drop(tx);
            for sender in &self.senders {
                let _ = sender.send(Message::Shutdown);
            }
        }
    }
}

struct PoolInner {
    config: PoolConfig,
    handle: Mutex<Option<RuntimeHandle>>,
    runtime: Runtime,
    senders: Vec<Sender<Message>>,
    shutdown: ShutdownSignal,
    loads: Arc<Mutex<Vec<usize>>>,
    circuits: Mutex<HashMap<u64, Runtime>>,
    next_id: AtomicU64,
    counters: Arc<Counters>,
}

impl PoolInner {
    fn on_pool_thread(&self) -> bool {
        Runtime::runtime().is_some_and(|runtime| runtime.belongs_to_pool(&self.runtime))
    }

    fn shutdown(&self) -> Result<(), Error> {
        if self.on_pool_thread() {
            return Err(unsupported(
                "cannot synchronously shut down a pool from its own worker",
            ));
        }
        // Keep concurrent shutdown callers waiting until the threads are joined.
        let mut slot = self.handle.lock().unwrap();
        let Some(handle) = slot.take() else {
            return Ok(());
        };
        handle.kill_async();
        self.shutdown.notify();
        // Tokio disallows dropping a runtime from an asynchronous executor.
        let joined = if tokio::runtime::Handle::try_current().is_ok() {
            std::thread::spawn(move || handle.join())
                .join()
                .and_then(|res| res)
        } else {
            handle.join()
        };
        let remaining: Vec<Runtime> = self
            .circuits
            .lock()
            .unwrap()
            .drain()
            .map(|(_, runtime)| runtime)
            .collect();
        for runtime in remaining {
            runtime.stop();
            runtime.unpark_aux_threads();
            runtime.finish_pooled_cleanup();
        }
        if joined.is_err() {
            return Err(Error::Runtime(RuntimeError::WorkerPanic {
                panic_info: self.runtime.collect_panic_info(),
            }));
        }
        Ok(())
    }
}

impl Drop for PoolInner {
    fn drop(&mut self) {
        if self.on_pool_thread() {
            // Avoid aborting with a double panic if this worker is already
            // unwinding (e.g., after `Registration::kill` panicked here and
            // callers dropped the remaining pool handles).
            if std::thread::panicking() {
                if let Some(handle) = self.handle.get_mut().unwrap().take() {
                    handle.kill_async();
                    self.shutdown.notify();
                }
                return;
            }
            panic!("cannot drop RuntimePool from its own worker");
        }
        let _ = self.shutdown();
    }
}

/// An owning, cloneable handle to shared DBSP execution resources.
///
/// Circuits retain the pool. Dropping the last pool/circuit handle shuts it down.
/// A circuit panic stops the entire pool; ordinary execution errors affect only
/// the circuit that failed. Scheduling is cooperative at complete step boundaries.
#[derive(Clone)]
pub struct RuntimePool(Arc<PoolInner>);

impl std::fmt::Debug for RuntimePool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RuntimePool")
            .field("stats", &self.stats())
            .finish()
    }
}

impl RuntimePool {
    /// Start the pool. Attach single-worker circuits via [`Self::init_circuit`].
    pub fn start(config: PoolConfig) -> Result<Self, Error> {
        if config.threads == 0
            || config.merger_threads == 0
            || config.merger_threads > u16::MAX as usize
        {
            return Err(invalid(
                "foreground/merger thread counts must be positive and merger threads must fit u16",
            ));
        }
        let (senders, receivers): (Vec<_>, Vec<_>) =
            (0..config.threads).map(|_| unbounded()).unzip();
        let loads = Arc::new(Mutex::new(vec![0; config.threads]));
        let counters = Arc::new(Counters::default());
        let mut circuit_config = CircuitConfig::with_workers(config.threads)
            .with_max_rss_bytes(config.max_rss_bytes)
            .with_reserved_memory_bytes(config.reserved_memory_bytes)
            .with_pin_cpus(config.pin_cpus.clone());
        circuit_config.dev_tweaks.merger_threads = Some(config.merger_threads as u16);
        circuit_config.dev_tweaks.buffer_cache_strategy = config.buffer_cache_strategy;
        circuit_config.dev_tweaks.buffer_max_buckets = config.buffer_max_buckets;
        circuit_config.dev_tweaks.buffer_cache_allocation_strategy =
            config.buffer_cache_allocation_strategy;
        circuit_config.dev_tweaks.fbuf_slab_size_per_class = config.fbuf_slab_size_per_class;
        if config.adaptive_bloom_filter {
            circuit_config.dev_tweaks.adaptive_bloom_filter = Some(true);
        }
        let worker_counters = counters.clone();
        let handle = Runtime::run_pool(circuit_config, config.cache_mib, move |_| {
            let worker = Runtime::worker_index();
            let receiver = receivers.into_iter().nth(worker).unwrap();
            worker_loop(receiver, &worker_counters);
        })?;
        let runtime = handle.runtime().clone();
        let shutdown = ShutdownSignal::new(senders.clone());
        // Wake idle foreground workers and queued initializers immediately if
        // the pool stops due to a panic or shutdown, avoiding periodic polling.
        if let Some(merger_rt) = runtime.tokio_merger_runtime() {
            let shutdown = shutdown.clone();
            let cancellation = runtime.cancellation_token();
            merger_rt.spawn(async move {
                cancellation.cancelled().await;
                shutdown.notify();
            });
        }
        Ok(Self(Arc::new(PoolInner {
            config,
            handle: Mutex::new(Some(handle)),
            runtime,
            senders,
            shutdown,
            loads,
            circuits: Mutex::new(HashMap::new()),
            next_id: AtomicU64::new(0),
            counters,
        })))
    }

    /// Stop all circuits and join pool threads. Repeated calls are harmless.
    /// An operator that never returns can prevent shutdown from completing.
    pub fn shutdown(&self) -> Result<(), Error> {
        self.0.shutdown()
    }

    /// Read aggregate scheduling counters without stopping workers.
    pub fn stats(&self) -> PoolStats {
        PoolStats {
            registered_circuits: self.0.loads.lock().unwrap().iter().sum(),
            foreground_threads: self.0.config.threads,
            merger_threads: self.0.config.merger_threads,
            completed_steps: self.0.counters.steps.load(Ordering::Relaxed),
            queue_time: Duration::from_nanos(self.0.counters.queue_nanos.load(Ordering::Relaxed)),
            execution_time: Duration::from_nanos(
                self.0.counters.execution_nanos.load(Ordering::Relaxed),
            ),
        }
    }

    /// Update the process memory limit used by the pool's shared RSS monitor.
    pub fn set_memory_limit(&self, max_rss: Option<u64>, container_limit: Option<u64>) {
        self.0.runtime.set_memory_limit(max_rss, container_limit);
    }

    fn panic_info(&self) -> Vec<(usize, ThreadType, WorkerPanicInfo)> {
        self.0.runtime.collect_panic_info()
    }
    fn panicked(&self) -> bool {
        self.0.runtime.panicked()
    }
    fn panic_receiver(&self) -> Receiver<()> {
        self.0.runtime.panic_receiver()
    }

    /// Initialize a single-worker circuit hosted on this pool, returning a
    /// [`DBSPAsyncHandle`] and the value `T` returned by `constructor`
    /// (typically the circuit's input and output handles).
    pub fn init_circuit<F, T>(
        &self,
        config: impl Into<CircuitConfig>,
        constructor: F,
    ) -> Result<(DBSPAsyncHandle, T), Error>
    where
        F: FnOnce(&mut RootCircuit) -> Result<T, anyhow::Error> + Clone + Send + 'static,
        T: Send + 'static,
    {
        let config = config.into();
        validate(&config, &self.0.config)?;
        if self.0.on_pool_thread() {
            return Err(unsupported(
                "registering a circuit from a worker of the same pool",
            ));
        }
        if self.0.runtime.kill_requested() {
            return Err(terminated());
        }
        let worker = {
            let mut loads = self.0.loads.lock().unwrap();
            let worker = (0..loads.len()).min_by_key(|&i| (loads[i], i)).unwrap();
            loads[worker] += 1;
            worker
        };
        let load = LoadLease {
            loads: self.0.loads.clone(),
            worker,
        };
        let runtime = Runtime::for_pool(config, self.0.runtime.clone(), worker)?;
        let id = self.0.next_id.fetch_add(1, Ordering::Relaxed);
        let (commands, receiver) = unbounded();
        let (initialized, init_rx) = bounded(1);
        let execution_nanos = Arc::new(AtomicU64::new(0));
        let entry_execution_nanos = execution_nanos.clone();
        let context = runtime.clone();
        let build = Box::new(move |local_tokio: &Rc<tokio::runtime::Runtime>| {
            let runtime_idle = RuntimeIdle::new();
            let _guard = context.enter_foreground(Some(runtime_idle.clone()));
            let built = RootCircuit::build_with_tokio_runtime(
                local_tokio.clone(),
                runtime_idle,
                |circuit| {
                    let profiler = Profiler::new(circuit);
                    // Convert a constructor unwind to an error so RootCircuit clears its Rc cycles.
                    // The panic hook has already marked the pool failed.
                    catch_unwind(AssertUnwindSafe(|| constructor(circuit)))
                        .unwrap_or_else(|_| {
                            Err(anyhow::anyhow!(
                                "circuit constructor panicked; pool terminated"
                            ))
                        })
                        .map(|io| (io, profiler))
                },
            );
            match built {
                Ok((circuit, (io, profiler))) => {
                    let fingerprint = circuit.fingerprint();
                    let entry = Entry {
                        _load: load,
                        runtime: context.clone(),
                        circuit: Some(circuit),
                        profiler,
                        commands: receiver,
                        transaction: None,
                        queued: None,
                        execution_nanos: entry_execution_nanos,
                    };
                    if initialized.send(Ok((io, fingerprint))).is_ok() {
                        Some(entry)
                    } else {
                        None
                    }
                }
                Err(error) => {
                    let _ = initialized.send(Err(error));
                    None
                }
            }
        });
        self.0.circuits.lock().unwrap().insert(id, runtime.clone());
        if self.0.senders[worker]
            .send(Message::Create(id, build))
            .is_err()
        {
            self.0.circuits.lock().unwrap().remove(&id);
            return Err(terminated());
        }
        let registration = Registration {
            pool: self.clone(),
            runtime,
            worker,
            id,
        };
        let panic_rx = self.panic_receiver();
        let shutdown_rx = self.0.shutdown.receiver();
        let mut select = Select::new();
        let init_index = select.recv(&init_rx);
        let panic_index = select.recv(&panic_rx);
        let shutdown_index = select.recv(shutdown_rx);
        let ready = select.select();
        let init_result = match ready.index() {
            idx if idx == init_index => ready.recv(&init_rx).ok(),
            idx if idx == panic_index => {
                let _ = ready.recv(&panic_rx);
                None
            }
            idx if idx == shutdown_index => {
                let _ = ready.recv(shutdown_rx);
                None
            }
            _ => unreachable!(),
        };
        let (io, fingerprint) = match init_result {
            Some(Ok(result)) => result,
            Some(Err(error)) => {
                if self.panicked() {
                    return Err(Error::Runtime(RuntimeError::WorkerPanic {
                        panic_info: self.panic_info(),
                    }));
                }
                if !self.0.runtime.kill_requested() {
                    registration.kill();
                }
                return Err(error);
            }
            None => {
                return Err(if self.panicked() {
                    Error::Runtime(RuntimeError::WorkerPanic {
                        panic_info: self.panic_info(),
                    })
                } else {
                    terminated()
                });
            }
        };
        let dbsp = DBSPAsyncHandle::new(registration, commands, fingerprint, execution_nanos);
        Ok((dbsp, io))
    }
}

fn invalid(message: &str) -> Error {
    Error::Runtime(RuntimeError::InvalidPoolConfig(message.into()))
}

pub(super) fn unsupported(message: &str) -> Error {
    Error::Runtime(RuntimeError::UnsupportedPoolOperation(message.into()))
}

fn terminated() -> Error {
    Error::Runtime(RuntimeError::Terminated)
}

fn validate(config: &CircuitConfig, pool: &PoolConfig) -> Result<(), Error> {
    if config.layout.is_multihost() || config.layout.n_workers() != 1 {
        return Err(invalid(
            "pooled circuits require a single-host layout with exactly one worker",
        ));
    }
    let tweaks = &config.dev_tweaks;
    if config.max_rss_bytes.is_some()
        || config.reserved_memory_bytes != 0
        || !config.pin_cpus.is_empty()
        || config.exchange_listener.is_some()
        || config.exchange_tls.is_some()
        || tweaks.merger_threads.is_some()
        || tweaks.buffer_cache_strategy.is_some()
        || tweaks.buffer_max_buckets.is_some()
        || tweaks.buffer_cache_allocation_strategy.is_some()
        || tweaks.fbuf_slab_size_per_class.is_some()
        || tweaks.adaptive_bloom_filter.is_some()
        || config
            .storage
            .as_ref()
            .is_some_and(|storage| storage.options.cache_size.is_some())
    {
        return Err(invalid(
            "configure thread, memory, cache, allocator and Bloom filter resources on the pool",
        ));
    }
    // The shared adaptive Bloom filter manager trims every enrolled filter to
    // the pool's rate, so a per-circuit rate would be silently overridden.
    if pool.adaptive_bloom_filter
        && (tweaks.bloom_false_positive_rate.is_some()
            || config
                .storage
                .as_ref()
                .is_some_and(|storage| storage.options.bloom_false_positive_rate.is_some()))
    {
        return Err(invalid(
            "a per-circuit Bloom filter false positive rate is not supported when the pool enables adaptive Bloom filters",
        ));
    }
    if config.mode == Mode::Persistent
        || config
            .storage
            .as_ref()
            .is_some_and(|storage| storage.init_checkpoint.is_some() || storage.defer_restore)
    {
        return Err(unsupported("checkpoint restore and bootstrap"));
    }
    Ok(())
}

/// Caller-side handle to one circuit hosted on a pool worker, whose state lives
/// in that worker's [`Entry`]. Used to wake and tear down the circuit; it keeps
/// the pool alive, and dropping it removes the circuit from its worker.
#[derive(Debug)]
pub(super) struct Registration {
    pool: RuntimePool,
    runtime: Runtime,
    worker: usize,
    id: u64,
}

impl Registration {
    pub(super) fn runtime(&self) -> &Runtime {
        &self.runtime
    }
    pub(super) fn wake(&self) {
        let _ = self.pool.0.senders[self.worker].send(Message::Wake(self.id));
    }
    pub(super) fn on_pool_thread(&self) -> bool {
        self.pool.0.on_pool_thread()
    }
    pub(super) fn collect_panic_info(&self) -> Vec<(usize, ThreadType, WorkerPanicInfo)> {
        self.pool.panic_info()
    }
    pub(super) fn panicked(&self) -> bool {
        self.pool.panicked()
    }
    pub(super) fn kill(self) {
        assert!(
            !self.on_pool_thread(),
            "cannot kill or drop a pooled circuit from its own pool worker"
        );
        self.runtime.stop();
        self.runtime.unpark_aux_threads();
        let (sender, receiver) = bounded(1);
        if self.pool.0.senders[self.worker]
            .send(Message::Remove(self.id, Some(sender)))
            .is_ok()
        {
            let _ = receiver.recv();
        }
        self.pool.0.circuits.lock().unwrap().remove(&self.id);
        self.runtime.finish_pooled_cleanup();
    }
    /// Tear down the circuit after an async command error. When the pool is
    /// already stopping or panicked, detaches immediately so
    /// `PoolInner::shutdown` finishes cleanup without waiting on a busy worker;
    /// otherwise runs [`Self::kill`] off any Tokio executor thread.
    pub(super) async fn kill_on_error(self) {
        if self.panicked() || self.pool.0.runtime.kill_requested() {
            self.runtime.stop();
            self.runtime.unpark_aux_threads();
            self.wake();
            return;
        }
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let _ = handle.spawn_blocking(move || self.kill()).await;
        } else {
            self.kill();
        }
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        let _ = self.pool.0.senders[self.worker].send(Message::Remove(self.id, None));
    }
}

struct LoadLease {
    loads: Arc<Mutex<Vec<usize>>>,
    worker: usize,
}
impl Drop for LoadLease {
    fn drop(&mut self) {
        self.loads.lock().unwrap()[self.worker] -= 1;
    }
}

struct Entry {
    _load: LoadLease,
    runtime: Runtime,
    circuit: Option<super::CircuitHandle>,
    profiler: Profiler,
    commands: Receiver<PoolRequest>,
    transaction: Option<ReplySender>,
    queued: Option<Instant>,
    execution_nanos: Arc<AtomicU64>,
}

impl Drop for Entry {
    fn drop(&mut self) {
        let runtime_idle = self.circuit.as_ref().map(|c| c.runtime_idle());
        let _guard = self.runtime.enter_foreground(runtime_idle);
        self.runtime.stop();
        self.runtime.unpark_aux_threads();
        // A panic during evaluation may leave clock-end invariants unsatisfied.
        let _ = catch_unwind(AssertUnwindSafe(|| drop(self.circuit.take())));
    }
}

type ReplySender = oneshot::Sender<Result<PoolResponse, Error>>;
type PendingReply = (ReplySender, Result<PoolResponse, Error>);

enum TurnResult {
    /// Re-queue this circuit for another turn (either continuing a multi-step
    /// transaction or draining another queued command).
    Continue,
    /// Circuit has no more pending work right now.
    Idle,
    /// Circuit encountered a fatal command error and must be removed.
    Remove,
}

struct TurnOutcome {
    next: TurnResult,
    reply: Option<PendingReply>,
    stepped: bool,
    record_execution: bool,
}

impl Entry {
    fn next_turn(&self) -> TurnResult {
        if self.commands.is_empty() {
            TurnResult::Idle
        } else {
            TurnResult::Continue
        }
    }

    fn turn(&mut self) -> TurnOutcome {
        let circuit = self.circuit.as_mut().unwrap();
        if self.transaction.is_some() {
            let (next, reply, stepped) = match circuit.step() {
                Ok(()) => {
                    if self.runtime.kill_requested() {
                        self.transaction = None;
                        (TurnResult::Remove, None, true)
                    } else if !circuit.is_commit_complete() {
                        (TurnResult::Continue, None, true)
                    } else {
                        let reply = (self.transaction.take().unwrap(), Ok(PoolResponse::Unit));
                        (self.next_turn(), Some(reply), true)
                    }
                }
                Err(error) => {
                    let reply = (self.transaction.take().unwrap(), Err(error));
                    (TurnResult::Remove, Some(reply), false)
                }
            };
            return TurnOutcome {
                next,
                reply,
                stepped,
                record_execution: true,
            };
        }
        let Ok((command, reply)) = self.commands.try_recv() else {
            return TurnOutcome {
                next: TurnResult::Idle,
                reply: None,
                stepped: false,
                record_execution: false,
            };
        };
        let mut stepped = false;
        let record_execution = matches!(
            command,
            PoolCommand::Transaction
                | PoolCommand::StartTransaction
                | PoolCommand::CommitTransaction
                | PoolCommand::Step
        );
        let result = match command {
            PoolCommand::Transaction => circuit
                .start_transaction()
                .and_then(|()| circuit.start_commit_transaction())
                .and_then(|()| {
                    if !circuit.is_commit_complete() {
                        circuit.step()?;
                        stepped = true;
                    }
                    Ok(())
                })
                .map(|()| {
                    if !circuit.is_commit_complete() {
                        return None;
                    }
                    Some(PoolResponse::Unit)
                }),
            PoolCommand::StartTransaction => circuit
                .start_transaction()
                .map(|()| Some(PoolResponse::Unit)),
            PoolCommand::CommitTransaction => circuit
                .start_commit_transaction()
                .map(|()| Some(PoolResponse::Unit)),
            PoolCommand::Step => circuit.step().map(|()| {
                stepped = true;
                Some(PoolResponse::CommitComplete(circuit.is_commit_complete()))
            }),
            PoolCommand::CommitProgress => Ok(Some(PoolResponse::CommitProgress(
                circuit.commit_progress(),
            ))),
            PoolCommand::EnableProfiler => {
                self.profiler.enable_cpu_profiler(circuit.runtime_idle());
                Ok(Some(PoolResponse::Unit))
            }
            PoolCommand::RetrieveGraph => Ok(Some(PoolResponse::Graph(self.profiler.dump_graph()))),
            PoolCommand::RetrieveProfile => Ok(Some(PoolResponse::Profile(self.profiler.profile(
                Duration::from_nanos(self.execution_nanos.load(Ordering::Relaxed)),
            )))),
            PoolCommand::GetLir => Ok(Some(PoolResponse::Lir(circuit.lir()))),
            PoolCommand::SetAutoRebalance(enable) => circuit
                .set_auto_rebalance(enable)
                .map(|()| Some(PoolResponse::Unit)),
            PoolCommand::Rebalance => {
                circuit.rebalance();
                Ok(Some(PoolResponse::Unit))
            }
            PoolCommand::StartCompaction => {
                circuit.start_compaction();
                Ok(Some(PoolResponse::Unit))
            }
            PoolCommand::IsCompactionComplete => Ok(Some(PoolResponse::IsCompactionComplete(
                circuit.is_compaction_complete(),
            ))),
        };
        let (next, reply) = if self.runtime.kill_requested() {
            (TurnResult::Remove, None)
        } else {
            match result {
                Ok(None) => {
                    self.transaction = Some(reply);
                    (TurnResult::Continue, None)
                }
                Ok(Some(response)) => (self.next_turn(), Some((reply, Ok(response)))),
                Err(error) => (TurnResult::Remove, Some((reply, Err(error)))),
            }
        };
        TurnOutcome {
            next,
            reply,
            stepped,
            record_execution,
        }
    }
}

const MAX_DRAIN_PER_TURN: usize = 64;

/// Handle one worker channel message. Returns `true` for control messages
/// (`Create`/`Remove`) that may do substantial work compared to `Wake`.
fn handle_message(
    message: Message,
    local_tokio: &Rc<tokio::runtime::Runtime>,
    entries: &mut HashMap<u64, Entry>,
    ready: &mut VecDeque<u64>,
) -> bool {
    match message {
        Message::Create(id, build) => {
            match catch_unwind(AssertUnwindSafe(|| build(local_tokio))) {
                Ok(Some(entry)) => {
                    entries.insert(id, entry);
                }
                Ok(None) => {}
                Err(_) => {
                    Runtime::runtime().unwrap().stop();
                }
            }
            true
        }
        Message::Wake(id) => {
            if let Some(entry) = entries.get_mut(&id) {
                if entry.runtime.kill_requested() {
                    entries.remove(&id);
                } else if entry.queued.is_none() {
                    entry.queued = Some(Instant::now());
                    ready.push_back(id);
                }
            }
            false
        }
        Message::Remove(id, ack) => {
            entries.remove(&id);
            if let Some(ack) = ack {
                let _ = ack.send(());
            }
            true
        }
        Message::Shutdown => {
            Runtime::runtime().unwrap().stop();
            false
        }
    }
}

fn worker_loop(receiver: Receiver<Message>, counters: &Counters) {
    let local_tokio = RootCircuit::new_shared_local_tokio_runtime()
        .expect("failed to create local Tokio runtime for pool worker");
    let mut entries: HashMap<u64, Entry> = HashMap::new();
    let mut ready = VecDeque::new();
    'worker: while !Runtime::kill_in_progress() {
        if ready.is_empty() {
            let Ok(message) = receiver.recv() else {
                break;
            };
            handle_message(message, &local_tokio, &mut entries, &mut ready);
            if Runtime::kill_in_progress() {
                break;
            }
        }
        // Drain up to MAX_DRAIN_PER_TURN queued messages so newly woken circuits
        // enter the round-robin queue promptly, stopping after a Create/Remove
        // once work is ready so control bursts cannot starve steps.
        for _ in 0..MAX_DRAIN_PER_TURN {
            let Ok(message) = receiver.try_recv() else {
                break;
            };
            let is_control = handle_message(message, &local_tokio, &mut entries, &mut ready);
            if Runtime::kill_in_progress() {
                break 'worker;
            }
            if is_control && !ready.is_empty() {
                break;
            }
        }
        if let Some(id) = ready.pop_front()
            && let Some(entry) = entries.get_mut(&id)
        {
            if let Some(queued) = entry.queued.take() {
                counters
                    .queue_nanos
                    .fetch_add(queued.elapsed().as_nanos() as u64, Ordering::Relaxed);
            }
            let (result, elapsed) = {
                let runtime_idle = entry.circuit.as_ref().map(|c| c.runtime_idle());
                let _guard = entry.runtime.enter_foreground(runtime_idle);
                let start = Instant::now();
                // Unwind safety: a panic stops the whole pool, so this circuit is never
                // stepped again, only dropped, and `Entry::drop` tolerates broken state.
                let result = catch_unwind(AssertUnwindSafe(|| entry.turn()));
                (result, start.elapsed())
            };
            let elapsed_nanos = elapsed.as_nanos() as u64;
            counters
                .execution_nanos
                .fetch_add(elapsed_nanos, Ordering::Relaxed);
            // Send the reply after accounting so callers observe up-to-date
            // `runtime_elapsed` and pool counters, but before `entries.remove`
            // cancels the runtime token (which `send_command` races against).
            match result {
                Ok(outcome) => {
                    if outcome.record_execution {
                        entry
                            .execution_nanos
                            .fetch_add(elapsed_nanos, Ordering::Relaxed);
                    }
                    if outcome.stepped {
                        counters.steps.fetch_add(1, Ordering::Relaxed);
                    }
                    if let Some((reply, response)) = outcome.reply {
                        let _ = reply.send(response);
                    }
                    match outcome.next {
                        TurnResult::Continue => {
                            entry.queued = Some(Instant::now());
                            ready.push_back(id);
                        }
                        TurnResult::Idle => {}
                        TurnResult::Remove => {
                            entries.remove(&id);
                        }
                    }
                }
                Err(_) => {
                    entry.runtime.stop_pool();
                }
            }
        }
    }
    // Drop every graph on its owning thread before the shared merger executor exits.
    drop(entries);
    // Dropping queued constructors/reply senders releases callers waiting on initialization/removal.
}
