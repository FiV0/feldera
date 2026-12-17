use dbsp::circuit::{CircuitConfig, CircuitStorageConfig, StorageConfig, StorageOptions};
use dbsp::utils::Tup2;
use dbsp::{
    DBSPAsyncHandle, DBSPHandle, OrdZSet, OutputHandle, PoolConfig, Runtime, RuntimePool,
    ZSetHandle, zset,
};
use futures::{FutureExt, future::join_all};
use std::sync::{Arc, Mutex};
use std::time::Duration;

fn pool(threads: usize) -> RuntimePool {
    RuntimePool::start(
        PoolConfig::with_threads(threads)
            .with_merger_threads(2)
            .with_cache_mib(8),
    )
    .unwrap()
}

fn dedicated_circuit(
    config: CircuitConfig,
) -> (DBSPHandle, (ZSetHandle<u64>, OutputHandle<OrdZSet<u64>>)) {
    Runtime::init_circuit(config, |c| {
        let (stream, input) = c.add_input_zset::<u64>();
        Ok((input, stream.distinct().output()))
    })
    .unwrap()
}

fn pooled_circuit(
    pool: &RuntimePool,
    config: CircuitConfig,
) -> (
    DBSPAsyncHandle,
    (ZSetHandle<u64>, OutputHandle<OrdZSet<u64>>),
) {
    pool.init_circuit(config, |c| {
        let (stream, input) = c.add_input_zset::<u64>();
        Ok((input, stream.distinct().output()))
    })
    .unwrap()
}

#[test]
fn pooled_and_dedicated_retractions_match() {
    let pool = pool(2);
    let mut queries = (0..8)
        .map(|_| pooled_circuit(&pool, CircuitConfig::with_workers(1)))
        .collect::<Vec<_>>();
    let (mut dedicated, (input, output)) = dedicated_circuit(CircuitConfig::with_workers(2));
    for data in [
        vec![Tup2(1, 1), Tup2(2, 2)],
        vec![Tup2(2, -1)],
        vec![Tup2(1, -1), Tup2(2, -1)],
    ] {
        input.append(&mut data.clone());
        for (_, (input, _)) in &mut queries {
            input.append(&mut data.clone());
        }
        dedicated.transaction().unwrap();
        futures::executor::block_on(async {
            for result in join_all(queries.iter_mut().map(|(h, _)| h.transaction())).await {
                result.unwrap();
            }
        });
        let expected = output.consolidate();
        for (_, (_, output)) in &queries {
            assert_eq!(output.consolidate(), expected);
        }
    }
    assert_eq!(pool.stats().registered_circuits, 8);
    drop(queries);
    assert_eq!(pool.stats().registered_circuits, 0);
}

#[test]
fn context_and_affinity_are_per_circuit() {
    let pool = pool(2);
    let observations = Arc::new(Mutex::new(Vec::new()));
    let mut handles = Vec::new();
    for id in 0..6 {
        let observations = observations.clone();
        let (handle, _) = pool
            .init_circuit(
                CircuitConfig::with_workers(1).with_splitter_chunk_size_records(id + 1),
                move |c| {
                    let thread = std::thread::current().id();
                    assert_eq!(Runtime::worker_index(), 0);
                    let (stream, input) = c.add_input_zset::<u64>();
                    stream.inspect(move |_| {
                        assert_eq!(std::thread::current().id(), thread);
                        assert_eq!(Runtime::worker_index(), 0);
                        assert_eq!(Runtime::num_workers(), 1);
                        assert_eq!(
                            dbsp::circuit::splitter_output_chunk_size(),
                            (id + 1) as usize
                        );
                        observations.lock().unwrap().push((id, thread));
                    });
                    Ok(input)
                },
            )
            .unwrap();
        handles.push(handle);
    }
    for _ in 0..3 {
        for h in &mut handles {
            futures::executor::block_on(h.transaction()).unwrap();
        }
    }
    let mut per_circuit_thread = std::collections::HashMap::new();
    {
        let seen = observations.lock().unwrap();
        assert!(seen.len() >= 18);
        for &(id, thread) in seen.iter() {
            let prev = *per_circuit_thread.entry(id).or_insert(thread);
            assert_eq!(prev, thread);
        }
    }
    let mut counts_by_thread: std::collections::HashMap<std::thread::ThreadId, usize> =
        std::collections::HashMap::new();
    for &thread in per_circuit_thread.values() {
        *counts_by_thread.entry(thread).or_default() += 1;
    }
    assert_eq!(counts_by_thread.len(), 2);
    assert!(
        counts_by_thread.values().all(|&c| c == 3),
        "expected balanced 3/3 placement, got {counts_by_thread:?}"
    );

    // Dropping two circuits from one worker frees its load so the next two
    // registrations rebalance onto that same worker.
    let target_thread = per_circuit_thread[&0];
    let drop_indices: Vec<usize> = (0..6)
        .filter(|id| per_circuit_thread[&(*id as u64)] == target_thread)
        .take(2)
        .collect();
    for &idx in drop_indices.iter().rev() {
        drop(handles.remove(idx));
    }
    for _ in 0..2 {
        let assigned = Arc::new(Mutex::new(None));
        let assigned_slot = assigned.clone();
        let (handle, _) = pool
            .init_circuit(CircuitConfig::with_workers(1), move |_| {
                *assigned_slot.lock().unwrap() = Some(std::thread::current().id());
                Ok(())
            })
            .unwrap();
        assert_eq!(assigned.lock().unwrap().unwrap(), target_thread);
        handles.push(handle);
    }
}

#[test]
fn invalid_configuration_and_unsupported_operations_are_nonfatal() {
    use dbsp::circuit::{Layout, Mode};
    use feldera_types::config::dev_tweaks::{BufferCacheAllocationStrategy, BufferCacheStrategy};
    use feldera_types::size::ConfigSize;
    use std::net::{SocketAddr, TcpListener};

    fn assert_invalid<T: std::fmt::Debug>(res: Result<T, dbsp::Error>, label: &str) {
        assert!(
            matches!(
                res,
                Err(dbsp::Error::Runtime(dbsp::RuntimeError::InvalidPoolConfig(
                    _
                )))
            ),
            "expected InvalidPoolConfig for {label}, got {res:?}"
        );
    }
    fn assert_unsupported<T: std::fmt::Debug>(res: Result<T, dbsp::Error>, label: &str) {
        assert!(
            matches!(
                res,
                Err(dbsp::Error::Runtime(
                    dbsp::RuntimeError::UnsupportedPoolOperation(_)
                ))
            ),
            "expected UnsupportedPoolOperation for {label}, got {res:?}"
        );
    }

    // PoolConfig bounds validation.
    assert_invalid(
        RuntimePool::start(PoolConfig::with_threads(0)),
        "zero foreground threads",
    );
    assert_invalid(
        RuntimePool::start(PoolConfig::with_threads(1).with_merger_threads(0)),
        "zero merger threads",
    );
    assert_invalid(
        RuntimePool::start(PoolConfig::with_threads(1).with_merger_threads(u16::MAX as usize + 1)),
        "merger threads > u16::MAX",
    );

    let temp = tempfile::tempdir().unwrap();
    let pool = pool(1);

    // Per-circuit layout and shared-resource rejections.
    assert_invalid(
        pool.init_circuit(CircuitConfig::with_workers(2), |_| Ok(())),
        "workers(2)",
    );

    let mut multihost = CircuitConfig::with_workers(1);
    let a: SocketAddr = "127.0.0.1:10001".parse().unwrap();
    let b: SocketAddr = "127.0.0.1:10002".parse().unwrap();
    multihost.layout = Layout::new_multihost(&[(a, 1), (b, 1)], a).unwrap();
    assert_invalid(pool.init_circuit(multihost, |_| Ok(())), "multihost layout");

    assert_invalid(
        pool.init_circuit(
            CircuitConfig::with_workers(1).with_max_rss_bytes(Some(1024)),
            |_| Ok(()),
        ),
        "max_rss_bytes",
    );
    assert_invalid(
        pool.init_circuit(
            CircuitConfig::with_workers(1).with_reserved_memory_bytes(1024),
            |_| Ok(()),
        ),
        "reserved_memory_bytes",
    );
    assert_invalid(
        pool.init_circuit(
            CircuitConfig::with_workers(1).with_pin_cpus(vec![0]),
            |_| Ok(()),
        ),
        "pin_cpus",
    );
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    assert_invalid(
        pool.init_circuit(
            CircuitConfig::with_workers(1).with_exchange_listener(listener),
            |_| Ok(()),
        ),
        "exchange_listener",
    );

    let mut cfg = CircuitConfig::with_workers(1);
    cfg.dev_tweaks.merger_threads = Some(2);
    assert_invalid(pool.init_circuit(cfg, |_| Ok(())), "merger_threads");

    let mut cfg = CircuitConfig::with_workers(1);
    cfg.dev_tweaks.buffer_cache_strategy = Some(BufferCacheStrategy::S3Fifo);
    assert_invalid(pool.init_circuit(cfg, |_| Ok(())), "buffer_cache_strategy");

    let mut cfg = CircuitConfig::with_workers(1);
    cfg.dev_tweaks.buffer_max_buckets = Some(4);
    assert_invalid(pool.init_circuit(cfg, |_| Ok(())), "buffer_max_buckets");

    let mut cfg = CircuitConfig::with_workers(1);
    cfg.dev_tweaks.buffer_cache_allocation_strategy =
        Some(BufferCacheAllocationStrategy::SharedPerWorkerPair);
    assert_invalid(
        pool.init_circuit(cfg, |_| Ok(())),
        "buffer_cache_allocation_strategy",
    );

    let mut cfg = CircuitConfig::with_workers(1);
    cfg.dev_tweaks.fbuf_slab_size_per_class = Some(ConfigSize::from_bytes(64 * 1024));
    assert_invalid(
        pool.init_circuit(cfg, |_| Ok(())),
        "fbuf_slab_size_per_class",
    );

    let mut cfg = CircuitConfig::with_workers(1);
    cfg.dev_tweaks.adaptive_bloom_filter = Some(true);
    assert_invalid(pool.init_circuit(cfg, |_| Ok(())), "adaptive_bloom_filter");

    let cache_dir = temp.path().join("cache-size");
    std::fs::create_dir_all(&cache_dir).unwrap();
    let storage_with_cache = CircuitStorageConfig::for_config(
        StorageConfig {
            path: cache_dir.to_string_lossy().into_owned(),
            cache: Default::default(),
        },
        StorageOptions {
            cache_size: Some(ConfigSize::from_bytes(1024 * 1024)),
            ..Default::default()
        },
    )
    .unwrap();
    assert_invalid(
        pool.init_circuit(
            CircuitConfig::with_workers(1).with_storage(Some(storage_with_cache)),
            |_| Ok(()),
        ),
        "storage.options.cache_size",
    );

    // Unsupported operations: persistence, checkpoint restore, deferred restore.
    let mut persistent = CircuitConfig::with_workers(1);
    persistent.mode = Mode::Persistent;
    assert_unsupported(
        pool.init_circuit(persistent, |_| Ok(())),
        "Mode::Persistent",
    );

    let ckpt_dir = temp.path().join("ckpt");
    std::fs::create_dir_all(&ckpt_dir).unwrap();
    assert_unsupported(
        pool.init_circuit(
            CircuitConfig::with_workers(1).with_storage(Some(
                storage(&ckpt_dir).with_init_checkpoint(Some(uuid::Uuid::nil())),
            )),
            |_| Ok(()),
        ),
        "init_checkpoint",
    );
    assert_unsupported(
        pool.init_circuit(
            CircuitConfig::with_workers(1)
                .with_storage(Some(storage(&ckpt_dir).with_defer_restore(true))),
            |_| Ok(()),
        ),
        "defer_restore",
    );

    assert_eq!(pool.stats().registered_circuits, 0);
    let (mut query, _) = pooled_circuit(&pool, CircuitConfig::with_workers(1));
    futures::executor::block_on(query.transaction()).unwrap();
}

#[test]
fn constructor_and_execution_errors_leave_peers_alive() {
    let pool = pool(1);
    let (mut good, (good_input, good_output)) =
        pooled_circuit(&pool, CircuitConfig::with_workers(1));
    assert_eq!(pool.stats().registered_circuits, 1);

    let result = pool.init_circuit(
        CircuitConfig::with_workers(1),
        |_| -> Result<(), anyhow::Error> { anyhow::bail!("constructor failed") },
    );
    assert!(result.is_err());
    assert_eq!(pool.stats().registered_circuits, 1);

    // Existing peer still works after a peer constructor error.
    good_input.push(1, 1);
    futures::executor::block_on(good.transaction()).unwrap();
    assert_eq!(good_output.consolidate(), zset! { 1 => 1 });

    let (mut bad, _) = pooled_circuit(&pool, CircuitConfig::with_workers(1));
    assert_eq!(pool.stats().registered_circuits, 2);
    // A step outside a transaction is a scheduler error.
    assert!(matches!(
        futures::executor::block_on(bad.step()),
        Err(dbsp::Error::Scheduler(
            dbsp::SchedulerError::StepWithoutTransaction
        ))
    ));
    // Subsequent commands on the killed circuit report Terminated.
    assert!(matches!(
        futures::executor::block_on(bad.transaction()),
        Err(dbsp::Error::Runtime(dbsp::RuntimeError::Terminated))
    ));
    good_input.push(2, 1);
    futures::executor::block_on(good.transaction()).unwrap();
    assert_eq!(good_output.consolidate(), zset! { 2 => 1 });
    assert_eq!(pool.stats().registered_circuits, 1);
}

/// A fatal command error kills the circuit's runtime; the accumulated
/// execution time must survive that rather than resetting to zero.
#[test]
fn runtime_elapsed_survives_fatal_command_error() {
    let pool = pool(1);
    let (mut query, (input, _output)) = pooled_circuit(&pool, CircuitConfig::with_workers(1));
    input.push(1, 1);
    futures::executor::block_on(query.transaction()).unwrap();
    let elapsed = query.runtime_elapsed();
    assert!(elapsed > Duration::ZERO);

    // A step outside a transaction is fatal and kills the circuit.
    assert!(futures::executor::block_on(query.step()).is_err());
    // Accumulated execution time survives the fatal error without resetting.
    assert!(query.runtime_elapsed() >= elapsed);

    drop(query);
    pool.shutdown().unwrap();
}

#[test]
fn drop_one_circuit_and_shutdown_pool() {
    let pool = pool(1);
    let (one, _) = pooled_circuit(&pool, CircuitConfig::with_workers(1));
    let (mut two, _) = pooled_circuit(&pool, CircuitConfig::with_workers(1));
    drop(one);
    futures::executor::block_on(two.transaction()).unwrap();
    pool.shutdown().unwrap();
    assert!(futures::executor::block_on(two.transaction()).is_err());
    assert!(
        pool.init_circuit(CircuitConfig::with_workers(1), |_| Ok(()))
            .is_err()
    );
    pool.shutdown().unwrap();
    assert_eq!(pool.stats().registered_circuits, 0);
}

#[test]
fn dropped_async_future_is_drained_before_next_transaction() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let pool = pool(1);
    let (entered_tx, entered_rx) = crossbeam::channel::bounded(1);
    let (release_tx, release_rx) = crossbeam::channel::bounded(1);
    let block_once = Arc::new(AtomicBool::new(true));
    let (mut query, (input, output)) = pool
        .init_circuit(CircuitConfig::with_workers(1), move |c| {
            let (stream, input) = c.add_input_zset::<u64>();
            let distinct = stream.distinct();
            distinct.inspect(move |_| {
                if block_once.swap(false, Ordering::SeqCst) {
                    entered_tx.send(()).unwrap();
                    release_rx.recv_timeout(Duration::from_secs(30)).unwrap();
                }
            });
            Ok((input, distinct.output()))
        })
        .unwrap();

    input.push(1, 1);
    // The operator blocks on `release_rx`, so `now_or_never()` is guaranteed
    // to drop the future while the transaction is still in flight.
    assert!(query.transaction().now_or_never().is_none());
    entered_rx.recv_timeout(Duration::from_secs(30)).unwrap();
    release_tx.send(()).unwrap();

    // The first transaction remains pending and completes in FIFO order before
    // subsequent commands run.
    futures::executor::block_on(query.commit_progress()).unwrap();
    assert_eq!(output.consolidate(), zset! {1 => 1});
    input.push(2, 1);
    futures::executor::block_on(query.transaction()).unwrap();
    assert_eq!(output.consolidate(), zset! {2 => 1});
}

#[test]
fn foreground_panic_stops_pool_and_wakes_async_callers() {
    let pool = pool(1);
    let (mut bad, _) = pool
        .init_circuit(CircuitConfig::with_workers(1), |c| {
            let (stream, input) = c.add_input_zset::<u64>();
            stream.inspect(|_| panic!("injected operator panic"));
            Ok(input)
        })
        .unwrap();
    let (mut good, _) = pooled_circuit(&pool, CircuitConfig::with_workers(1));
    futures::executor::block_on(async {
        let (bad, good) = futures::join!(bad.transaction(), good.transaction());
        assert!(
            matches!(
                bad,
                Err(dbsp::Error::Runtime(dbsp::RuntimeError::WorkerPanic { .. }))
            ),
            "expected WorkerPanic for panicking circuit, got {bad:?}"
        );
        assert!(
            matches!(
                good,
                Err(dbsp::Error::Runtime(dbsp::RuntimeError::WorkerPanic { .. }))
            ),
            "expected WorkerPanic for peer circuit, got {good:?}"
        );
    });
    pool.shutdown().unwrap();
}

/// A waiter must fail once a peer's panic fails the pool, even if the pool
/// thread that owns the command's circuit is busy and so can neither reply nor
/// drop the reply channel. Only the pool's panic signal can end that wait.
#[test]
fn foreground_panic_wakes_waiters_of_busy_circuits() {
    let pool = pool(2);
    let (entered_sender, entered_receiver) = std::sync::mpsc::channel();
    let (release_sender, release_receiver) = std::sync::mpsc::channel::<()>();
    let release_receiver = Arc::new(Mutex::new(release_receiver));
    // Registered first, so it runs on the first pool thread and the panicking
    // circuit on the second.
    let (mut busy, _) = pool
        .init_circuit(CircuitConfig::with_workers(1), move |c| {
            let (stream, input) = c.add_input_zset::<u64>();
            stream.inspect(move |_| {
                let _ = entered_sender.send(());
                // Blocks the pool thread until the test releases it.
                let _ = release_receiver.lock().unwrap().recv();
            });
            Ok(input)
        })
        .unwrap();
    let (mut bad, _) = pool
        .init_circuit(CircuitConfig::with_workers(1), |c| {
            let (stream, input) = c.add_input_zset::<u64>();
            stream.inspect(|_| panic!("injected operator panic"));
            Ok(input)
        })
        .unwrap();

    futures::executor::block_on(busy.start_transaction()).unwrap();
    // Step on another thread, so that a hang fails the test instead of
    // stalling it forever.
    let (result_sender, result_receiver) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _ = result_sender.send(futures::executor::block_on(busy.step()));
    });
    entered_receiver
        .recv_timeout(Duration::from_secs(30))
        .expect("the busy circuit's operator never ran");

    assert!(futures::executor::block_on(bad.transaction()).is_err());
    let result = result_receiver
        .recv_timeout(Duration::from_secs(30))
        .expect("a step hung after a peer's panic failed the pool");
    assert!(
        matches!(
            result,
            Err(dbsp::Error::Runtime(dbsp::RuntimeError::WorkerPanic { .. }))
        ),
        "expected WorkerPanic, got {result:?}"
    );

    // Let the busy operator return, so that shutdown can join its thread.
    drop(release_sender);
    pool.shutdown().unwrap();
}

fn storage(path: &std::path::Path) -> CircuitStorageConfig {
    CircuitStorageConfig::for_config(
        StorageConfig {
            path: path.to_string_lossy().into_owned(),
            cache: Default::default(),
        },
        StorageOptions {
            min_spill_size: Some(feldera_types::size::ConfigSize::ZERO),
            min_step_spill_size: Some(feldera_types::size::ConfigSize::ZERO),
            ..Default::default()
        },
    )
    .unwrap()
}

fn has_spill_files(dir: &std::path::Path) -> bool {
    std::fs::read_dir(dir)
        .unwrap()
        .filter_map(Result::ok)
        .any(|entry| entry.path().extension().is_some_and(|ext| ext == "feldera"))
}

#[test]
fn shared_mergers_spill_independent_circuits() {
    let temp = tempfile::tempdir().unwrap();
    let pool = pool(2);
    let paths: Vec<_> = (0..4)
        .map(|id| {
            let path = temp.path().join(format!("circuit-{id}"));
            std::fs::create_dir_all(&path).unwrap();
            path
        })
        .collect();
    let mut queries = paths
        .iter()
        .map(|path| {
            pooled_circuit(
                &pool,
                CircuitConfig::with_workers(1).with_storage(Some(storage(path))),
            )
        })
        .collect::<Vec<_>>();
    for round in 0..24 {
        for (id, (_, (input, _))) in queries.iter_mut().enumerate() {
            input.push(id as u64 * 1000 + round, 1);
        }
        futures::executor::block_on(async {
            for result in join_all(queries.iter_mut().map(|(h, _)| h.transaction())).await {
                result.unwrap();
            }
        });
        for (id, (_, (_, output))) in queries.iter().enumerate() {
            assert_eq!(output.consolidate(), zset! {id as u64 * 1000 + round => 1});
        }
    }
    for (id, (h, _)) in queries.iter_mut().enumerate() {
        futures::executor::block_on(h.start_compaction()).unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        while !futures::executor::block_on(h.is_compaction_complete()).unwrap() {
            assert!(std::time::Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(
            has_spill_files(&paths[id]),
            "expected circuit-{id} to spill .feldera files to disk"
        );
        let profile = futures::executor::block_on(h.retrieve_profile()).unwrap();
        assert!(
            profile.total_storage_size().unwrap().bytes > 0,
            "expected circuit-{id} to report nonzero spine storage size"
        );
    }
    drop(queries.remove(0));
    for (h, _) in &mut queries {
        futures::executor::block_on(h.transaction()).unwrap();
    }
    drop(queries);
    assert_eq!(pool.stats().registered_circuits, 0);
    pool.shutdown().unwrap();
}

#[test]
fn transactions_yield_between_steps_but_not_inside_a_step() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let pool = pool(1);
    let events = Arc::new(Mutex::new(Vec::new()));
    let (entered, entry) = crossbeam::channel::bounded(1);
    let (release, released) = crossbeam::channel::bounded(1);
    let once = Arc::new(AtomicBool::new(false));
    let a_events = events.clone();
    let (mut a, input) = pool
        .init_circuit(
            CircuitConfig::with_workers(1).with_splitter_chunk_size_records(1),
            move |c| {
                let (stream, input) = c.add_input_zset::<u64>();
                let indexed = stream.map_index(|x| (0u64, *x));
                let joined = indexed.join(&indexed, |_, left, right| (*left, *right));
                joined.inspect(move |_| {
                    a_events.lock().unwrap().push('A');
                    if !once.swap(true, Ordering::SeqCst) {
                        entered.send(()).unwrap();
                        released.recv_timeout(Duration::from_secs(30)).unwrap();
                    }
                });
                Ok(input)
            },
        )
        .unwrap();
    let b_events = events.clone();
    let (mut b, _) = pool
        .init_circuit(CircuitConfig::with_workers(1), move |c| {
            let (stream, input) = c.add_input_zset::<u64>();
            stream.inspect(move |_| b_events.lock().unwrap().push('B'));
            Ok(input)
        })
        .unwrap();
    input.append(&mut (0..16).map(|x| Tup2(x, 1)).collect());
    assert!(a.transaction().now_or_never().is_none());
    entry.recv_timeout(Duration::from_secs(30)).unwrap();
    assert!(b.transaction().now_or_never().is_none());
    assert_eq!(*events.lock().unwrap(), vec!['A']);
    release.send(()).unwrap();
    // Administrative commands run in FIFO order behind transactions whose futures were dropped.
    futures::executor::block_on(a.commit_progress()).unwrap();
    futures::executor::block_on(b.commit_progress()).unwrap();
    let events = events.lock().unwrap();
    let b_index = events.iter().position(|event| *event == 'B').unwrap();
    assert!(b_index > 0);
    assert!(
        events[b_index + 1..].contains(&'A'),
        "expected A to resume after B: {events:?}"
    );
}

#[test]
fn distinct_pool_threads_run_concurrently() {
    let pool = pool(2);
    let barrier = Arc::new(std::sync::Barrier::new(2));
    let mut handles = Vec::new();
    for _ in 0..2 {
        let barrier = barrier.clone();
        let (handle, _) = pool
            .init_circuit(CircuitConfig::with_workers(1), move |c| {
                let (stream, input) = c.add_input_zset::<u64>();
                stream.inspect(move |_| {
                    barrier.wait();
                });
                Ok(input)
            })
            .unwrap();
        handles.push(handle);
    }
    futures::executor::block_on(async {
        for result in join_all(handles.iter_mut().map(DBSPAsyncHandle::transaction)).await {
            result.unwrap();
        }
    });
}

#[test]
fn transactions_can_run_inside_an_executor() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let pool = pool(1);
    let (mut dedicated, _) = dedicated_circuit(CircuitConfig::with_workers(1));
    rt.block_on(async {
        let (mut pooled, _) = pooled_circuit(&pool, CircuitConfig::with_workers(1));
        dedicated.transaction().unwrap();
        pooled.transaction().await.unwrap();
        drop(pooled);
        pool.shutdown().unwrap();
    });
    drop(dedicated);
}

#[test]
fn async_profile_matches_blocking_profile() {
    use dbsp::circuit::metadata::STATE_RECORDS_COUNT;

    let pool = pool(1);
    let (mut sync_query, (sync_input, _)) = dedicated_circuit(CircuitConfig::with_workers(1));
    let (mut async_query, (async_input, _)) = pooled_circuit(&pool, CircuitConfig::with_workers(1));
    sync_input.append(&mut vec![Tup2(1, 1), Tup2(2, 1), Tup2(3, 1)]);
    async_input.append(&mut vec![Tup2(1, 1), Tup2(2, 1), Tup2(3, 1)]);
    sync_query.transaction().unwrap();
    futures::executor::block_on(async_query.transaction()).unwrap();
    let blocking = sync_query.retrieve_profile().unwrap();
    let pooled = futures::executor::block_on(async_query.retrieve_profile()).unwrap();
    assert_eq!(
        pooled
            .attribute_total_as_count(&STATE_RECORDS_COUNT)
            .unwrap(),
        blocking
            .attribute_total_as_count(&STATE_RECORDS_COUNT)
            .unwrap()
    );
    assert!(
        pooled
            .attribute_total_as_count(&STATE_RECORDS_COUNT)
            .unwrap()
            > 0
    );
    assert!(pooled.total_used_bytes().unwrap().bytes > 0);
    drop(sync_query);
    drop(async_query);
    pool.shutdown().unwrap();
}

#[test]
fn constructor_panic_and_repeated_registration_release_resources() {
    let pool = pool(1);
    for _ in 0..20 {
        let (handle, _) = pooled_circuit(&pool, CircuitConfig::with_workers(1));
        drop(handle);
    }
    assert_eq!(pool.stats().registered_circuits, 0);
    let result = pool.init_circuit(
        CircuitConfig::with_workers(1),
        |c| -> Result<(), anyhow::Error> {
            let (stream, _) = c.add_input_zset::<u64>();
            stream.distinct();
            panic!("injected constructor panic");
        },
    );
    assert!(result.is_err());
    pool.shutdown().unwrap();
    assert_eq!(pool.stats().registered_circuits, 0);
}

#[test]
fn shutdown_releases_queued_registrations() {
    let pool = pool(1);
    let (entered, entry) = crossbeam::channel::bounded(1);
    let (release, released) = crossbeam::channel::bounded(1);
    let first_pool = pool.clone();
    let first = std::thread::spawn(move || {
        first_pool.init_circuit(CircuitConfig::with_workers(1), move |_| {
            entered.send(()).unwrap();
            released.recv_timeout(Duration::from_secs(30)).unwrap();
            Ok(())
        })
    });
    entry.recv_timeout(Duration::from_secs(30)).unwrap();
    let second_pool = pool.clone();
    let (finished, finish) = crossbeam::channel::bounded(1);
    let second = std::thread::spawn(move || {
        let result = second_pool.init_circuit(CircuitConfig::with_workers(1), |_| Ok(()));
        finished.send(result.map(|_| ())).unwrap();
    });
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while pool.stats().registered_circuits < 2 {
        assert!(std::time::Instant::now() < deadline);
        std::thread::yield_now();
    }
    let shutdown_pool = pool.clone();
    let shutdown = std::thread::spawn(move || shutdown_pool.shutdown().unwrap());
    let second_res = finish.recv_timeout(Duration::from_secs(30)).unwrap();
    assert!(
        matches!(
            second_res,
            Err(dbsp::Error::Runtime(dbsp::RuntimeError::Terminated))
        ),
        "expected queued registration to fail with Terminated, got {second_res:?}"
    );
    release.send(()).unwrap();
    let first_res = first.join().unwrap().map(|_| ());
    assert!(
        matches!(
            first_res,
            Err(dbsp::Error::Runtime(dbsp::RuntimeError::Terminated))
        ),
        "expected in-flight registration interrupted by shutdown to fail with Terminated, got {first_res:?}"
    );
    second.join().unwrap();
    shutdown.join().unwrap();
    assert_eq!(pool.stats().registered_circuits, 0);
}

#[test]
fn dropping_a_peer_from_a_pool_worker_panics() {
    let pool = pool(1);
    let (mut peer, (input, _)) = pooled_circuit(&pool, CircuitConfig::with_workers(1));
    input.push(1, 1);
    futures::executor::block_on(peer.transaction()).unwrap();
    let peer = Arc::new(Mutex::new(Some(peer)));
    let (mut owner, _) = pool
        .init_circuit(CircuitConfig::with_workers(1), move |c| {
            let (stream, input) = c.add_input_zset::<u64>();
            stream.inspect(move |_| {
                drop(peer.lock().unwrap().take());
            });
            Ok(input)
        })
        .unwrap();
    let err = futures::executor::block_on(owner.transaction()).unwrap_err();
    assert!(matches!(
        err,
        dbsp::Error::Runtime(dbsp::RuntimeError::WorkerPanic { .. })
    ));
    pool.shutdown().unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn last_owner_can_be_dropped_from_an_async_executor() {
    let pool = pool(1);
    let (mut query, _) = pooled_circuit(&pool, CircuitConfig::with_workers(1));
    drop(pool);
    query.transaction().await.unwrap();
    drop(query);
}

#[test]
fn concurrent_shutdown_callers_wait_for_workers() {
    let pool = pool(1);
    let (entered, entry) = crossbeam::channel::bounded(1);
    let (release, released) = crossbeam::channel::bounded(1);
    let (mut query, _) = pool
        .init_circuit(CircuitConfig::with_workers(1), move |c| {
            let (stream, input) = c.add_input_zset::<u64>();
            stream.inspect(move |_| {
                entered.send(()).unwrap();
                released.recv_timeout(Duration::from_secs(30)).unwrap();
            });
            Ok(input)
        })
        .unwrap();
    let cancellation = query.runtime().cancellation_token();
    let transaction = std::thread::spawn(move || futures::executor::block_on(query.transaction()));
    entry.recv_timeout(Duration::from_secs(30)).unwrap();
    let first_pool = pool.clone();
    let first = std::thread::spawn(move || first_pool.shutdown().unwrap());
    futures::executor::block_on(cancellation.cancelled());
    let (started, start) = crossbeam::channel::bounded(1);
    let (finished, finish) = crossbeam::channel::bounded(1);
    let second = std::thread::spawn(move || {
        started.send(()).unwrap();
        pool.shutdown().unwrap();
        finished.send(()).unwrap();
    });
    start.recv_timeout(Duration::from_secs(30)).unwrap();
    let returned_early = finish.recv_timeout(Duration::from_millis(100)).is_ok();
    release.send(()).unwrap();
    first.join().unwrap();
    second.join().unwrap();
    assert!(transaction.join().unwrap().is_err());
    assert!(
        !returned_early,
        "shutdown returned before the worker exited"
    );
}

#[test]
fn dropped_retrieve_profile_async_does_not_corrupt_or_deadlock() {
    let pool = pool(1);
    let (entered_tx, entered_rx) = crossbeam::channel::bounded(1);
    let (release_tx, release_rx) = crossbeam::channel::bounded(1);
    let (mut blocker, _) = pool
        .init_circuit(CircuitConfig::with_workers(1), move |c| {
            let (stream, input) = c.add_input_zset::<u64>();
            stream.inspect(move |_| {
                entered_tx.send(()).unwrap();
                release_rx.recv_timeout(Duration::from_secs(30)).unwrap();
            });
            Ok(input)
        })
        .unwrap();
    let (mut query, (input, output)) = pooled_circuit(&pool, CircuitConfig::with_workers(1));
    input.push(10, 1);
    futures::executor::block_on(query.transaction()).unwrap();
    assert_eq!(output.consolidate(), zset! {10 => 1});

    // Pin the sole pool worker so every `retrieve_profile()` future is
    // deterministically dropped while queued rather than racing completion.
    assert!(blocker.transaction().now_or_never().is_none());
    entered_rx.recv_timeout(Duration::from_secs(30)).unwrap();

    // Drop several async profile requests mid-flight; none may block the pool
    // worker or leave stale responses for subsequent commands.
    for _ in 0..8 {
        assert!(query.retrieve_profile().now_or_never().is_none());
    }

    release_tx.send(()).unwrap();
    futures::executor::block_on(blocker.commit_progress()).unwrap();

    input.push(20, 1);
    futures::executor::block_on(query.transaction()).unwrap();
    assert_eq!(output.consolidate(), zset! {20 => 1});

    let profile = futures::executor::block_on(query.retrieve_profile()).unwrap();
    assert!(profile.total_used_bytes().is_ok());

    drop(blocker);
    drop(query);
    pool.shutdown().unwrap();
}

#[test]
fn pooled_circuit_joins_aux_threads_and_rejects_after_kill() {
    use crossbeam::sync::Parker;
    use std::sync::atomic::{AtomicBool, Ordering};

    let pool = pool(1);
    let (query, _) = pooled_circuit(&pool, CircuitConfig::with_workers(1));
    let runtime = query.runtime().clone();
    let exited = Arc::new(AtomicBool::new(false));
    let exited_clone = exited.clone();
    let (started_tx, started_rx) = crossbeam::channel::bounded(1);
    runtime
        .spawn_aux_thread("pooled-aux-test", Parker::new(), move |parker| {
            let _ = started_tx.send(());
            while !Runtime::kill_in_progress() {
                parker.park();
            }
            exited_clone.store(true, Ordering::SeqCst);
        })
        .unwrap();
    started_rx.recv_timeout(Duration::from_secs(10)).unwrap();

    // Dropping the circuit must unpark and join its auxiliary thread.
    drop(query);
    assert!(
        exited.load(Ordering::SeqCst),
        "pooled circuit aux thread was not joined on drop"
    );

    // After pool shutdown, spawning an aux thread must fail with Killed.
    let (query2, _) = pooled_circuit(&pool, CircuitConfig::with_workers(1));
    let runtime2 = query2.runtime().clone();
    pool.shutdown().unwrap();
    assert!(matches!(
        runtime2.spawn_aux_thread("late-aux", Parker::new(), |_| {}),
        Err(dbsp::SchedulerError::Killed)
    ));
}

#[test]
fn pool_config_knobs_and_persistent_mode_validation() {
    use dbsp::circuit::Mode;
    use feldera_types::config::dev_tweaks::{BufferCacheAllocationStrategy, BufferCacheStrategy};
    use feldera_types::size::ConfigSize;

    let pool = RuntimePool::start(
        PoolConfig::with_threads(2)
            .with_merger_threads(1)
            .with_cache_mib(8)
            .with_reserved_memory_bytes(1024 * 1024)
            .with_buffer_cache_strategy(BufferCacheStrategy::S3Fifo)
            .with_buffer_max_buckets(4)
            .with_buffer_cache_allocation_strategy(
                BufferCacheAllocationStrategy::SharedPerWorkerPair,
            )
            .with_fbuf_slab_size_per_class(ConfigSize::from_bytes(64 * 1024))
            .with_adaptive_bloom_filter(true),
    )
    .unwrap();

    // Persistent mode and per-circuit adaptive_bloom_filter must be rejected.
    let mut persistent = CircuitConfig::with_workers(1);
    persistent.mode = Mode::Persistent;
    assert!(matches!(
        pool.init_circuit(persistent, |_| Ok(())),
        Err(dbsp::Error::Runtime(
            dbsp::RuntimeError::UnsupportedPoolOperation(_)
        ))
    ));

    let mut per_circuit_bloom = CircuitConfig::with_workers(1);
    per_circuit_bloom.dev_tweaks.adaptive_bloom_filter = Some(true);
    assert!(matches!(
        pool.init_circuit(per_circuit_bloom, |_| Ok(())),
        Err(dbsp::Error::Runtime(dbsp::RuntimeError::InvalidPoolConfig(
            _
        )))
    ));

    // Pooled circuit inherits the pool's shared adaptive Bloom filter manager.
    let (mut query, _) = pooled_circuit(&pool, CircuitConfig::with_workers(1));
    assert!(query.runtime().bloom_filter_max_modules().is_some());
    futures::executor::block_on(query.transaction()).unwrap();
    drop(query);
    pool.shutdown().unwrap();
}

#[test]
fn constructor_panic_returns_worker_panic_info() {
    let pool = pool(1);
    let result = pool.init_circuit(
        CircuitConfig::with_workers(1),
        |_| -> Result<(), anyhow::Error> {
            panic!("constructor boom");
        },
    );
    match result {
        Err(dbsp::Error::Runtime(dbsp::RuntimeError::WorkerPanic { panic_info })) => {
            assert!(
                !panic_info.is_empty(),
                "expected recorded panic_info on constructor panic"
            );
            assert!(
                panic_info
                    .iter()
                    .any(|(_, _, info)| info.to_string().contains("constructor boom")),
                "expected constructor panic message, got {panic_info:?}"
            );
        }
        other => panic!("expected WorkerPanic, got {other:?}"),
    }
    pool.shutdown().unwrap();
}

#[test]
fn shutdown_from_pool_worker_returns_unsupported_error() {
    let pool = pool(1);
    let worker_pool = pool.clone();
    let shutdown_result = Arc::new(Mutex::new(None));
    let result_slot = shutdown_result.clone();
    let (mut query, _) = pool
        .init_circuit(CircuitConfig::with_workers(1), move |c| {
            let (stream, input) = c.add_input_zset::<u64>();
            stream.inspect(move |_| {
                *result_slot.lock().unwrap() = Some(worker_pool.shutdown());
            });
            Ok(input)
        })
        .unwrap();
    futures::executor::block_on(query.transaction()).unwrap();
    let res = shutdown_result.lock().unwrap().take().unwrap();
    assert!(matches!(
        res,
        Err(dbsp::Error::Runtime(
            dbsp::RuntimeError::UnsupportedPoolOperation(_)
        ))
    ));
    drop(query);
    pool.shutdown().unwrap();
}

#[test]
fn dedicated_fatal_command_error_joins_workers_and_releases_storage_lock() {
    use crossbeam::sync::Parker;
    use std::sync::atomic::{AtomicBool, Ordering};

    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("dedicated");
    std::fs::create_dir_all(&path).unwrap();

    let (mut handle, _) = dedicated_circuit(
        CircuitConfig::with_workers(1)
            .with_splitter_chunk_size_records(1)
            .with_storage(Some(storage(&path))),
    );
    let aux_exited = Arc::new(AtomicBool::new(false));
    let aux_exited_clone = aux_exited.clone();
    let (started_tx, started_rx) = crossbeam::channel::bounded(1);
    handle
        .runtime()
        .spawn_aux_thread("dedicated-aux-join-test", Parker::new(), move |parker| {
            let _ = started_tx.send(());
            while !Runtime::kill_in_progress() {
                parker.park();
            }
            // Brief sleep so kill_async (non-joining) would observe false.
            std::thread::sleep(Duration::from_millis(50));
            aux_exited_clone.store(true, Ordering::SeqCst);
        })
        .unwrap();
    started_rx.recv_timeout(Duration::from_secs(10)).unwrap();

    // Stepping outside a transaction fails with a fatal scheduler error and
    // must join workers and aux threads (rather than detaching them via
    // kill_async) so the storage directory lock is released immediately.
    assert!(matches!(
        handle.step(),
        Err(dbsp::Error::Scheduler(
            dbsp::SchedulerError::StepWithoutTransaction
        ))
    ));
    assert!(
        aux_exited.load(Ordering::SeqCst),
        "dedicated fatal error returned without joining aux threads"
    );
    drop(handle);

    // Reopening the same storage directory succeeds immediately only if the
    // previous runtime's worker threads and storage lock were cleanly released.
    let (mut reopened, _) =
        dedicated_circuit(CircuitConfig::with_workers(1).with_storage(Some(storage(&path))));
    reopened.transaction().unwrap();
    reopened.kill().unwrap();
}

#[test]
fn output_handle_outliving_spilled_pooled_circuit_does_not_deadlock() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("spilled");
    std::fs::create_dir_all(&path).unwrap();
    let pool = pool(1);

    let (mut query, (input, output)) = pool
        .init_circuit(
            CircuitConfig::with_workers(1).with_storage(Some(storage(&path))),
            |c| {
                let (stream, input) = c.add_input_zset::<u64>();
                Ok((input, stream.distinct().accumulate_output()))
            },
        )
        .unwrap();
    for i in 0..16 {
        input.push(i, 1);
        futures::executor::block_on(query.transaction()).unwrap();
    }
    assert!(
        has_spill_files(&path),
        "expected spilled .feldera files in {path:?}"
    );
    let profile = futures::executor::block_on(query.retrieve_profile()).unwrap();
    assert!(profile.total_storage_size().unwrap().bytes > 0);
    // Keep `output` alive across circuit drop and pool shutdown.
    drop(query);
    pool.shutdown().unwrap();
    let consolidated = output.concat().consolidate();
    assert_eq!(consolidated, zset! { 15 => 1 });
}

#[test]
fn cpu_profiler_runtime_idle_is_isolated_across_pooled_circuits() {
    use dbsp::circuit::GlobalNodeId;
    use dbsp::circuit::metadata::{
        CIRCUIT_WAIT_BY_REASON_SECONDS, CIRCUIT_WAIT_TIME_SECONDS, MetaItem,
    };
    use dbsp::profile::{BlockingFor, ParkReason};
    use std::sync::atomic::{AtomicBool, Ordering};

    let wait_total = |profile: &dbsp::profile::DbspProfile| -> Duration {
        match profile.worker_profiles[0]
            .get_node_profile(&GlobalNodeId::root())
            .and_then(|meta| meta.get(CIRCUIT_WAIT_TIME_SECONDS))
        {
            Some(MetaItem::Duration(d)) => d,
            other => panic!("expected duration for circuit_wait_time_seconds, got {other:?}"),
        }
    };
    let wait_for_reason = |profile: &dbsp::profile::DbspProfile, reason: ParkReason| -> Duration {
        profile.worker_profiles[0]
            .get_node_profile(&GlobalNodeId::root())
            .unwrap()
            .readings(&CIRCUIT_WAIT_BY_REASON_SECONDS)
            .find_map(|(labels, item)| {
                let is_reason = labels
                    .iter()
                    .any(|(k, v)| k == "reason" && v == reason.name());
                match (is_reason, item) {
                    (true, MetaItem::Duration(d)) => Some(*d),
                    _ => None,
                }
            })
            .unwrap_or(Duration::ZERO)
    };

    let pool = pool(1);
    let first_should_block = Arc::new(AtomicBool::new(false));
    let first_flag = first_should_block.clone();
    let (mut first, in1) = pool
        .init_circuit(CircuitConfig::with_workers(1), move |c| {
            let (stream, input) = c.add_input_zset::<u64>();
            stream.distinct().inspect(move |_| {
                if first_flag.load(Ordering::SeqCst) {
                    let _guard = BlockingFor::new(ParkReason::StorageRead);
                    std::thread::sleep(Duration::from_millis(20));
                }
            });
            Ok(input)
        })
        .unwrap();
    let (mut second, in2) = pool
        .init_circuit(CircuitConfig::with_workers(1), |c| {
            let (stream, input) = c.add_input_zset::<u64>();
            stream.distinct().inspect(|_| {
                let _guard = BlockingFor::new(ParkReason::StorageWrite);
                std::thread::sleep(Duration::from_millis(20));
            });
            Ok(input)
        })
        .unwrap();
    futures::executor::block_on(first.enable_cpu_profiler()).unwrap();
    futures::executor::block_on(second.enable_cpu_profiler()).unwrap();

    // Run `first` without blocking, then `second` with a StorageWrite block.
    in1.push(1, 1);
    futures::executor::block_on(first.transaction()).unwrap();
    in2.push(2, 1);
    futures::executor::block_on(second.transaction()).unwrap();

    let second_profile = futures::executor::block_on(second.retrieve_profile()).unwrap();
    assert!(wait_total(&second_profile) > Duration::ZERO);
    assert!(wait_for_reason(&second_profile, ParkReason::StorageWrite) > Duration::ZERO);

    // `second`'s wait time must not leak into `first`.
    let first_before = futures::executor::block_on(first.retrieve_profile()).unwrap();
    assert_eq!(wait_total(&first_before), Duration::ZERO);
    assert_eq!(
        wait_for_reason(&first_before, ParkReason::StorageWrite),
        Duration::ZERO
    );

    // Drop the most recently constructed circuit, then trigger a StorageRead
    // block in `first`; its context switch must still install its own
    // RuntimeIdle and charge StorageRead exclusively to `first`.
    drop(second);
    first_should_block.store(true, Ordering::SeqCst);
    in1.push(3, 1);
    futures::executor::block_on(first.transaction()).unwrap();

    let first_after = futures::executor::block_on(first.retrieve_profile()).unwrap();
    assert!(wait_total(&first_after) > Duration::ZERO);
    assert!(wait_for_reason(&first_after, ParkReason::StorageRead) > Duration::ZERO);
    assert_eq!(
        wait_for_reason(&first_after, ParkReason::StorageWrite),
        Duration::ZERO
    );

    drop(first);
    pool.shutdown().unwrap();
}

#[test]
fn pooled_kill_and_drop_wait_for_slow_aux_thread_and_release_storage_lock() {
    use crossbeam::sync::Parker;
    use dbsp::storage::dirlock::LockedDirectory;
    use std::sync::atomic::{AtomicBool, Ordering};

    let temp = tempfile::tempdir().unwrap();
    let pool = pool(1);

    for use_kill in [true, false] {
        let path = temp.path().join(if use_kill { "kill" } else { "drop" });
        std::fs::create_dir_all(&path).unwrap();

        let (mut query, (input, _)) = pooled_circuit(
            &pool,
            CircuitConfig::with_workers(1).with_storage(Some(storage(&path))),
        );
        // Trigger a transaction so spine merger tasks are active too.
        input.push(1, 1);
        futures::executor::block_on(query.transaction()).unwrap();

        let runtime = query.runtime().clone();
        let exited = Arc::new(AtomicBool::new(false));
        let exited_clone = exited.clone();
        let (started_tx, started_rx) = crossbeam::channel::bounded(1);
        runtime
            .spawn_aux_thread("slow-pooled-aux", Parker::new(), move |parker| {
                let _ = started_tx.send(());
                while !Runtime::kill_in_progress() {
                    parker.park();
                }
                std::thread::sleep(Duration::from_millis(50));
                exited_clone.store(true, Ordering::SeqCst);
            })
            .unwrap();
        started_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        drop(runtime);

        if use_kill {
            query.kill().unwrap();
        } else {
            drop(query);
        }

        assert!(
            exited.load(Ordering::SeqCst),
            "slow aux thread had not exited when {} returned",
            if use_kill { "kill()" } else { "drop()" }
        );
        let lock = LockedDirectory::new_blocking(&path, Duration::ZERO)
            .expect("storage directory lock was still held after teardown");
        drop(lock);
    }

    pool.shutdown().unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn pooled_fatal_command_error_joins_aux_thread_and_releases_storage_lock() {
    use crossbeam::sync::Parker;
    use dbsp::storage::dirlock::LockedDirectory;
    use std::sync::atomic::{AtomicBool, Ordering};

    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("fatal-error");
    std::fs::create_dir_all(&path).unwrap();
    let pool = pool(1);

    let (mut query, (input, _)) = pooled_circuit(
        &pool,
        CircuitConfig::with_workers(1).with_storage(Some(storage(&path))),
    );
    input.push(1, 1);
    query.transaction().await.unwrap();

    let exited = Arc::new(AtomicBool::new(false));
    let exited_clone = exited.clone();
    let (started_tx, started_rx) = crossbeam::channel::bounded(1);
    query
        .runtime()
        .spawn_aux_thread("pooled-fatal-aux", Parker::new(), move |parker| {
            let _ = started_tx.send(());
            while !Runtime::kill_in_progress() {
                parker.park();
            }
            std::thread::sleep(Duration::from_millis(50));
            exited_clone.store(true, Ordering::SeqCst);
        })
        .unwrap();
    started_rx.recv_timeout(Duration::from_secs(10)).unwrap();

    // Stepping outside a transaction is a fatal command error and must finish
    // pooled cleanup (joining aux threads and releasing the storage lock) before
    // returning, even before `query` is dropped.
    assert!(matches!(
        query.step().await,
        Err(dbsp::Error::Scheduler(
            dbsp::SchedulerError::StepWithoutTransaction
        ))
    ));
    assert!(
        exited.load(Ordering::SeqCst),
        "pooled fatal error returned before aux thread exited"
    );
    assert_eq!(pool.stats().registered_circuits, 0);
    let lock = LockedDirectory::new_blocking(&path, Duration::ZERO)
        .expect("storage directory lock was still held after fatal command error");
    drop(lock);

    drop(query);
    pool.shutdown().unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn manual_multistep_transaction_commit_progress_and_pool_stats() {
    let pool = RuntimePool::start(
        PoolConfig::with_threads(1)
            .with_merger_threads(2)
            .with_cache_mib(8),
    )
    .unwrap();
    let initial = pool.stats();
    assert_eq!(initial.foreground_threads, 1);
    assert_eq!(initial.merger_threads, 2);
    assert_eq!(initial.registered_circuits, 0);
    assert_eq!(initial.completed_steps, 0);

    let (mut query, (input, output)) = pool
        .init_circuit(
            CircuitConfig::with_workers(1).with_splitter_chunk_size_records(1),
            |c| {
                let (stream, input) = c.add_input_zset::<u64>();
                let indexed = stream.map_index(|x| (0u64, *x));
                let joined = indexed.join(&indexed, |_, left, right| (*left, *right));
                Ok((input, joined.accumulate_output()))
            },
        )
        .unwrap();

    input.append(&mut (0..8).map(|x| Tup2(x, 1)).collect());
    query.start_transaction().await.unwrap();
    query.start_commit_transaction().await.unwrap();

    let mut steps = 0u64;
    let mut saw_incomplete = false;
    loop {
        let complete = query.step().await.unwrap();
        steps += 1;
        let progress = query.commit_progress().await.unwrap().summary();
        if !complete {
            saw_incomplete = true;
            assert!(
                progress.in_progress > 0 || progress.completed > 0 || progress.remaining > 0,
                "expected non-empty commit progress mid-commit: {progress:?}"
            );
        } else {
            break;
        }
    }
    assert!(saw_incomplete, "expected multi-step manual commit");
    assert!(steps > 1);
    let expected: OrdZSet<(u64, u64)> = OrdZSet::from_keys(
        (),
        (0..8)
            .flat_map(|x| (0..8).map(move |y| Tup2((x, y), 1)))
            .collect(),
    );
    assert_eq!(output.concat().consolidate(), expected);

    // Queue a peer behind a blocked circuit to verify queue_time accounting.
    let (entered_tx, entered_rx) = crossbeam::channel::bounded(1);
    let (release_tx, release_rx) = crossbeam::channel::bounded(1);
    let (mut blocker, _) = pool
        .init_circuit(CircuitConfig::with_workers(1), move |c| {
            let (stream, input) = c.add_input_zset::<u64>();
            stream.inspect(move |_| {
                entered_tx.send(()).unwrap();
                release_rx.recv_timeout(Duration::from_secs(30)).unwrap();
            });
            Ok(input)
        })
        .unwrap();
    assert!(blocker.transaction().now_or_never().is_none());
    entered_rx.recv_timeout(Duration::from_secs(30)).unwrap();
    {
        let queued_tx = query.transaction();
        futures::pin_mut!(queued_tx);
        assert!(queued_tx.as_mut().now_or_never().is_none());
        std::thread::sleep(Duration::from_millis(10));
        release_tx.send(()).unwrap();
        queued_tx.await.unwrap();
    }
    blocker.commit_progress().await.unwrap();

    let stats = pool.stats();
    assert_eq!(stats.registered_circuits, 2);
    assert!(stats.completed_steps >= steps + 2);
    assert!(stats.execution_time > Duration::ZERO);
    assert!(stats.queue_time > Duration::ZERO);

    drop(blocker);
    drop(query);
    pool.shutdown().unwrap();
}

#[test]
fn async_handle_admin_commands_and_pool_memory_limit() {
    let (dedicated, _) = dedicated_circuit(CircuitConfig::with_workers(1));
    let dedicated_fingerprint = dedicated.fingerprint();
    drop(dedicated);

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let pool = pool(1);
        let (mut pooled, (input, output)) = pooled_circuit(&pool, CircuitConfig::with_workers(1));

        assert_eq!(pooled.fingerprint(), dedicated_fingerprint);
        let lir = pooled.lir().await.unwrap();
        assert!(!lir.nodes.is_empty());

        pooled.set_auto_rebalance(false).await.unwrap();
        pooled.rebalance().await.unwrap();
        pooled.set_auto_rebalance(true).await.unwrap();
        pool.set_memory_limit(Some(512 * 1024 * 1024), None);

        input.push(42, 1);
        pooled.transaction().await.unwrap();
        assert_eq!(output.consolidate(), zset! { 42 => 1 });

        drop(pooled);
        pool.shutdown().unwrap();
    });
}

#[test]
fn pool_reentrancy_from_worker_returns_unsupported_error() {
    let pool = pool(1);
    let (peer, (peer_in, peer_out)) = pooled_circuit(&pool, CircuitConfig::with_workers(1));
    let peer_slot = Arc::new(Mutex::new(Some(peer)));
    let worker_peer = peer_slot.clone();
    let worker_pool = pool.clone();
    let init_result = Arc::new(Mutex::new(None));
    let init_slot = init_result.clone();
    let cmd_result = Arc::new(Mutex::new(None));
    let cmd_slot = cmd_result.clone();

    let (mut owner, _) = pool
        .init_circuit(CircuitConfig::with_workers(1), move |c| {
            let (stream, input) = c.add_input_zset::<u64>();
            stream.inspect(move |_| {
                *init_slot.lock().unwrap() = Some(
                    worker_pool
                        .init_circuit(CircuitConfig::with_workers(1), |_| Ok(()))
                        .map(|_| ()),
                );
                let mut guard = worker_peer.lock().unwrap();
                if let Some(peer) = guard.as_mut() {
                    *cmd_slot.lock().unwrap() =
                        Some(futures::executor::block_on(peer.transaction()));
                }
            });
            Ok(input)
        })
        .unwrap();

    futures::executor::block_on(owner.transaction()).unwrap();

    // Remove the peer handle on the test thread before dropping `owner` so it
    // is never dropped from inside the pool worker.
    let mut peer = peer_slot.lock().unwrap().take().unwrap();

    let init_err = init_result.lock().unwrap().take().unwrap();
    assert!(
        matches!(
            init_err,
            Err(dbsp::Error::Runtime(
                dbsp::RuntimeError::UnsupportedPoolOperation(_)
            ))
        ),
        "expected UnsupportedPoolOperation for reentrant init_circuit, got {init_err:?}"
    );
    let cmd_err = cmd_result.lock().unwrap().take().unwrap();
    assert!(
        matches!(
            cmd_err,
            Err(dbsp::Error::Runtime(
                dbsp::RuntimeError::UnsupportedPoolOperation(_)
            ))
        ),
        "expected UnsupportedPoolOperation for reentrant command, got {cmd_err:?}"
    );

    // Pool and peer remain healthy after rejected reentrant calls.
    peer_in.push(7, 1);
    futures::executor::block_on(peer.transaction()).unwrap();
    assert_eq!(peer_out.consolidate(), zset! { 7 => 1 });

    drop(owner);
    drop(peer);
    pool.shutdown().unwrap();
}

#[test]
fn constructor_panic_wakes_peer_waiters_with_worker_panic() {
    let pool = pool(2);
    let (entered_tx, entered_rx) = crossbeam::channel::bounded(1);
    let (release_tx, release_rx) = crossbeam::channel::bounded(1);

    // Registered first, so it lands on worker 0; the panicking constructor
    // below will land on worker 1.
    let (mut busy, _) = pool
        .init_circuit(CircuitConfig::with_workers(1), move |c| {
            let (stream, input) = c.add_input_zset::<u64>();
            stream.inspect(move |_| {
                let _ = entered_tx.send(());
                let _ = release_rx.recv_timeout(Duration::from_secs(30));
            });
            Ok(input)
        })
        .unwrap();

    let (peer_tx, peer_rx) = std::sync::mpsc::channel();
    let peer_thread = std::thread::spawn(move || {
        let _ = peer_tx.send(futures::executor::block_on(busy.transaction()));
    });
    entered_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("busy peer never entered operator");

    let init_res = pool.init_circuit(
        CircuitConfig::with_workers(1),
        |_| -> Result<(), anyhow::Error> { panic!("peer constructor boom") },
    );
    assert!(
        matches!(
            init_res,
            Err(dbsp::Error::Runtime(dbsp::RuntimeError::WorkerPanic { .. }))
        ),
        "expected WorkerPanic from panicking constructor, got {init_res:?}"
    );

    let peer_res = peer_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("busy peer hung after constructor panic");
    match peer_res {
        Err(dbsp::Error::Runtime(dbsp::RuntimeError::WorkerPanic { panic_info })) => {
            assert!(
                panic_info
                    .iter()
                    .any(|(_, _, info)| info.to_string().contains("peer constructor boom")),
                "expected constructor panic message in peer error, got {panic_info:?}"
            );
        }
        other => panic!("expected WorkerPanic for peer, got {other:?}"),
    }

    let _ = release_tx.send(());
    peer_thread.join().unwrap();
    pool.shutdown().unwrap();
}
