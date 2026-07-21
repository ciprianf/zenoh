//
// Copyright (c) 2023 ZettaScale Technology
//
// This program and the accompanying materials are made available under the
// terms of the Eclipse Public License 2.0 which is available at
// http://www.eclipse.org/legal/epl-2.0, or the Apache License, Version 2.0
// which is available at https://www.apache.org/licenses/LICENSE-2.0.
//
// SPDX-License-Identifier: EPL-2.0 OR Apache-2.0
//
// Contributors:
//   ZettaScale Zenoh Team, <zenoh@zettascale.tech>
//

//! End-to-end reproduction of the AdvancedSubscriber deadlock using ONLY the public
//! zenoh / zenoh-ext API — no internal modifications.
//!
//! Ingredients (all from the trace of the real hang):
//!   * ONE session -> publisher and subscriber match in-process => synchronous
//!     `resolve_put::call_local` delivery on the publishing thread.
//!   * an AdvancedSubscriber with PERIODIC-QUERY recovery => arms `zenoh_util::Timer`
//!     + `PeriodicQuery` (both take the subscriber's `statesref` lock).
//!   * AdvancedPublishers with sample-miss detection => samples carry SourceInfo, so the
//!     subscriber takes the sequenced path that calls `spawn_periodic_queries!` (->
//!     `Timer::add`, a blocking send on a size-1 channel) while holding `statesref`.
//!   * many sources hammering fast + a sub-ms query period => the size-1 timer channel is
//!     under constant pressure, so the lock<->channel inversion trips.
//!
//! Expected on 1.9.0: progress stalls and the process wedges (watchdog reports it and
//! prints the PID so you can `gdb -p <pid> -batch -ex 'thread apply all bt'`).

use std::{
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};

use zenoh::config::Config;
use zenoh_ext::{
    AdvancedPublisherBuilderExt, AdvancedSubscriberBuilderExt, CacheConfig, HistoryConfig,
    MissDetectionConfig, RecoveryConfig,
};

const N_SOURCES: usize = 32;
const QUERY_PERIOD: Duration = Duration::from_micros(500);

#[tokio::main(flavor = "multi_thread", worker_threads = 8)]
async fn main() {
    zenoh::init_log_from_env_or("error");

    let mut config = Config::default();
    // Single standalone peer: keep everything in-process so delivery is local (call_local).
    config
        .insert_json5("scouting/multicast/enabled", "false")
        .unwrap();
    config.insert_json5("listen/endpoints", "[]").unwrap();
    config.insert_json5("connect/endpoints", "[]").unwrap();

    println!("Opening session (pid {})...", std::process::id());
    let session = zenoh::open(config).await.unwrap();

    let delivered = Arc::new(AtomicU64::new(0));
    let published = Arc::new(AtomicU64::new(0));

    // AdvancedSubscriber with periodic-query recovery on the SAME session.
    let subscriber = session
        .declare_subscriber("test/**")
        .history(HistoryConfig::default())
        .recovery(RecoveryConfig::default().periodic_queries(QUERY_PERIOD))
        .await
        .unwrap();

    // Drain deliveries.
    {
        let delivered = delivered.clone();
        tokio::spawn(async move {
            while let Ok(_s) = subscriber.recv_async().await {
                delivered.fetch_add(1, Ordering::Relaxed);
            }
        });
    }

    // Steady sources hammering the shared session.
    for i in 0..N_SOURCES {
        let session = session.clone();
        let published = published.clone();
        tokio::spawn(async move {
            let publisher = session
                .declare_publisher(format!("test/src{i}"))
                .cache(CacheConfig::default().max_samples(10))
                .sample_miss_detection(MissDetectionConfig::default())
                .publisher_detection()
                .await
                .unwrap();
            let mut seq = 0u64;
            loop {
                if publisher.put(format!("{i}-{seq}")).await.is_err() {
                    break;
                }
                seq += 1;
                published.fetch_add(1, Ordering::Relaxed);
            }
        });
    }

    // Watchdog: total forward progress must keep increasing. If it flatlines, we deadlocked.
    let mut last = 0u64;
    let mut stalls = 0u32;
    loop {
        std::thread::sleep(Duration::from_secs(1));
        let p = published.load(Ordering::Relaxed);
        let d = delivered.load(Ordering::Relaxed);
        let progress = p + d;
        println!("published={p} delivered={d}");
        if progress == last {
            stalls += 1;
            if stalls >= 4 {
                let pid = std::process::id();
                eprintln!("\n*** SUSPECTED DEADLOCK: no progress for 4s (published={p} delivered={d}) ***");
                eprintln!("PID {pid} held open for inspection:");
                eprintln!("    gdb -p {pid} -batch -ex 'thread apply all bt'");
                eprintln!("(expected: threads in Timer::add + PeriodicQuery::run on statesref)");
                // Abort so a `gdb --args ... -ex run` session stops here with every
                // deadlocked thread still frozen and inspectable.
                std::process::abort();
            }
        } else {
            stalls = 0;
            last = progress;
        }
    }
}
