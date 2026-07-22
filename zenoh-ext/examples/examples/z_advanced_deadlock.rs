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

//! End-to-end reproduction of the AdvancedSubscriber periodic-query deadlock, using ONLY
//! the public zenoh / zenoh-ext API.
//!
//! Cycle (zenoh-ext 1.9.0):
//!   * ONE session => publisher/subscriber match in-process => synchronous
//!     `resolve_put::call_local` delivery on the publishing thread.
//!   * AdvancedSubscriber with periodic-query recovery => `statesref` mutex + a
//!     `zenoh_util::Timer` whose event channel has capacity 1.
//!   * A NEW source's sample -> `sub_callback` locks `statesref` -> `spawn_periodic_queries!`
//!     -> `Timer::add` (BLOCKING send on the size-1 channel), still holding `statesref`.
//!   * The timer task's `PeriodicQuery::run` needs `statesref` to drain that channel.
//!   => holder waits for a channel slot; drainer waits for `statesref`. Deadlock.
//!
//! The real trigger is a sample carrying `SourceInfo` (a `source_id`) — that's what makes
//! the subscriber take the sequenced path (`s.source_info()` at advanced_subscriber.rs:774).
//! It is NOT specific to AdvancedPublisher: FlexComm's stats publishers are *regular*
//! publishers that attach `SourceInfo` per put (getZenohPutOptions(pub, .., source_sn++)).
//! This demo does the same — plain `declare_publisher` + `.source_info(...)`.
//!
//! KEY to reproducing: `Timer::add` only fires for NEW sources, so we need a *continuous
//! stream of new sources* (churn), not a fixed set. A non-blocking callback handler is used
//! so the ONLY blocking-under-`statesref` operation is `Timer::add` (no delivery-channel
//! backpressure to confound the result).
//!
//! Expected: 1.9.0 wedges (watchdog aborts); `main` keeps running (Timer replaced by a
//! tokio::time::interval task).

use std::{
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};

use zenoh::{config::Config, sample::SourceInfo};
use zenoh_ext::{AdvancedSubscriberBuilderExt, HistoryConfig, RecoveryConfig};

const CHURN_LANES: usize = 16;
const QUERY_PERIOD: Duration = Duration::from_micros(100);

#[tokio::main(flavor = "multi_thread", worker_threads = 16)]
async fn main() {
    zenoh::init_log_from_env_or("error");

    let mut config = Config::default();
    config
        .insert_json5("scouting/multicast/enabled", "false")
        .unwrap();
    config.insert_json5("listen/endpoints", "[]").unwrap();
    config.insert_json5("connect/endpoints", "[]").unwrap();

    println!("Opening session (pid {})...", std::process::id());
    let session = zenoh::open(config).await.unwrap();

    let delivered = Arc::new(AtomicU64::new(0));
    let published = Arc::new(AtomicU64::new(0));

    // AdvancedSubscriber with periodic-query recovery. NON-BLOCKING callback delivery, so a
    // full delivery channel can never be the blocker — only `Timer::add` can be.
    let _subscriber = {
        let delivered = delivered.clone();
        session
            .declare_subscriber("test/**")
            .callback(move |_s| {
                delivered.fetch_add(1, Ordering::Relaxed);
            })
            .history(HistoryConfig::default())
            .recovery(RecoveryConfig::default().periodic_queries(QUERY_PERIOD))
            .await
            .unwrap()
    };

    // SOURCE CHURN: each lane continuously creates a brand-NEW source (new key + new
    // publisher entity), publishes a few samples, drops it, repeats. Every new source drives
    // one `spawn_periodic_queries!` -> `Timer::add`, keeping the size-1 timer channel under
    // constant pressure while `PeriodicQuery::run` contends for `statesref`.
    for lane in 0..CHURN_LANES {
        let session = session.clone();
        let published = published.clone();
        tokio::spawn(async move {
            let mut n = 0u64;
            loop {
                // REGULAR publisher (like FlexComm's stats publishers) — no cache/advanced.
                let publisher = session
                    .declare_publisher(format!("test/l{lane}_{n}"))
                    .await
                    .unwrap();
                // A fresh publisher => a fresh EntityGlobalId => a NEW source at the subscriber.
                let source_id = publisher.id();
                for sn in 0..2u32 {
                    // Attach SourceInfo per put, exactly like getZenohPutOptions(pub, .., sn++).
                    if publisher
                        .put("x")
                        .source_info(SourceInfo::new(source_id, sn))
                        .await
                        .is_err()
                    {
                        return;
                    }
                    published.fetch_add(1, Ordering::Relaxed);
                }
                drop(publisher);
                n += 1;
            }
        });
    }

    // Watchdog: forward progress must keep increasing; a flatline == deadlock.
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
                eprintln!("PID {pid}. Expected on 1.9.0: a thread holding statesref parked in");
                eprintln!("Timer::add, and the timer task in PeriodicQuery::run on statesref.");
                std::process::abort();
            }
        } else {
            stalls = 0;
            last = progress;
        }
    }
}
