//
// Copyright (c) 2026 ZettaScale Technology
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
//! Subscribes to `z_pub_rate` and reports the receive rate.
//!
//! Prints one line per message (seq, size, one-way delay) unless `--quiet` is set.
//! A background task prints a per-second summary: receive rate, bytes, and how many
//! sequence numbers were skipped. Zero-rate seconds are printed too, so stalls are
//! visible.
//!
//! One-way delay is only meaningful when publisher and subscriber clocks are synced.
use std::{
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use clap::Parser;
use zenoh::{key_expr::KeyExpr, Config};
use zenoh_examples::CommonArgs;

#[tokio::main]
async fn main() {
    // Initiate logging
    zenoh::init_log_from_env_or("error");

    let (config, key_expr, quiet) = parse_args();

    println!("Opening session...");
    let session = zenoh::open(config).await.unwrap();

    println!("Declaring Subscriber on '{key_expr}'...");
    let subscriber = session.declare_subscriber(&key_expr).await.unwrap();

    let received = Arc::new(AtomicU64::new(0));
    let bytes = Arc::new(AtomicU64::new(0));
    let skipped = Arc::new(AtomicU64::new(0));

    tokio::spawn(report_task(
        received.clone(),
        bytes.clone(),
        skipped.clone(),
    ));

    println!("Press CTRL-C to quit...");
    let mut last_seq: Option<u64> = None;
    while let Ok(sample) = subscriber.recv_async().await {
        let payload = sample.payload().to_bytes();
        if payload.len() < 16 {
            eprintln!(
                "[sub] payload too short ({} B), not from z_pub_rate?",
                payload.len()
            );
            continue;
        }
        let seq = u64::from_le_bytes(payload[..8].try_into().unwrap());
        let sent_ns = u64::from_le_bytes(payload[8..16].try_into().unwrap());
        let now_ns = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos() as u64;
        let delay_ms = (now_ns as f64 - sent_ns as f64) / 1e6;

        if let Some(last) = last_seq {
            let gap = seq.saturating_sub(last + 1);
            skipped.fetch_add(gap, Ordering::Relaxed);
        }
        last_seq = Some(seq);

        received.fetch_add(1, Ordering::Relaxed);
        bytes.fetch_add(payload.len() as u64, Ordering::Relaxed);

        if !quiet {
            println!(
                "[sub] seq {seq:6} | {:7} B | delay {delay_ms:8.2} ms",
                payload.len()
            );
        }
    }
}

async fn report_task(received: Arc<AtomicU64>, bytes: Arc<AtomicU64>, skipped: Arc<AtomicU64>) {
    let mut interval = tokio::time::interval(Duration::from_secs(1));
    interval.tick().await;
    loop {
        interval.tick().await;
        let count = received.swap(0, Ordering::Relaxed);
        let mbytes = bytes.swap(0, Ordering::Relaxed) as f64 / 1e6;
        let gaps = skipped.swap(0, Ordering::Relaxed);
        println!("[sub] === {count:4} Hz | {mbytes:8.2} MB/s | {gaps:4} skipped ===");
    }
}

#[derive(clap::Parser, Clone, PartialEq, Eq, Hash, Debug)]
struct SubArgs {
    #[arg(short, long, default_value = "demo/rate")]
    /// The Key Expression to subscribe to.
    key: KeyExpr<'static>,
    #[arg(short, long)]
    /// Only print the per-second summary, not every message.
    quiet: bool,
    #[command(flatten)]
    common: CommonArgs,
}

fn parse_args() -> (Config, KeyExpr<'static>, bool) {
    let args = SubArgs::parse();
    let mut config: Config = args.common.into();
    // The demo must route all traffic through the router: never scout for direct peers.
    config
        .insert_json5("scouting/multicast/enabled", "false")
        .unwrap();
    (config, args.key, args.quiet)
}
