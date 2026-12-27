// SPDX-License-Identifier: Apache-2.0

//! The expected order is independent of the server's scheduler. Every
//! contender pauses with data left to consume, so one grant cannot cascade.

use super::client::{ONE, Trial};
use anyhow::{Result, ensure};

pub(super) const SOURCE: &str = file!();

pub(super) fn run(t: &mut Trial<'_>) -> Result<()> {
    t.hold("dotted", "one-a.b", &["segments", "a.b"])?;
    t.hold("nested", "two", &["segments", "a", "b"])?;
    t.full("one-a.b", ONE, &["segments", "a.b"])?;
    t.full("two", ONE, &["segments", "a", "b"])?;
    t.finish("nested")?;
    t.finish("dotted")?;
    t.empty()?;

    let interactive = &["global", "interactive"];
    let batch = &["global", "batch"];
    t.hold("I1", "jdbc-demo", interactive)?;
    t.hold("B1", "batch", batch)?;
    t.queue("I2", "jdbc-demo", interactive)?;
    t.queue("B2", "batch", batch)?;
    t.full("jdbc-demo", ONE, interactive)?;
    t.finish("B1")?;
    t.grant("B2")?;
    t.finish("B2")?;
    t.check()?;
    t.finish("I1")?;
    t.grant("I2")?;
    t.finish("I2")?;
    t.empty()?;

    t.hold("A1", "direct-a", &["direct", "a"])?;
    t.queue("A2", "direct-a", &["direct", "a"])?;
    // The parent queue is full, but its second running slot is still free.
    t.hold("B", "direct-b", &["direct", "b"])?;
    t.finish("A1")?;
    t.grant("A2")?;
    t.finish("A2")?;
    t.finish("B")?;
    t.empty()?;

    t.hold("C", "rotate-c", &["rotate", "c"])?;
    t.queue("A1", "rotate-a", &["rotate", "a"])?;
    t.queue("A2", "rotate-a", &["rotate", "a"])?;
    t.queue("B", "rotate-b", &["rotate", "b"])?;
    t.finish("C")?;
    for name in ["A1", "B", "A2"] {
        t.grant(name)?;
        t.finish(name)?;
    }
    t.empty()?;

    t.hold("C", "priority-c", &["priority", "c"])?;
    t.queue_priority("grandchild", "priority-a", &["priority", "a", "child"], 9)?;
    t.queue_priority("local", "priority-b", &["priority", "b"], 1)?;
    t.finish("C")?;
    t.grant("local")?;
    t.finish("local")?;
    t.grant("grandchild")?;
    t.finish("grandchild")?;
    t.empty()?;

    t.hold("A1", "share-a", &["share", "a"])?;
    for name in ["B1", "B2", "B3"] {
        t.hold(name, "share-b", &["share", "b"])?;
    }
    t.hold("C", "share-c", &["share", "c"])?;
    t.queue("A2", "share-a", &["share", "a"])?;
    t.queue("B4", "share-b", &["share", "b"])?;
    t.finish("C")?;
    // (3/5)/(3/4) is just below (1/5)/(1/4) in binary64.
    t.grant("B4")?;
    t.finish("B4")?;
    t.grant("A2")?;
    for name in ["A1", "A2", "B1", "B2", "B3"] {
        t.finish(name)?;
    }
    t.empty()?;

    t.hold("C", "draw-c", &["draw", "c"])?;
    t.queue("A1", "draw-a", &["draw", "a"])?;
    t.queue("B1", "draw-b", &["draw", "b"])?;
    t.queue("A2", "draw-a", &["draw", "a"])?;
    t.queue("B2", "draw-b", &["draw", "b"])?;
    t.finish("C")?;
    let mut waiting = vec!["A1", "B1", "A2", "B2"];
    while !waiting.is_empty() {
        let name = t.winner(&waiting)?;
        ensure!(
            !(name == "A2" && waiting.contains(&"A1") || name == "B2" && waiting.contains(&"B1")),
            "weighted root changed the FIFO order within a child: {waiting:?} -> {name}"
        );
        waiting.retain(|&item| item != name);
        t.finish(name)?;
    }
    t.empty()
}

pub(super) fn management(t: &mut Trial<'_>) -> Result<()> {
    let a = &["manage", "a"];
    let b = &["manage", "b"];
    t.hold("holder", "manage-a", a)?;
    t.queue("cancel", "manage-a", a)?;
    t.full("manage-b", ONE, b)?;
    let sql = format!(
        "CALL system.runtime.kill_query(query_id => '{}')",
        t.id("holder")
    );
    t.full("manage-a", &sql, a)?;
    let before = t.rejected()?;
    t.cancel_waiter("cancel")?;
    ensure!(
        t.rejected()? == before,
        "management cancellation counted as an admission refusal"
    );
    t.queue("successor", "manage-b", b)?;
    t.check()?;
    t.last_data("holder")?;
    t.grant("successor")?;
    // Refill the queue before replay, so a second release would be visible.
    t.queue("last", "manage-a", a)?;
    t.terminal("holder", true)?;
    t.check()?;
    t.finish("successor")?;
    t.grant("last")?;
    t.finish("last")?;
    t.empty()?;

    // EXPLAIN ANALYZE consumes the distributed result internally. A fresh
    // admission for that computation would fail at hard=1, maxQueued=0.
    t.select(
        &t.source("internal"),
        "EXPLAIN ANALYZE SELECT sequential_number FROM TABLE(sequence(1, 4))",
        &["internal"],
    )?;
    ensure!(
        t.rejected()? == before,
        "paging, replay or internal work caused another refusal"
    );
    t.empty()
}
