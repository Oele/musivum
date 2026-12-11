// Ported from LiveKit's protocol, utils/timeoutqueue_test.go at
// v1.56.1-0.20261208141146-21c02abf2b6c.
// Copyright 2023 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust; `debugTimeoutQueueItems` is `debug_items` of the queue.
// The subtests, which run in parallel upstream, run one after the other. Go's `synctest`, whose
// clock stands still unless a goroutine sleeps, has no counterpart: the iteration that must not
// revisit what it resets starts with a cutoff an hour ahead, so that a reset stamps an item at
// or before it as in the bubble, and `TestTimeoutQueueOldest` brackets each reset between two
// readings of the clock, with sleeps of a millisecond, where the original sees the exact
// times of a clock that its sleeps of a second move.

use super::*;

#[test]
fn test_timeout_queue() {
    // queue order matches insert order
    {
        let q = TimeoutQueue::<i32>::default();
        for i in 0..5 {
            q.reset(&TimeoutQueueItem::new(i));
        }
        assert_eq!(vec![0, 1, 2, 3, 4], q.debug_items(), "queue order");
    }

    // reset items do not affect order of other entries
    {
        let q = TimeoutQueue::<i32>::default();
        let mut its = Vec::new();
        for i in 0..5 {
            let it = TimeoutQueueItem::new(i);
            its.push(it.clone());
            q.reset(&it);
        }

        q.reset(&its[1]);
        assert_eq!(vec![0, 2, 3, 4, 1], q.debug_items(), "reset 1");
        q.reset(&its[3]);
        assert_eq!(vec![0, 2, 4, 1, 3], q.debug_items(), "reset 3");
        q.reset(&its[2]);
        assert_eq!(vec![0, 4, 1, 3, 2], q.debug_items(), "reset 2");
    }

    // popBefore removes items
    {
        let q = TimeoutQueue::<i32>::default();
        for i in 0..5 {
            let it = TimeoutQueueItem::new(i);
            q.reset(&it);
        }

        let ts = time::now().unix_nano();
        let seq = q.mu.lock().seq;
        q.pop_before(ts, seq, true);
        assert_eq!(vec![1, 2, 3, 4], q.debug_items(), "first pop");
        q.pop_before(ts, seq, true);
        assert_eq!(vec![2, 3, 4], q.debug_items(), "second pop");
    }

    // an iteration does not revisit items reset during it
    {
        let q = TimeoutQueue::<i32>::default();
        for i in 0..3 {
            q.reset(&TimeoutQueueItem::new(i));
        }

        let mut visited = 0;
        let mut it = q.iterate_after(-time::HOUR);
        while it.next() {
            visited += 1;
            assert!(visited < 100, "the iteration keeps revisiting reset items");
            q.reset(it.item().unwrap());
        }
        assert_eq!(3, visited);
        assert_eq!(vec![0, 1, 2], q.debug_items());
    }
}

#[test]
fn test_timeout_queue_oldest() {
    fn sleep() {
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    // a reset between two readings of the clock: when it happened, at the earliest and latest
    fn reset(q: &TimeoutQueue<i32>, i: &Arc<TimeoutQueueItem<i32>>) -> (Time, Time) {
        let before = time::now();
        q.reset(i);
        (before, time::now())
    }
    fn within(t: Time, (earliest, latest): (Time, Time)) -> bool {
        !t.before(earliest) && !t.after(latest)
    }

    let q = TimeoutQueue::<i32>::default();
    assert!(q.oldest().is_none(), "an empty queue has no oldest item");

    let a = TimeoutQueueItem::new(0);
    let b = TimeoutQueueItem::new(1);
    let t0 = reset(&q, &a);
    sleep();
    let t1 = reset(&q, &b);

    let oldest = q.oldest().unwrap();
    assert!(within(oldest, t0), "oldest is a's reset");

    sleep();
    let t2 = reset(&q, &a);
    let oldest = q.oldest().unwrap();
    assert!(within(oldest, t1), "a reset moves oldest to b");

    q.remove(&b);
    let oldest = q.oldest().unwrap();
    assert!(within(oldest, t2), "removing b leaves a");

    let mut it = q.iterate_remove_after(Duration::ZERO);
    while it.next() {}
    assert!(q.oldest().is_none(), "a drained queue has no oldest item");
}
