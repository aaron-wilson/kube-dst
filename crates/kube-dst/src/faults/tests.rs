use std::time::Duration;

use super::{FaultLayer, Faults, Injected};

#[test]
fn rates_are_clamped_and_none_injects_nothing() {
    let faults = Faults::none()
        .conflicts(7.0)
        .throttling(-1.0)
        .server_errors(f64::NAN);
    assert_eq!(
        (faults.conflicts, faults.throttling, faults.server_errors),
        (1.0, 0.0, 0.0)
    );
    let quiet = FaultLayer::new(Faults::none(), 1);
    assert!((0..1000).all(|_| quiet.injected(true, "w").is_none()));
    assert_eq!(quiet.latency(), Duration::ZERO);
}

#[test]
fn decisions_follow_the_seed_and_the_rates() {
    let faults = Faults::default().conflicts(0.2).server_errors(0.1);
    let draws = |seed| {
        let layer = FaultLayer::new(faults.clone(), seed);
        (0..2000)
            .map(|_| layer.injected(true, "w"))
            .collect::<Vec<_>>()
    };
    assert_eq!(draws(3), draws(3));
    assert_ne!(draws(3), draws(4));
    let seen = draws(3);
    let conflicts = seen
        .iter()
        .filter(|d| **d == Some(Injected::Conflict))
        .count();
    let errors = seen
        .iter()
        .filter(|d| **d == Some(Injected::ServerError))
        .count();
    assert!((300..500).contains(&conflicts), "{conflicts}");
    assert!((100..260).contains(&errors), "{errors}");
    assert!(!seen.contains(&Some(Injected::Throttled)));
}

#[test]
fn latency_stays_in_range() {
    let layer = FaultLayer::new(
        Faults::default().latency(Duration::from_millis(5), Duration::from_millis(9)),
        2,
    );
    for _ in 0..500 {
        let wait = layer.latency();
        assert!(wait >= Duration::from_millis(5) && wait <= Duration::from_millis(9));
    }
}

#[test]
fn a_calm_layer_injects_nothing() {
    let layer = FaultLayer::new(
        Faults::none()
            .conflicts(1.0)
            .stale_reads(1.0)
            .crash_restarts(1.0),
        1,
    );
    assert!(layer.injected(true, "w").is_some());
    layer.calm_down();
    assert!(layer.injected(true, "w").is_none());
    assert!(!layer.crashed("w"));
    assert_eq!(layer.stale_version(0, 10, "r"), None);
}

#[test]
fn keeping_lets_only_chosen_decisions_fire_and_draws_the_same() {
    let faults = Faults::none().conflicts(0.5).crash_restarts(0.5);
    let run = |keep| {
        let layer = FaultLayer::new(faults.clone(), 4).keeping(keep);
        let outcomes: Vec<bool> = (0..40)
            .map(|i| {
                if i % 2 == 0 {
                    layer.injected(true, "w").is_some()
                } else {
                    layer.crashed("c")
                }
            })
            .collect();
        (outcomes, layer.fired())
    };
    let (all, fired) = run(None);
    assert!(fired.len() > 5);
    let keep: std::collections::BTreeSet<u64> = fired.iter().take(2).map(|d| d.index).collect();
    let (some, kept) = run(Some(keep.clone()));
    assert_eq!(
        kept.iter()
            .map(|d| d.index)
            .collect::<std::collections::BTreeSet<_>>(),
        keep
    );
    for (i, (a, b)) in all.iter().zip(&some).enumerate() {
        let index = u64::try_from(i).unwrap();
        assert_eq!(*b, *a && keep.contains(&index), "decision {i}");
    }
}
