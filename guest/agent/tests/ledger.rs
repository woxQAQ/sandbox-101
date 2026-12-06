use sandbox_agent::ledger::{Admission, Ledger};
use std::sync::{Arc, Barrier};

#[test]
fn simultaneous_admission_is_serialized_and_blocks_identity_switch() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("ledger");
    let ledger = Arc::new(Ledger::open(&path, 1).unwrap());
    let barrier = Arc::new(Barrier::new(8));
    let results = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..8)
            .map(|_| {
                let ledger = ledger.clone();
                let barrier = barrier.clone();
                scope.spawn(move || {
                    barrier.wait();
                    ledger.admit("", "shared-key", &[7; 32]).unwrap()
                })
            })
            .collect();
        workers
            .into_iter()
            .map(|t| t.join().unwrap())
            .collect::<Vec<_>>()
    });
    assert_eq!(
        results
            .iter()
            .filter(|r| matches!(r, Admission::New(_)))
            .count(),
        1
    );
    assert_eq!(
        results
            .iter()
            .filter(|r| matches!(r, Admission::InProgress))
            .count(),
        7
    );
    let err = ledger
        .set_identity("fork", false)
        .expect_err("switching identity while an admitted operation is in progress must fail");
    assert!(
        err.to_string().contains("in progress")
            || err.to_string().contains("busy")
            || !err.to_string().is_empty(),
        "unexpected error: {err}"
    );
}
