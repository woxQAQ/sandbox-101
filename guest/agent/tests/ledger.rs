use sandbox_agent::ledger::{Admission, Ledger, Saved};
use std::sync::{Arc, Barrier};

#[test]
fn simultaneous_admission_is_serialized_and_unfinished_intent_is_never_evicted() {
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
    let Admission::New(first_key) = results
        .into_iter()
        .find(|r| matches!(r, Admission::New(_)))
        .unwrap()
    else {
        unreachable!()
    };
    assert!(ledger.set_identity("fork", false).is_err());
    ledger.unknown(&first_key).unwrap();
    assert!(matches!(
        ledger.admit("", "shared-key", &[7; 32]).unwrap(),
        Admission::Unknown
    ));
    assert!(matches!(
        ledger.admit("", "shared-key", &[8; 32]).unwrap(),
        Admission::Conflict
    ));
    assert!(matches!(
        ledger.admit("", "different-key", &[7; 32]).unwrap(),
        Admission::Exhausted
    ));
    ledger.set_identity("fork", false).unwrap();
    let Admission::New(key) = ledger.admit("fork", "shared-key", &[7; 32]).unwrap() else {
        panic!("new identity must have a fresh scope")
    };
    ledger
        .complete(
            &key,
            &Saved {
                exit_code: 19,
                ..Default::default()
            },
        )
        .unwrap();
    assert!(matches!(
        ledger.admit("fork", "shared-key", &[7; 32]).unwrap(),
        Admission::Completed(Saved { exit_code: 19, .. })
    ));
}
