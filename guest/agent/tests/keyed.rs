use sandbox_agent::{
    Agent, Config,
    server::{Portal, serve_connection},
    wire::{Frame, read_frame, write_frame},
};
use serde_json::{Value, json};
use std::{path::Path, sync::Arc, time::Duration};
use tokio::net::UnixStream;

fn config(root: &Path) -> Config {
    Config {
        env_file: root.join("sandbox.env"),
        machine_id: root.join("machine-id"),
        ledger_dir: root.join("ledger"),
        ledger_max_entries: 1024,
        uid: unsafe { libc::geteuid() },
        gid: unsafe { libc::getegid() },
    }
}

fn request(id: &str, method: &str, mut params: Value) -> Frame {
    if matches!(method, "exec" | "pty_open") {
        if params.get("env").is_none() {
            params["env"] = json!({});
        }
        params["env"]["PATH"] = json!(std::env::var("PATH").unwrap());
    }
    Frame {
        id: id.into(),
        method: method.into(),
        ..Default::default()
    }
    .reply(params, vec![], true)
}

fn exec(id: &str, key: &str, command: &str) -> Frame {
    request(id, "exec", json!({"command":command,"exec_key":key}))
}

fn connect(agent: &Arc<Agent>, portal: Portal) -> UnixStream {
    let (a, b) = UnixStream::pair().unwrap();
    let agent = agent.clone();
    tokio::spawn(async move {
        let _ = serve_connection(agent, b, portal).await;
    });
    a
}

async fn next(stream: &mut UnixStream) -> Frame {
    tokio::time::timeout(Duration::from_secs(10), read_frame(stream))
        .await
        .unwrap()
        .unwrap()
        .unwrap()
}

async fn rpc(stream: &mut UnixStream, frame: Frame) -> Vec<Frame> {
    write_frame(stream, &frame).await.unwrap();
    let mut frames = Vec::new();
    loop {
        let frame = next(stream).await;
        let eof = frame.eof;
        if !frame.error.is_empty() {
            assert!(frame.params_json()["error_code"].is_string(), "{frame:?}");
            assert!(frame.error.contains("guest/agent/src/"), "{frame:?}");
        }
        frames.push(frame);
        if eof {
            return frames;
        }
    }
}

fn success(frames: &[Frame]) {
    assert!(
        frames.last().unwrap().error.is_empty(),
        "{:?}",
        frames.last()
    );
}

fn bytes(frames: &[Frame], stream: &str) -> Vec<u8> {
    frames
        .iter()
        .filter(|f| f.params_json()["stream"] == stream)
        .flat_map(|f| f.data.clone())
        .collect()
}

async fn activate(agent: &Arc<Agent>, id: &str, env: Value) -> Vec<Frame> {
    rpc(
        &mut connect(agent, Portal::Admin),
        request(
            "activate",
            "activate",
            json!({"sandbox_id":id,"network":"none","env":env}),
        ),
    )
    .await
}

#[tokio::test]
async fn saved_result_replays_and_hashes_all_inputs() {
    let tmp = tempfile::tempdir().unwrap();
    let agent = Agent::new(config(tmp.path())).unwrap();
    success(&activate(&agent, "sandbox-a", json!({"BASE":"ambient-secret"})).await);
    let command = format!(
        "cat; printf err >&2; printf x >> {}/effect",
        tmp.path().display()
    );
    let mut frame = exec("initial", "a-private-key", &command);
    frame.data = b"input\0bytes".to_vec();
    let mut stream = connect(&agent, Portal::Workload);
    let first = rpc(&mut stream, frame.clone()).await;
    success(&first);
    assert_eq!(bytes(&first, "stdout"), frame.data);
    assert_eq!(bytes(&first, "stderr"), b"err");
    assert_eq!(first.last().unwrap().params_json()["replayed"], false);

    // Same key + same inputs replays without re-running the side effect.
    let mut replay_frame = frame.clone();
    replay_frame.id = "replay-id".into();
    let replay = rpc(&mut connect(&agent, Portal::Workload), replay_frame).await;
    success(&replay);
    assert_eq!(replay.last().unwrap().params_json()["replayed"], true);
    assert_eq!(bytes(&replay, "stdout"), frame.data);
    assert_eq!(bytes(&replay, "stderr"), b"err");
    assert_eq!(
        std::fs::read_to_string(tmp.path().join("effect")).unwrap(),
        "x"
    );

    // Mutating any input under the same key conflicts.
    for (label, mut bad) in [
        ("command", exec("bad-cmd", "a-private-key", "true")),
        (
            "stdin",
            Frame {
                id: "bad-stdin".into(),
                data: b"other".to_vec(),
                ..frame.clone()
            },
        ),
        (
            "cwd",
            request(
                "bad-cwd",
                "exec",
                json!({"command":command,"exec_key":"a-private-key","cwd":tmp.path()}),
            ),
        ),
    ] {
        if label != "stdin" {
            bad.data = frame.data.clone();
        }
        let res = rpc(&mut connect(&agent, Portal::Workload), bad).await;
        assert_eq!(
            res.last().unwrap().params_json()["error_code"],
            "exec_key_conflict",
            "{label}"
        );
    }
}

#[tokio::test]
async fn concurrent_key_is_admitted_once_and_identity_cannot_change_while_running() {
    let tmp = tempfile::tempdir().unwrap();
    let agent = Agent::new(config(tmp.path())).unwrap();
    success(&activate(&agent, "sandbox-a", json!({})).await);
    let started = tmp.path().join("started");
    let release = tmp.path().join("release");
    let cmd = format!(
        "touch {}; while [ ! -f {} ]; do sleep 0.01; done; printf done",
        started.display(),
        release.display()
    );
    let mut s1 = connect(&agent, Portal::Workload);
    let f1 = exec("first", "k1", &cmd);
    let h1 = tokio::spawn(async move { rpc(&mut s1, f1).await });
    tokio::time::timeout(Duration::from_secs(5), async {
        while !started.exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();

    let second = rpc(
        &mut connect(&agent, Portal::Workload),
        exec("second", "k1", &cmd),
    )
    .await;
    assert_eq!(
        second.last().unwrap().params_json()["error_code"],
        "exec_in_progress"
    );

    let switch = activate(&agent, "sandbox-b", json!({})).await;
    assert_eq!(
        switch.last().unwrap().params_json()["error_code"],
        "quiesced"
    );

    std::fs::write(&release, b"go").unwrap();
    let first = h1.await.unwrap();
    success(&first);
    assert_eq!(bytes(&first, "stdout"), b"done");
}

#[tokio::test]
async fn output_and_admission_bounds_do_not_evict_keys() {
    let tmp = tempfile::tempdir().unwrap();
    let mut cfg = config(tmp.path());
    cfg.ledger_max_entries = 2;
    let agent = Agent::new(cfg).unwrap();
    success(&activate(&agent, "sandbox-a", json!({})).await);
    for key in ["k1", "k2"] {
        let res = rpc(
            &mut connect(&agent, Portal::Workload),
            exec(key, key, "printf ok"),
        )
        .await;
        success(&res);
    }
    let third = rpc(
        &mut connect(&agent, Portal::Workload),
        exec("k3", "k3", "printf ok"),
    )
    .await;
    assert_eq!(
        third.last().unwrap().params_json()["error_code"],
        "exec_ledger_capacity_exhausted"
    );
    let replay = rpc(
        &mut connect(&agent, Portal::Workload),
        exec("r1", "k1", "printf ok"),
    )
    .await;
    success(&replay);
    assert_eq!(replay.last().unwrap().params_json()["replayed"], true);
}

#[tokio::test]
async fn unsupported_keyed_modes_are_rejected_before_side_effects() {
    let tmp = tempfile::tempdir().unwrap();
    let agent = Agent::new(config(tmp.path())).unwrap();
    let marker = tmp.path().join("ran");
    let cmd = format!("touch {}", marker.display());
    for frame in [
        request(
            "detach",
            "exec",
            json!({"command":cmd,"exec_key":"k-detach","detach":true}),
        ),
        request("pty", "pty_open", json!({"command":cmd,"exec_key":"k-pty"})),
        {
            let mut f = exec("stream", "k-stream", &cmd);
            f.eof = false;
            f
        },
    ] {
        let res = rpc(&mut connect(&agent, Portal::Workload), frame).await;
        assert!(!res.last().unwrap().error.is_empty());
    }
    assert!(!marker.exists());
}

#[tokio::test]
async fn spawn_failure_marks_key_unknown_and_prepare_template_clears_history() {
    let tmp = tempfile::tempdir().unwrap();
    let agent = Agent::new(config(tmp.path())).unwrap();
    success(&activate(&agent, "sandbox-a", json!({})).await);
    let bad = request(
        "spawn-fail",
        "exec",
        json!({"command":"/nonexistent-binary-haven-test","argv":[],"exec_key":"k-fail"}),
    );
    let first = rpc(&mut connect(&agent, Portal::Workload), bad.clone()).await;
    assert_eq!(
        first.last().unwrap().params_json()["error_code"],
        "result_unknown"
    );
    let second = rpc(&mut connect(&agent, Portal::Workload), bad).await;
    assert_eq!(
        second.last().unwrap().params_json()["error_code"],
        "result_unknown"
    );

    let prep = rpc(
        &mut connect(&agent, Portal::Admin),
        request("prep", "prepare_template", json!({})),
    )
    .await;
    success(&prep);
    success(&activate(&agent, "sandbox-b", json!({})).await);
    let fresh = rpc(
        &mut connect(&agent, Portal::Workload),
        exec("fresh", "k-fail", "printf fresh"),
    )
    .await;
    success(&fresh);
    assert_eq!(bytes(&fresh, "stdout"), b"fresh");
}
