//! Real Linux kernel cgroup v2 freezer integration tests.
//!
//! Run inside a delegated transient user unit, e.g.:
//!   systemd-run --user --wait --pipe --collect --scope -p Delegate=yes \
//!     env SANDBOX_REAL_CGROUP_TEST=1 cargo test --locked -p sandbox-agent --test cgroup_v2 -- --nocapture --test-threads=1
use sandbox_agent::{
    Agent, Config,
    freezer::Freezer,
    server::{Portal, serve_connection},
    wire::{Frame, read_frame, write_frame},
};
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::net::UnixStream;

fn request(id: &str, method: &str, mut params: Value) -> Frame {
    if matches!(method, "exec" | "pty_open" | "session_create") {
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

fn connection(agent: Arc<Agent>, portal: Portal) -> UnixStream {
    let (a, b) = UnixStream::pair().unwrap();
    tokio::spawn(async move {
        let _ = serve_connection(agent, b, portal).await;
    });
    a
}

async fn next(s: &mut UnixStream) -> Frame {
    tokio::time::timeout(Duration::from_secs(10), read_frame(s))
        .await
        .unwrap()
        .unwrap()
        .unwrap()
}

async fn rpc(s: &mut UnixStream, f: Frame) -> Vec<Frame> {
    let id = f.id.clone();
    write_frame(s, &f).await.unwrap();
    let mut frames = Vec::new();
    loop {
        let f = next(s).await;
        assert_eq!(f.id, id);
        let done = f.eof;
        frames.push(f);
        if done {
            return frames;
        }
    }
}

fn output(frames: &[Frame]) -> String {
    String::from_utf8(frames.iter().flat_map(|f| f.data.clone()).collect()).unwrap()
}

fn success(frames: &[Frame]) {
    assert!(
        frames.last().unwrap().error.is_empty(),
        "{:?}",
        frames.last()
    );
}

fn read_cgroup_events_frozen(dir: &Path) -> bool {
    let text = std::fs::read_to_string(dir.join("cgroup.events")).unwrap();
    text.lines().any(|l| l.trim() == "frozen 1")
}

fn delegated_unit_dir() -> Option<PathBuf> {
    if std::env::var("SANDBOX_REAL_CGROUP_TEST").ok().as_deref() != Some("1") {
        return None;
    }
    let unit = sandbox_agent::freezer::resolve_unit_cgroup(None).unwrap();
    Some(unit)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_cgroup_v2_bootstrap_freeze_nested_restart_and_spawn_barrier() {
    let Some(unit_dir) = delegated_unit_dir() else {
        eprintln!(
            "skipping real_cgroup_v2 test (set SANDBOX_REAL_CGROUP_TEST=1 under delegated unit)"
        );
        return;
    };

    let tmp = tempfile::tempdir().unwrap();
    let freezer = Freezer::bootstrap_unit(Some(&unit_dir), None)
        .await
        .unwrap();
    let agent = Agent::with_freezer(
        Config {
            env_file: tmp.path().join("sandbox.env"),
            machine_id: tmp.path().join("machine-id"),
            uid: unsafe { libc::geteuid() },
            gid: unsafe { libc::getegid() },
            workload_cgroup: Some(unit_dir.join("workload")),
        },
        freezer,
    );

    let agent_dir = unit_dir.join("agent");
    let workload_dir = unit_dir.join("workload");

    // 1. Verify No Internal Processes Rule: parent has no procs, self is in agent/.
    let parent_procs = std::fs::read_to_string(unit_dir.join("cgroup.procs")).unwrap();
    assert!(
        parent_procs.trim().is_empty(),
        "parent unit cgroup must have no internal processes, got {parent_procs:?}"
    );
    let self_cg = std::fs::read_to_string("/proc/self/cgroup").unwrap();
    assert!(
        self_cg.trim().ends_with("/agent"),
        "agent must be migrated to .../agent, got {self_cg:?}"
    );

    let mut control = connection(agent.clone(), Portal::Control);
    let mut workload = connection(agent.clone(), Portal::Workload);

    // 2. Verify exec, session_create, and double-fork setsid descendant all live in workload/.
    let cg_out = rpc(
        &mut workload,
        request(
            "cg-exec",
            "exec",
            json!({"command": "cat /proc/self/cgroup"}),
        ),
    )
    .await;
    success(&cg_out);
    assert!(
        output(&cg_out).trim().ends_with("/workload"),
        "exec child not in workload cgroup: {:?}",
        output(&cg_out)
    );

    let sc = rpc(&mut workload, request("sc", "session_create", json!({}))).await;
    success(&sc);
    let sid = sc.last().unwrap().params_json()["session_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let sc_cg = rpc(
        &mut workload,
        request(
            "sc-cg",
            "exec",
            json!({"session_id": sid, "command": "cat /proc/self/cgroup"}),
        ),
    )
    .await;
    success(&sc_cg);
    assert!(
        output(&sc_cg).trim().ends_with("/workload"),
        "session child not in workload cgroup: {:?}",
        output(&sc_cg)
    );
    success(
        &rpc(
            &mut workload,
            request("sc-rm", "session_rm", json!({"session_id": sid})),
        )
        .await,
    );

    // Spawn a detached counter process that increments a file in a tight loop AND a double-fork setsid grandchild.
    let counter_file = tmp.path().join("counter");
    let grand_pid_file = tmp.path().join("grand.pid");
    let bg_cmd = format!(
        "(setsid sh -c 'echo $$ > {gp}; sleep 60' </dev/null >/dev/null 2>&1 &); i=0; while :; do i=$((i+1)); printf '%s\n' \"$i\" > {cf}; sleep 0.01; done",
        gp = grand_pid_file.display(),
        cf = counter_file.display(),
    );
    let bg = rpc(
        &mut workload,
        request("bg", "exec", json!({"command": bg_cmd, "detach": true})),
    )
    .await;
    success(&bg);
    let bg_id = bg.last().unwrap().params_json()["process_id"]
        .as_str()
        .unwrap()
        .to_owned();

    // Wait until both counter and setsid grandchild are running.
    tokio::time::timeout(Duration::from_secs(5), async {
        while !counter_file.exists() || !grand_pid_file.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let grand_pid = std::fs::read_to_string(&grand_pid_file)
        .unwrap()
        .trim()
        .to_owned();
    let grand_cg = std::fs::read_to_string(format!("/proc/{grand_pid}/cgroup")).unwrap();
    assert!(
        grand_cg.trim().ends_with("/workload"),
        "setsid grandchild escaped workload cgroup: {grand_cg:?}"
    );

    // 3. Create a guest self-frozen nested subgroup workload/nested (cgroup.freeze = 1).
    let nested_dir = workload_dir.join("nested");
    std::fs::create_dir(&nested_dir).unwrap();
    std::fs::write(nested_dir.join("cgroup.freeze"), b"1\n").unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while !read_cgroup_events_frozen(&nested_dir) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();

    // 4. Freeze workload via Control RPC -> kernel confirms frozen 1, counter completely stops.
    let fr = rpc(
        &mut control,
        request("fr1", "freeze", json!({"op_id": "real-op-1"})),
    )
    .await;
    success(&fr);
    assert_eq!(fr.last().unwrap().params_json()["frozen"], true);
    assert_eq!(fr.last().unwrap().params_json()["populated"], true);
    assert!(read_cgroup_events_frozen(&workload_dir));

    let count_frozen_a = std::fs::read_to_string(&counter_file).unwrap();
    tokio::time::sleep(Duration::from_millis(120)).await;
    let count_frozen_b = std::fs::read_to_string(&counter_file).unwrap();
    assert_eq!(
        count_frozen_a, count_frozen_b,
        "frozen workload process kept advancing counter!"
    );

    // 5. Simulate agent restart while kernel workload/cgroup.freeze == 1:
    // second Agent bootstrapping the same unit_dir (already in .../agent) must read frozen=1 and fail-closed.
    let freezer_restarted = Freezer::bootstrap_unit(None, None).await.unwrap();
    let agent_restarted = Agent::with_freezer(
        Config {
            env_file: tmp.path().join("sandbox.env"),
            machine_id: tmp.path().join("machine-id"),
            uid: unsafe { libc::geteuid() },
            gid: unsafe { libc::getegid() },
            workload_cgroup: Some(workload_dir.clone()),
        },
        freezer_restarted,
    );
    let mut ctrl_r = connection(agent_restarted.clone(), Portal::Control);
    let mut wl_r = connection(agent_restarted.clone(), Portal::Workload);
    let ping_r = rpc(&mut ctrl_r, request("pr", "ping", json!({}))).await;
    success(&ping_r);
    assert_eq!(ping_r.last().unwrap().params_json()["state"], "frozen");
    assert_eq!(ping_r.last().unwrap().params_json()["frozen"], true);
    assert_eq!(
        ping_r.last().unwrap().params_json()["op_id"],
        "agent-restart-recovered"
    );
    let blocked_r = rpc(&mut wl_r, request("br", "exec", json!({"command": "true"}))).await;
    assert_eq!(
        blocked_r.last().unwrap().params_json()["error_code"],
        "quiesced"
    );

    // Rebind via restarted agent: activate(keep_frozen=true) + thaw(reclaim=true, freeze_gen=1).
    success(
        &rpc(
            &mut ctrl_r,
            request(
                "act-r",
                "activate",
                json!({"sandbox_id": "restarted", "network": "none", "keep_frozen": true}),
            ),
        )
        .await,
    );
    success(
        &rpc(
            &mut ctrl_r,
            request("th-r", "thaw", json!({"freeze_gen": 1, "reclaim": true})),
        )
        .await,
    );
    assert!(!read_cgroup_events_frozen(&workload_dir));
    // Nested self-frozen subgroup MUST remain frozen 1!
    assert!(
        read_cgroup_events_frozen(&nested_dir),
        "host thaw improperly unfroze guest self-frozen nested subgroup"
    );

    // Counter resumes advancing after thaw.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let cur = std::fs::read_to_string(&counter_file).unwrap();
            if cur != count_frozen_a {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("workload did not resume advancing counter after thaw");

    // 6. Clean up background counter & grandchild, then test SIGKILL of frozen foreground process on disconnect.
    let _ = rpc(
        &mut workload,
        request("kill-bg", "cancel", json!({"process_id": bg_id})),
    )
    .await;
    if let Ok(pid) = grand_pid.parse::<i32>() {
        unsafe {
            libc::kill(-pid, libc::SIGKILL);
            libc::kill(pid, libc::SIGKILL);
        }
    }

    // Start foreground sleeper on restarted agent, freeze workload, drop connection -> must reap without deadlock.
    let mut fg_conn = connection(agent_restarted.clone(), Portal::Workload);
    write_frame(
        &mut fg_conn,
        &request("fg-sleep", "exec", json!({"command": "sleep 300"})),
    )
    .await
    .unwrap();
    let started = next(&mut fg_conn).await;
    let fg_id = started.params_json()["process_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let fr2 = rpc(
        &mut ctrl_r,
        request("fr2", "freeze", json!({"op_id": "real-op-2"})),
    )
    .await;
    success(&fr2);
    let gen2 = fr2.last().unwrap().params_json()["freeze_gen"]
        .as_u64()
        .unwrap();
    drop(fg_conn);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let p = agent_restarted.processes.lock().await[&fg_id].clone();
            if p.status.lock().unwrap().exit.is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("SIGKILL of frozen foreground process hung on disconnect");
    success(
        &rpc(
            &mut ctrl_r,
            request(
                "th2",
                "thaw",
                json!({"op_id": "real-op-2", "freeze_gen": gen2}),
            ),
        )
        .await,
    );

    // 7. Real kernel SpawnBarrier stress: 32 concurrent spawns racing with real cgroup.freeze toggles on 2 worker threads.
    let mut spawn_tasks = Vec::new();
    for i in 0..32usize {
        let a = agent_restarted.clone();
        spawn_tasks.push(tokio::spawn(async move {
            let mut w = connection(a, Portal::Workload);
            let res = rpc(
                &mut w,
                request(&format!("s-{i}"), "exec", json!({"command": "true"})),
            )
            .await;
            let term = res.last().unwrap();
            if !term.error.is_empty() {
                assert_eq!(term.params_json()["error_code"], "quiesced", "{term:?}");
            }
        }));
    }
    let toggle = tokio::spawn(async move {
        for r in 1..=5u64 {
            let op = format!("real-stress-{r}");
            let f = rpc(&mut ctrl_r, request("f", "freeze", json!({"op_id": op}))).await;
            success(&f);
            let g = f.last().unwrap().params_json()["freeze_gen"]
                .as_u64()
                .unwrap();
            let t = rpc(
                &mut ctrl_r,
                request("t", "thaw", json!({"op_id": op, "freeze_gen": g})),
            )
            .await;
            success(&t);
        }
    });
    tokio::time::timeout(Duration::from_secs(20), async {
        toggle.await.unwrap();
        for task in spawn_tasks {
            task.await.unwrap();
        }
    })
    .await
    .expect("real cgroup v2 SpawnBarrier stress deadlocked");

    // Clean up nested dir before scope exits.
    let _ = std::fs::remove_dir(&nested_dir);
    assert!(agent_dir.exists());
}
