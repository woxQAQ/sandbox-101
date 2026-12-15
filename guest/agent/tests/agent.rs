use sandbox_agent::{
    Agent, Config,
    server::{Portal, serve_connection},
    wire::{Frame, read_frame, write_frame},
};
use serde_json::{Value, json};
use std::{
    ffi::CString,
    os::unix::{ffi::OsStrExt, fs::FileTypeExt},
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
};

fn setup() -> (tempfile::TempDir, Arc<Agent>) {
    let tmp = tempfile::tempdir().unwrap();
    let agent = Agent::new(Config {
        env_file: tmp.path().join("sandbox.env"),
        machine_id: tmp.path().join("machine-id"),
        uid: unsafe { libc::geteuid() },
        gid: unsafe { libc::getegid() },
        workload_cgroup: None,
    });
    (tmp, agent)
}
fn request(id: &str, method: &str, mut params: Value) -> Frame {
    if matches!(method, "exec" | "pty_open" | "session_create") {
        if params.get("env").is_none() {
            params["env"] = json!({});
        }
        params["env"]["PATH"] = json!(std::env::var("PATH").unwrap());
    }
    let base = Frame {
        id: id.into(),
        method: method.into(),
        ..Default::default()
    };
    base.reply(params, vec![], true)
}
fn connection(agent: Arc<Agent>, portal: Portal) -> UnixStream {
    let (a, b) = UnixStream::pair().unwrap();
    tokio::spawn(async move {
        let _ = serve_connection(agent, b, portal).await;
    });
    a
}
// Variant whose server task can be joined, so a test can prove the server
// observed a disconnect instead of inferring it from a sleep.
fn connection_joinable(
    agent: Arc<Agent>,
    portal: Portal,
) -> (UnixStream, tokio::task::JoinHandle<()>) {
    let (a, b) = UnixStream::pair().unwrap();
    let server = tokio::spawn(async move {
        let _ = serve_connection(agent, b, portal).await;
    });
    (a, server)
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
        if !f.error.is_empty() {
            assert!(f.eof);
            assert!(f.params_json()["error_code"].is_string(), "{f:?}");
        }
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

#[tokio::test]
async fn portal_separation_activation_and_multiplex() {
    let (_tmp, agent) = setup();
    let mut workload = connection(agent.clone(), Portal::Workload);
    for method in [
        "reseed",
        "clock_sync",
        "ping",
        "activate",
        "quiesce",
        "prepare_template",
        "freeze",
        "thaw",
    ] {
        let frames = rpc(&mut workload, request("deny", method, json!({}))).await;
        assert_eq!(
            frames.last().unwrap().params_json()["error_code"],
            "unauthorized"
        );
    }
    let mut control = connection(agent.clone(), Portal::Control);
    let frames = rpc(&mut control, request("ping", "ping", json!({}))).await;
    success(&frames);
    let ping_params = frames.last().unwrap().params_json();
    assert_eq!(ping_params["portal"], "control");
    assert_eq!(ping_params["features"], json!(["workload_freezer"]));
    assert_eq!(ping_params["state"], "running");
    assert_eq!(ping_params["frozen"], false);
    assert_eq!(ping_params["freeze_gen"], 0);
    let denied = rpc(
        &mut control,
        request("deny", "exec", json!({"command":"true"})),
    )
    .await;
    assert_eq!(
        denied.last().unwrap().params_json()["error_code"],
        "unauthorized"
    );
    let frames = rpc(
        &mut control,
        request(
            "activate",
            "activate",
            json!({"sandbox_id":"S1","hostname":"ignored-on-resume","network":"proxy","reset_identity":false,"env":{"X":"claimed"}}),
        ),
    )
    .await;
    success(&frames);
    assert_eq!(agent.environment().await.unwrap()["X"], "claimed");
    assert_eq!(
        agent.environment().await.unwrap()["http_proxy"],
        "http://127.0.0.1:3128"
    );
    assert!(!agent.config.machine_id.exists());
    write_frame(
        &mut workload,
        &request("one", "exec", json!({"command":"sleep 0.05; printf one"})),
    )
    .await
    .unwrap();
    write_frame(&mut workload, &request("two", "info", json!({})))
        .await
        .unwrap();
    let mut complete = std::collections::BTreeSet::new();
    while complete.len() < 2 {
        let f = next(&mut workload).await;
        assert!(f.error.is_empty(), "{}", f.error);
        if f.eof {
            complete.insert(f.id);
        }
    }
    let frames = rpc(
        &mut control,
        request(
            "activate",
            "activate",
            json!({"sandbox_id":"S2","network":"none","env":{}}),
        ),
    )
    .await;
    success(&frames);
    assert!(agent.environment().await.unwrap().is_empty());
}

#[tokio::test]
async fn structured_failures_cover_files_processes_sessions_and_admission() {
    let (tmp, agent) = setup();
    let mut workload = connection(agent.clone(), Portal::Workload);
    let missing = tmp.path().join("missing");
    let binary = tmp.path().join("binary");
    std::fs::write(&binary, [0xff]).unwrap();
    for (method, params, code, target) in [
        (
            "fs_read",
            json!({"path":missing}),
            "not_found",
            missing.to_str().unwrap(),
        ),
        (
            "fs_stat",
            json!({"path":binary.join("child")}),
            "conflict",
            "child",
        ),
        ("fs_read", json!({"path":"relative"}), "invalid", "relative"),
        (
            "proc_kill",
            json!({"process_id":"absent-process"}),
            "not_found",
            "absent-process",
        ),
        (
            "session_rm",
            json!({"session_id":"absent-session"}),
            "not_found",
            "absent-session",
        ),
        (
            "exec",
            json!({"command":"","env":{"PRIVATE_VALUE":"not-for-diagnostics"}}),
            "invalid",
            "guest exec",
        ),
    ] {
        let frames = rpc(&mut workload, request("failure", method, params)).await;
        let terminal = frames.last().unwrap();
        assert_eq!(terminal.params_json()["error_code"], code, "{terminal:?}");
        assert!(terminal.error.contains(target), "{terminal:?}");
        assert!(!terminal.error.contains("not-for-diagnostics"));
    }
    let permit = agent
        .requests
        .clone()
        .acquire_many_owned(128)
        .await
        .unwrap();
    let frames = rpc(
        &mut workload,
        request("capacity", "fs_stat", json!({"path":binary})),
    )
    .await;
    assert_eq!(
        frames.last().unwrap().params_json()["error_code"],
        "resource_exhausted"
    );
    drop(permit);
    let mut control = connection(agent.clone(), Portal::Control);
    success(&rpc(&mut control, request("gate", "quiesce", json!({}))).await);
    let frames = rpc(
        &mut workload,
        request("gated", "fs_stat", json!({"path":binary})),
    )
    .await;
    assert_eq!(
        frames.last().unwrap().params_json()["error_code"],
        "quiesced"
    );
    let frames = rpc(
        &mut control,
        request(
            "clock",
            "clock_sync",
            json!({"unix_seconds":1,"nanoseconds":1_000_000_000}),
        ),
    )
    .await;
    assert_eq!(
        frames.last().unwrap().params_json()["error_code"],
        "invalid"
    );
}

#[tokio::test]
async fn exec_environment_streaming_and_disconnect_cleanup() {
    let (_tmp, agent) = setup();
    let mut stream = connection(agent.clone(), Portal::Workload);
    let frames = rpc(
        &mut stream,
        request(
            "exec",
            "exec",
            json!({"command":"printf '%s' \"$X\"; printf err >&2; head -c 1048576 /dev/zero","env":{"X":"override"}}),
        ),
    )
    .await;
    success(&frames);
    assert!(
        frames.first().unwrap().params_json()["started"]
            .as_bool()
            .unwrap()
    );
    assert!(frames.iter().any(|f| f.params_json()["stream"] == "stderr"));
    assert_eq!(
        frames.iter().map(|f| f.data.len()).sum::<usize>(),
        8 + 3 + 1048576
    );
    let f = request("lost", "exec", json!({"command":"sleep 300"}));
    write_frame(&mut stream, &f).await.unwrap();
    let started = next(&mut stream).await;
    let id = started.params_json()["process_id"]
        .as_str()
        .unwrap()
        .to_owned();
    drop(stream);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let p = agent.processes.lock().await[&id].clone();
            if p.status.lock().unwrap().exit.is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn detached_ring_and_persistent_shell() {
    let (_tmp, agent) = setup();
    let mut s = connection(agent.clone(), Portal::Workload);
    let frames = rpc(
        &mut s,
        request(
            "bg",
            "exec",
            json!({"command":"head -c 2097152 /dev/zero","detach":true}),
        ),
    )
    .await;
    success(&frames);
    let id = frames.last().unwrap().params_json()["process_id"]
        .as_str()
        .unwrap()
        .to_owned();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if agent.processes.lock().await[&id]
                .status
                .lock()
                .unwrap()
                .exit
                .is_some()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let logs = rpc(
        &mut s,
        request("logs", "proc_logs", json!({"process_id":id})),
    )
    .await;
    success(&logs);
    assert!(logs.iter().map(|f| f.data.len()).sum::<usize>() <= 1024 * 1024);
    assert_eq!(logs[0].params_json()["truncated"], true);
    let created = rpc(&mut s, request("sc", "session_create", json!({}))).await;
    success(&created);
    let id = created.last().unwrap().params_json()["session_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let a = rpc(
        &mut s,
        request(
            "sa",
            "exec",
            json!({"session_id":id,"command":"cd /tmp; SECRET_STATE=kept"}),
        ),
    )
    .await;
    success(&a);
    let b = rpc(
        &mut s,
        request(
            "sb",
            "exec",
            json!({"session_id":id,"command":"printf '%s:%s' \"$PWD\" \"$SECRET_STATE\""}),
        ),
    )
    .await;
    success(&b);
    assert_eq!(output(&b), "/tmp:kept");
    let removed = rpc(
        &mut s,
        request("sr", "session_rm", json!({"session_id":id})),
    )
    .await;
    success(&removed);
}

#[tokio::test]
async fn files_rollback_and_basic_operations() {
    use std::os::unix::fs::PermissionsExt;

    let (tmp, agent) = setup();
    let target = tmp.path().join("data");
    std::fs::write(&target, b"original").unwrap();
    let (mut stream, server) = connection_joinable(agent.clone(), Portal::Workload);
    let mut first = request("write", "fs_write", json!({"path":target}));
    first.data = b"partial".to_vec();
    first.eof = false;
    write_frame(&mut stream, &first).await.unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while agent.requests.available_permits() == 128 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "server did not admit streaming fs_write"
        );
        tokio::task::yield_now().await;
    }
    drop(stream);
    server.await.unwrap();
    while agent.requests.available_permits() != 128 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "aborted fs_write did not release request permit"
        );
        tokio::task::yield_now().await;
    }
    assert_eq!(std::fs::read(&target).unwrap(), b"original");
    let mut stream = connection(agent.clone(), Portal::Workload);
    first.eof = true;
    first.id = "full".into();
    success(&rpc(&mut stream, first).await);
    assert_eq!(std::fs::read(&target).unwrap(), b"partial");
    let created = tmp.path().join("default-mode");
    let mut create_req = request("create", "fs_write", json!({"path":created}));
    create_req.data = b"secret-mode".to_vec();
    success(&rpc(&mut stream, create_req).await);
    assert_eq!(
        std::fs::metadata(&created).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let frames = rpc(
        &mut stream,
        request("read", "fs_read", json!({"path":target})),
    )
    .await;
    success(&frames);
    assert_eq!(output(&frames), "partial");

    let subdir = tmp.path().join("nested/dir");
    success(
        &rpc(
            &mut stream,
            request("mkdir", "fs_mkdir", json!({"path":subdir})),
        )
        .await,
    );
    let moved = subdir.join("moved");
    success(
        &rpc(
            &mut stream,
            request(
                "rename",
                "fs_rename",
                json!({"path":target,"destination":moved}),
            ),
        )
        .await,
    );
    let stat = rpc(
        &mut stream,
        request("stat", "fs_stat", json!({"path":moved})),
    )
    .await;
    success(&stat);
    assert_eq!(stat.last().unwrap().params_json()["size"], "7");
    let listed = rpc(
        &mut stream,
        request("list", "fs_list", json!({"path":subdir})),
    )
    .await;
    success(&listed);
    assert_eq!(
        listed.last().unwrap().params_json()["entries"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    success(
        &rpc(
            &mut stream,
            request("rm", "fs_rm", json!({"path":tmp.path().join("nested")})),
        )
        .await,
    );
    assert!(!tmp.path().join("nested").exists());
}

#[tokio::test]
async fn fs_rm_honors_recursive_flag() {
    let (tmp, agent) = setup();
    let mut stream = connection(agent.clone(), Portal::Workload);
    let dir = tmp.path().join("nonempty");
    let file = dir.join("keep.txt");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(&file, b"important").unwrap();

    // Non-boolean recursive must fail closed with Invalid.
    let bad = rpc(
        &mut stream,
        request(
            "rm-bad",
            "fs_rm",
            json!({"path": dir, "recursive": "false"}),
        ),
    )
    .await;
    assert_eq!(bad.last().unwrap().params_json()["error_code"], "invalid");
    assert!(file.exists());

    // recursive=false on a non-empty directory must fail with Conflict and keep contents intact.
    let denied = rpc(
        &mut stream,
        request(
            "rm-nonrec",
            "fs_rm",
            json!({"path": dir, "recursive": false}),
        ),
    )
    .await;
    assert_eq!(
        denied.last().unwrap().params_json()["error_code"],
        "conflict"
    );
    assert!(file.exists());

    // recursive=false on a regular file and then an empty directory succeeds.
    success(
        &rpc(
            &mut stream,
            request(
                "rm-file",
                "fs_rm",
                json!({"path": file, "recursive": false}),
            ),
        )
        .await,
    );
    assert!(!file.exists());
    success(
        &rpc(
            &mut stream,
            request(
                "rm-empty",
                "fs_rm",
                json!({"path": dir, "recursive": false}),
            ),
        )
        .await,
    );
    assert!(!dir.exists());
}

async fn rpc_timed(s: &mut UnixStream, f: Frame, timeout: Duration) -> Option<Vec<Frame>> {
    let id = f.id.clone();
    write_frame(s, &f).await.unwrap();
    let mut frames = Vec::new();
    tokio::time::timeout(timeout, async {
        loop {
            let f = read_frame(s).await.unwrap().unwrap();
            assert_eq!(f.id, id);
            let done = f.eof;
            frames.push(f);
            if done {
                break;
            }
        }
    })
    .await
    .ok()?;
    Some(frames)
}

#[tokio::test]
async fn filesystem_fifo_rejection_releases_rpc_slots() {
    let (tmp, agent) = setup();
    let fifo = tmp.path().join("fifo");
    let fifo_c = CString::new(fifo.as_os_str().as_bytes()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(fifo_c.as_ptr(), 0o600) }, 0);

    // Collect rejection outcome first; assertions happen only after cleanup so
    // a blocking implementation cannot hang this test command.
    let mut reader = connection(agent.clone(), Portal::Workload);
    let outcome = rpc_timed(
        &mut reader,
        request("fifo-read", "fs_read", json!({"path":fifo})),
        Duration::from_secs(5),
    )
    .await;
    // A writer owned by the test releases any blocked open() so a failing run
    // can report the timeout and clean up the child.
    let rescue = unsafe { libc::open(fifo_c.as_ptr(), libc::O_RDWR | libc::O_NONBLOCK) };
    assert!(
        rescue >= 0,
        "rescue open: {}",
        std::io::Error::last_os_error()
    );
    let recovered = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if agent.requests.available_permits() == 128 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert_eq!(unsafe { libc::close(rescue) }, 0);
    recovered.expect("FIFO handler did not release workload RPC permit");

    let frames = outcome.expect("fs_read on a FIFO hung instead of being rejected");
    let last = frames.last().unwrap();
    assert!(!last.error.is_empty(), "fs_read on a FIFO must be rejected");
    assert!(
        last.error.contains("regular"),
        "fs_read rejection must name the regular-file requirement: {}",
        last.error
    );

    // More sequential FIFO rejections than the global slot capacity prove
    // every rejected admission released its permit: a single leak per request
    // would surface as "request capacity exhausted" within 128 iterations,
    // which cannot satisfy the regular-file assertion.
    let mut stream = connection(agent.clone(), Portal::Workload);
    for i in 0..130u32 {
        let frames = rpc_timed(
            &mut stream,
            request(&format!("fifo-{i}"), "fs_read", json!({"path":fifo})),
            Duration::from_secs(5),
        )
        .await
        .unwrap_or_else(|| panic!("fs_read FIFO rejection #{i} hung"));
        let last = frames.last().unwrap();
        assert!(
            last.error.contains("regular"),
            "#{i} fs_read must fail as non-regular, not as capacity exhaustion: {}",
            last.error
        );
    }
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if agent.requests.available_permits() == 128 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("FIFO rejection stress leaked workload RPC permits");

    // Dropped-connection case, kept separate from the rescue phase above so
    // the rescue FD cannot mask whether a dropped connection releases its slot.
    let (mut lost, lost_server) = connection_joinable(agent.clone(), Portal::Workload);
    write_frame(&mut lost, &request("lost", "fs_read", json!({"path":fifo})))
        .await
        .unwrap();
    drop(lost);
    tokio::time::timeout(Duration::from_secs(5), lost_server)
        .await
        .expect("server did not observe the disconnect")
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if agent.requests.available_permits() == 128 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("disconnected FIFO request held a workload RPC permit");

    // Concurrent ordinary requests still complete normally.
    let mut a = connection(agent.clone(), Portal::Workload);
    let mut b = connection(agent.clone(), Portal::Workload);
    let (ra, rb) = tokio::join!(
        rpc(&mut a, request("info-a", "info", json!({}))),
        rpc(&mut b, request("info-b", "info", json!({}))),
    );
    success(&ra);
    success(&rb);

    // Rejection must not rewrite the FIFO or turn it into a regular file.
    assert!(
        std::fs::symlink_metadata(&fifo)
            .unwrap()
            .file_type()
            .is_fifo()
    );

    // Ordinary file behavior is preserved: full read, offset/length and EOF.
    let data = tmp.path().join("data");
    std::fs::write(&data, b"hello world").unwrap();
    let frames = rpc(
        &mut stream,
        request("full", "fs_read", json!({"path":data})),
    )
    .await;
    success(&frames);
    assert_eq!(output(&frames), "hello world");
    let frames = rpc(
        &mut stream,
        request("offset", "fs_read", json!({"path":data,"offset":6})),
    )
    .await;
    success(&frames);
    assert_eq!(output(&frames), "world");
    let frames = rpc(
        &mut stream,
        request(
            "window",
            "fs_read",
            json!({"path":data,"offset":6,"length":2}),
        ),
    )
    .await;
    success(&frames);
    assert_eq!(output(&frames), "wo");
    let frames = rpc(
        &mut stream,
        request("eof", "fs_read", json!({"path":data,"offset":11})),
    )
    .await;
    success(&frames);
    assert_eq!(output(&frames), "");
    assert_eq!(frames.last().unwrap().params_json()["bytes"], "0");

    // fs_read still follows a symlink to a regular file.
    let link = tmp.path().join("link");
    std::os::unix::fs::symlink(&data, &link).unwrap();
    let frames = rpc(
        &mut stream,
        request("link-read", "fs_read", json!({"path":link})),
    )
    .await;
    success(&frames);
    assert_eq!(output(&frames), "hello world");

    // Directories are rejected promptly as non-regular files.
    let frames = rpc(
        &mut stream,
        request("dir", "fs_read", json!({"path":tmp.path()})),
    )
    .await;
    let last = frames.last().unwrap();
    assert!(!last.error.is_empty());
    assert!(last.error.contains("regular"), "{}", last.error);
}

#[tokio::test]
async fn raw_port_forward_supports_half_close() {
    let (_tmp, agent) = setup();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        let (mut s, _) = listener.accept().await.unwrap();
        let mut data = Vec::new();
        s.read_to_end(&mut data).await.unwrap();
        assert_eq!(data, b"request");
        s.write_all(b"response-after-fin").await.unwrap();
        s.shutdown().await.unwrap();
    });
    let mut stream = connection(agent, Portal::Workload);
    write_frame(
        &mut stream,
        &request("p", "port_forward", json!({"port":port})),
    )
    .await
    .unwrap();
    assert_eq!(next(&mut stream).await.params_json()["ready"], true);
    stream.write_all(b"request").await.unwrap();
    stream.shutdown().await.unwrap();
    let mut data = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut data))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(data, b"response-after-fin");
    server.await.unwrap();
}

#[tokio::test]
async fn pty_is_real_terminal_and_resize() {
    let (_tmp, agent) = setup();
    let mut s = connection(agent, Portal::Workload);
    let mut open = request(
        "pty",
        "pty_open",
        json!({"command":"test -t 0 && printf 'ready\\n'; IFS= read -r _; stty size","rows":24,"cols":80}),
    );
    open.eof = false;
    write_frame(&mut s, &open).await.unwrap();
    let first = next(&mut s).await;
    assert!(first.error.is_empty(), "{}", first.error);
    let id = first.params_json()["process_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let mut terminal = Vec::new();
    while !String::from_utf8_lossy(&terminal).contains("ready") {
        let f = next(&mut s).await;
        assert!(f.error.is_empty(), "{}", f.error);
        if f.id == "pty" {
            terminal.extend(f.data);
        }
        assert!(!f.eof, "pty exited before signaling ready");
    }
    write_frame(
        &mut s,
        &request(
            "resize",
            "pty_resize",
            json!({"process_id":id,"rows":30,"cols":100}),
        ),
    )
    .await
    .unwrap();
    let mut resized = false;
    let mut pty_done = false;
    while !resized {
        let f = next(&mut s).await;
        assert!(f.error.is_empty(), "{}", f.error);
        if f.id == "resize" && f.eof {
            resized = true;
        } else if f.id == "pty" {
            terminal.extend(f.data);
            if f.eof {
                pty_done = true;
            }
        }
    }
    write_frame(
        &mut s,
        &Frame {
            id: "pty".into(),
            data: b"\n".to_vec(),
            eof: true,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    while !pty_done {
        let f = next(&mut s).await;
        assert!(f.error.is_empty(), "{}", f.error);
        if f.id == "pty" {
            terminal.extend(f.data);
            if f.eof {
                pty_done = true;
            }
        }
    }
    let out = String::from_utf8(terminal).unwrap();
    assert!(out.contains("ready"), "missing ready marker: {out:?}");
    assert!(
        out.contains("30 100"),
        "pty resize did not take effect: {out:?}"
    );
}

#[tokio::test]
async fn session_create_rejects_invalid_shell_env_keys() {
    let (_tmp, agent) = setup();
    let mut workload = connection(agent.clone(), Portal::Workload);
    let mut control = connection(agent.clone(), Portal::Control);

    for bad_key in ["BAD-KEY", "A; echo pwn", "1LEADING_DIGIT"] {
        let res = rpc(
            &mut workload,
            request("sc-bad", "session_create", json!({"env": {bad_key: "1"}})),
        )
        .await;
        assert_eq!(
            res.last().unwrap().params_json()["error_code"],
            "invalid",
            "expected invalid for session_create key {bad_key:?}: {:?}",
            res.last()
        );
    }

    // Activation environment containing an invalid shell key must also reject session_create.
    success(
        &rpc(
            &mut control,
            request(
                "act-bad",
                "activate",
                json!({"sandbox_id": "S-BAD", "network": "none", "env": {"ACT-BAD": "1"}}),
            ),
        )
        .await,
    );
    let res = rpc(
        &mut workload,
        request("sc-act", "session_create", json!({})),
    )
    .await;
    assert_eq!(
        res.last().unwrap().params_json()["error_code"],
        "invalid",
        "expected invalid when activation env has bad shell key: {:?}",
        res.last()
    );

    let listed = rpc(&mut workload, request("sl", "session_list", json!({}))).await;
    success(&listed);
    assert_eq!(listed.last().unwrap().params_json()["sessions"], json!([]));
}

#[tokio::test]
async fn session_exec_invalid_params_preserve_healthy_session_and_state() {
    let (_tmp, agent) = setup();
    let mut s = connection(agent.clone(), Portal::Workload);

    let created = rpc(
        &mut s,
        request(
            "sc",
            "session_create",
            json!({"env": {"SESS_DEFAULT": "from_create"}}),
        ),
    )
    .await;
    success(&created);
    let id = created.last().unwrap().params_json()["session_id"]
        .as_str()
        .unwrap()
        .to_owned();

    // Establish working directory and user shell variable state.
    success(
        &rpc(
            &mut s,
            request(
                "init",
                "exec",
                json!({"session_id": id, "command": "cd /tmp; USER_VAR=keep_me"}),
            ),
        )
        .await,
    );

    // Every pre-execution parameter validation error must return `invalid`,
    // keep the healthy session alive, and leave `session.injected` untouched.
    for (name, params) in [
        ("missing_command", json!({"session_id": id})),
        (
            "non_string_command",
            json!({"session_id": id, "command": 123}),
        ),
        (
            "non_string_cwd",
            json!({"session_id": id, "command": "true", "cwd": 42}),
        ),
        (
            "bad_env_key",
            json!({"session_id": id, "command": "true", "env": {"BAD-KEY": "1"}}),
        ),
        (
            "non_string_cwd_with_user_var",
            json!({"session_id": id, "command": "true", "cwd": 42, "env": {"USER_VAR": "should_not_pollute"}}),
        ),
        (
            "missing_command_with_user_var",
            json!({"session_id": id, "env": {"USER_VAR": "should_not_pollute"}}),
        ),
    ] {
        let res = rpc(&mut s, request(name, "exec", params)).await;
        assert_eq!(
            res.last().unwrap().params_json()["error_code"],
            "invalid",
            "{name}: {:?}",
            res.last()
        );
    }

    // Session must still be listed and retain its cwd, user shell var, and defaults.
    let listed = rpc(&mut s, request("sl", "session_list", json!({}))).await;
    success(&listed);
    assert_eq!(
        listed.last().unwrap().params_json()["sessions"],
        json!([id])
    );

    let check = rpc(
        &mut s,
        request(
            "check",
            "exec",
            json!({"session_id": id, "command": "printf '%s:%s:%s' \"$PWD\" \"$USER_VAR\" \"$SESS_DEFAULT\""}),
        ),
    )
    .await;
    success(&check);
    assert_eq!(output(&check), "/tmp:keep_me:from_create");

    // Dead shell cleanup must still remove the session when the shell exits.
    let exited = rpc(
        &mut s,
        request(
            "die",
            "exec",
            json!({"session_id": id, "command": "exit 0"}),
        ),
    )
    .await;
    assert_eq!(
        exited.last().unwrap().params_json()["error_code"],
        "conflict",
        "{:?}",
        exited.last()
    );
    let listed_after = rpc(&mut s, request("sl2", "session_list", json!({}))).await;
    success(&listed_after);
    assert_eq!(
        listed_after.last().unwrap().params_json()["sessions"],
        json!([])
    );
}

#[tokio::test]
async fn session_env_injection_override_and_unset_behavior() {
    let (_tmp, agent) = setup();
    let mut control = connection(agent.clone(), Portal::Control);
    let mut workload = connection(agent.clone(), Portal::Workload);

    success(
        &rpc(
            &mut control,
            request(
                "act1",
                "activate",
                json!({"sandbox_id": "S-ENV", "network": "none", "env": {"ACT_VAR": "act1", "SHARED": "from_act"}}),
            ),
        )
        .await,
    );
    let created = rpc(
        &mut workload,
        request(
            "sc",
            "session_create",
            json!({"env": {"SESS_VAR": "sess1", "SHARED": "from_sess"}}),
        ),
    )
    .await;
    success(&created);
    let id = created.last().unwrap().params_json()["session_id"]
        .as_str()
        .unwrap()
        .to_owned();

    // Per-exec env injects EXEC_VAR and overrides SHARED.
    let r1 = rpc(
        &mut workload,
        request(
            "e1",
            "exec",
            json!({
                "session_id": id,
                "command": "printf '%s|%s|%s|%s' \"$ACT_VAR\" \"$SESS_VAR\" \"$EXEC_VAR\" \"$SHARED\"",
                "env": {"EXEC_VAR": "exec1", "SHARED": "from_exec"}
            }),
        ),
    )
    .await;
    success(&r1);
    assert_eq!(output(&r1), "act1|sess1|exec1|from_exec");

    // Next exec omits EXEC_VAR and SHARED override: EXEC_VAR is unset, SHARED returns to session default.
    let r2 = rpc(
        &mut workload,
        request(
            "e2",
            "exec",
            json!({
                "session_id": id,
                "command": "printf '%s|%s|%s|%s' \"$ACT_VAR\" \"$SESS_VAR\" \"$EXEC_VAR\" \"$SHARED\""
            }),
        ),
    )
    .await;
    success(&r2);
    assert_eq!(output(&r2), "act1|sess1||from_sess");

    // Updating activation env to drop ACT_VAR causes subsequent exec to unset ACT_VAR.
    success(
        &rpc(
            &mut control,
            request(
                "act2",
                "activate",
                json!({"sandbox_id": "S-ENV", "network": "none", "env": {}}),
            ),
        )
        .await,
    );
    let r3 = rpc(
        &mut workload,
        request(
            "e3",
            "exec",
            json!({
                "session_id": id,
                "command": "printf '%s|%s|%s|%s' \"$ACT_VAR\" \"$SESS_VAR\" \"$EXEC_VAR\" \"$SHARED\""
            }),
        ),
    )
    .await;
    success(&r3);
    assert_eq!(output(&r3), "|sess1||from_sess");
}

#[tokio::test]
async fn workload_latch_lifecycle_idempotency_abort_and_reclaim() {
    let (tmp, agent) = setup();
    let sample = tmp.path().join("sample");
    std::fs::write(&sample, b"ok").unwrap();
    let mut control = connection(agent.clone(), Portal::Control);
    let mut workload = connection(agent.clone(), Portal::Workload);

    // 1. Freeze op-A -> gen=1, idempotent retry keeps gen=1, competing op-B returns conflict.
    let f1 = rpc(
        &mut control,
        request("fr1", "freeze", json!({"op_id": "op-A"})),
    )
    .await;
    success(&f1);
    let p1 = f1.last().unwrap().params_json();
    assert_eq!(p1["frozen"], true);
    assert_eq!(p1["op_id"], "op-A");
    assert_eq!(p1["freeze_gen"], 1);

    let f1_dup = rpc(
        &mut control,
        request("fr1b", "freeze", json!({"op_id": "op-A"})),
    )
    .await;
    success(&f1_dup);
    assert_eq!(f1_dup.last().unwrap().params_json()["freeze_gen"], 1);

    let f_conflict = rpc(
        &mut control,
        request("fr2", "freeze", json!({"op_id": "op-B"})),
    )
    .await;
    let cp = f_conflict.last().unwrap().params_json();
    assert_eq!(cp["error_code"], "conflict");
    assert_eq!(cp["frozen"], true);
    assert_eq!(cp["op_id"], "op-A");
    assert_eq!(cp["freeze_gen"], 1);

    // While frozen: workload ops fail with quiesced, info works, control methods on workload return unauthorized.
    for method in ["freeze", "thaw"] {
        let denied = rpc(&mut workload, request("unauth", method, json!({}))).await;
        assert_eq!(
            denied.last().unwrap().params_json()["error_code"],
            "unauthorized"
        );
    }
    let gated = rpc(
        &mut workload,
        request("stat", "fs_stat", json!({"path": sample})),
    )
    .await;
    assert_eq!(
        gated.last().unwrap().params_json()["error_code"],
        "quiesced"
    );
    let info = rpc(&mut workload, request("info1", "info", json!({}))).await;
    success(&info);
    assert_eq!(info.last().unwrap().params_json()["frozen"], true);
    assert_eq!(info.last().unwrap().params_json()["quiesced"], false);

    // Raw port_forward is also gated while frozen.
    let mut pf = connection(agent.clone(), Portal::Workload);
    write_frame(
        &mut pf,
        &request("pf", "port_forward", json!({"port": 8080})),
    )
    .await
    .unwrap();
    let pf_reply = next(&mut pf).await;
    assert_eq!(pf_reply.params_json()["error_code"], "quiesced");

    // activate(keep_frozen=false) cannot bypass freeze; activate(keep_frozen=true) succeeds and stays frozen.
    let act_bypass = rpc(
        &mut control,
        request(
            "act-bypass",
            "activate",
            json!({"sandbox_id": "S-FRZ", "network": "none"}),
        ),
    )
    .await;
    assert_eq!(
        act_bypass.last().unwrap().params_json()["error_code"],
        "conflict"
    );
    let act_keep = rpc(
        &mut control,
        request(
            "act-keep",
            "activate",
            json!({"sandbox_id": "S-FRZ", "network": "none", "keep_frozen": true}),
        ),
    )
    .await;
    success(&act_keep);
    assert_eq!(act_keep.last().unwrap().params_json()["frozen"], true);
    assert_eq!(act_keep.last().unwrap().params_json()["op_id"], "op-A");
    assert_eq!(act_keep.last().unwrap().params_json()["freeze_gen"], 1);

    // Mismatched thaw fails; exact (op-A, 1) succeeds and is idempotent; late freeze(op-A) is rejected.
    let bad_thaw = rpc(
        &mut control,
        request("th-bad", "thaw", json!({"op_id": "op-A", "freeze_gen": 2})),
    )
    .await;
    assert_eq!(
        bad_thaw.last().unwrap().params_json()["error_code"],
        "conflict"
    );

    let th1 = rpc(
        &mut control,
        request("th1", "thaw", json!({"op_id": "op-A", "freeze_gen": 1})),
    )
    .await;
    success(&th1);
    assert_eq!(th1.last().unwrap().params_json()["frozen"], false);
    assert_eq!(th1.last().unwrap().params_json()["freeze_gen"], 1);

    let th1_dup = rpc(
        &mut control,
        request("th1b", "thaw", json!({"op_id": "op-A", "freeze_gen": 1})),
    )
    .await;
    success(&th1_dup);
    assert_eq!(th1_dup.last().unwrap().params_json()["frozen"], false);

    let late = rpc(
        &mut control,
        request("late", "freeze", json!({"op_id": "op-A"})),
    )
    .await;
    assert_eq!(late.last().unwrap().params_json()["error_code"], "conflict");
    assert_eq!(late.last().unwrap().params_json()["frozen"], false);

    // 2. Thaw does not clear independent manual_quiesced.
    success(&rpc(&mut control, request("q", "quiesce", json!({}))).await);
    let f2 = rpc(
        &mut control,
        request("fr-q", "freeze", json!({"op_id": "op-B"})),
    )
    .await;
    success(&f2);
    assert_eq!(f2.last().unwrap().params_json()["freeze_gen"], 2);
    success(
        &rpc(
            &mut control,
            request("th-q", "thaw", json!({"op_id": "op-B", "freeze_gen": 2})),
        )
        .await,
    );
    let info_q = rpc(&mut workload, request("info-q", "info", json!({}))).await;
    success(&info_q);
    assert_eq!(info_q.last().unwrap().params_json()["frozen"], false);
    assert_eq!(info_q.last().unwrap().params_json()["quiesced"], true);
    let gated_q = rpc(
        &mut workload,
        request("stat-q", "fs_stat", json!({"path": sample})),
    )
    .await;
    assert_eq!(
        gated_q.last().unwrap().params_json()["error_code"],
        "quiesced"
    );

    // 3. Abort on Running retires op-C and blocks late freeze(op-C).
    let ab_run = rpc(
        &mut control,
        request("ab-c", "thaw", json!({"op_id": "op-C", "abort": true})),
    )
    .await;
    success(&ab_run);
    let late_c = rpc(
        &mut control,
        request("fr-c", "freeze", json!({"op_id": "op-C"})),
    )
    .await;
    assert_eq!(
        late_c.last().unwrap().params_json()["error_code"],
        "conflict"
    );

    // 4. Abort on matching Frozen thaws and retires op-D; wrong-op abort preserves op-F and retires op-E.
    success(
        &rpc(
            &mut control,
            request("fr-d", "freeze", json!({"op_id": "op-D"})),
        )
        .await,
    );
    let ab_d = rpc(
        &mut control,
        request("ab-d", "thaw", json!({"op_id": "op-D", "abort": true})),
    )
    .await;
    success(&ab_d);
    assert_eq!(ab_d.last().unwrap().params_json()["frozen"], false);

    let f_f = rpc(
        &mut control,
        request("fr-f", "freeze", json!({"op_id": "op-F"})),
    )
    .await;
    success(&f_f);
    let gen_f = f_f.last().unwrap().params_json()["freeze_gen"]
        .as_u64()
        .unwrap();
    let ab_wrong = rpc(
        &mut control,
        request("ab-e", "thaw", json!({"op_id": "op-E", "abort": true})),
    )
    .await;
    assert_eq!(
        ab_wrong.last().unwrap().params_json()["error_code"],
        "conflict"
    );
    // Reclaim thaw with wrong gen fails; exact gen succeeds and retires op-F.
    let bad_rec = rpc(
        &mut control,
        request(
            "rec-bad",
            "thaw",
            json!({"freeze_gen": gen_f + 1, "reclaim": true}),
        ),
    )
    .await;
    assert_eq!(
        bad_rec.last().unwrap().params_json()["error_code"],
        "conflict"
    );
    let rec_ok = rpc(
        &mut control,
        request(
            "rec-ok",
            "thaw",
            json!({"freeze_gen": gen_f, "reclaim": true}),
        ),
    )
    .await;
    success(&rec_ok);
    // Late op-E (retired during wrong-op abort) and op-F are both retired.
    for retired in ["op-E", "op-F"] {
        let r = rpc(
            &mut control,
            request("fr-ret", "freeze", json!({"op_id": retired})),
        )
        .await;
        assert_eq!(r.last().unwrap().params_json()["error_code"], "conflict");
    }

    // 5. Two-phase activate on Running: keep_frozen=true sets manual_quiesced=true; keep_frozen=false opens it.
    let act1 = rpc(
        &mut control,
        request(
            "act-p1",
            "activate",
            json!({"sandbox_id": "S-RUN", "network": "none", "keep_frozen": true}),
        ),
    )
    .await;
    success(&act1);
    assert_eq!(act1.last().unwrap().params_json()["frozen"], false);
    let info_p1 = rpc(&mut workload, request("info-p1", "info", json!({}))).await;
    success(&info_p1);
    assert_eq!(info_p1.last().unwrap().params_json()["quiesced"], true);
    let act2 = rpc(
        &mut control,
        request(
            "act-p2",
            "activate",
            json!({"sandbox_id": "S-RUN", "network": "none", "keep_frozen": false}),
        ),
    )
    .await;
    success(&act2);
    let info_p2 = rpc(&mut workload, request("info-p2", "info", json!({}))).await;
    success(&info_p2);
    assert_eq!(info_p2.last().unwrap().params_json()["active"], true);
    assert_eq!(info_p2.last().unwrap().params_json()["quiesced"], false);
    assert_eq!(info_p2.last().unwrap().params_json()["frozen"], false);
}

#[tokio::test]
async fn restart_recovery_reconciles_kernel_freeze_state_and_timeouts() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().unwrap();
    let cgroup_dir = tmp.path().join("workload");
    std::fs::create_dir(&cgroup_dir).unwrap();
    std::fs::write(cgroup_dir.join("cgroup.procs"), b"").unwrap();
    std::fs::write(cgroup_dir.join("cgroup.freeze"), b"1\n").unwrap();
    std::fs::write(cgroup_dir.join("cgroup.events"), b"populated 1\nfrozen 1\n").unwrap();

    // Case 1: Agent restarts while kernel cgroup.freeze == 1 and frozen == 1 -> fail-closed Frozen.
    let agent = Agent::init(Config {
        env_file: tmp.path().join("sandbox.env"),
        machine_id: tmp.path().join("machine-id"),
        uid: unsafe { libc::geteuid() },
        gid: unsafe { libc::getegid() },
        workload_cgroup: Some(cgroup_dir.clone()),
    })
    .await
    .unwrap();
    let mut control = connection(agent.clone(), Portal::Control);
    let mut workload = connection(agent.clone(), Portal::Workload);

    let ping = rpc(&mut control, request("ping", "ping", json!({}))).await;
    success(&ping);
    let pp = ping.last().unwrap().params_json();
    assert_eq!(pp["state"], "frozen");
    assert_eq!(pp["frozen"], true);
    assert_eq!(pp["op_id"], "agent-restart-recovered");
    assert_eq!(pp["freeze_gen"], 1);

    let exec_blocked = rpc(
        &mut workload,
        request("ex", "exec", json!({"command": "true"})),
    )
    .await;
    assert_eq!(
        exec_blocked.last().unwrap().params_json()["error_code"],
        "quiesced"
    );

    // Host Rebind activates with keep_frozen=true, then thaws via reclaim=true.
    let act = rpc(
        &mut control,
        request(
            "act",
            "activate",
            json!({"sandbox_id": "S-REC", "network": "none", "keep_frozen": true}),
        ),
    )
    .await;
    success(&act);
    assert_eq!(act.last().unwrap().params_json()["frozen"], true);
    assert_eq!(act.last().unwrap().params_json()["freeze_gen"], 1);

    success(
        &rpc(
            &mut control,
            request("rec", "thaw", json!({"freeze_gen": 1, "reclaim": true})),
        )
        .await,
    );
    let ex_ok = rpc(
        &mut workload,
        request("ex2", "exec", json!({"command": "printf ok"})),
    )
    .await;
    success(&ex_ok);
    assert_eq!(output(&ex_ok), "ok");
    // Simulated pre_exec wrote "0\n" into cgroup.procs.
    assert!(
        std::fs::read_to_string(cgroup_dir.join("cgroup.procs"))
            .unwrap()
            .contains("0\n")
    );

    // Case 2: Restart while cgroup.freeze == 1 but cgroup.events never transitions to frozen 1 -> Failed.
    std::fs::write(cgroup_dir.join("cgroup.freeze"), b"1\n").unwrap();
    std::fs::write(cgroup_dir.join("cgroup.events"), b"populated 1\nfrozen 0\n").unwrap();
    let freezer_failed = sandbox_agent::freezer::Freezer::open_workload_dir(
        &cgroup_dir,
        false,
        Duration::from_millis(60),
        None,
    )
    .await
    .unwrap();
    let agent_failed = Agent::with_freezer(
        Config {
            env_file: tmp.path().join("sandbox2.env"),
            machine_id: tmp.path().join("machine-id2"),
            uid: unsafe { libc::geteuid() },
            gid: unsafe { libc::getegid() },
            workload_cgroup: Some(cgroup_dir.clone()),
        },
        freezer_failed,
    );
    let mut ctrl2 = connection(agent_failed.clone(), Portal::Control);
    let mut wl2 = connection(agent_failed.clone(), Portal::Workload);
    let ping2 = rpc(&mut ctrl2, request("p2", "ping", json!({}))).await;
    success(&ping2);
    assert_eq!(ping2.last().unwrap().params_json()["state"], "failed");
    let blocked2 = rpc(&mut wl2, request("e2", "exec", json!({"command": "true"}))).await;
    assert_eq!(
        blocked2.last().unwrap().params_json()["error_code"],
        "quiesced"
    );
    // Freeze cannot bypass Failed state even if reclaim=true is passed; only thaw(reclaim=true) recovers.
    let failed_freeze = rpc(
        &mut ctrl2,
        request(
            "fr-fail",
            "freeze",
            json!({"op_id": "op-failed-reclaim", "reclaim": true}),
        ),
    )
    .await;
    assert_eq!(
        failed_freeze.last().unwrap().params_json()["error_code"],
        "conflict"
    );
    let ping2_still_failed = rpc(&mut ctrl2, request("p2f", "ping", json!({}))).await;
    assert_eq!(
        ping2_still_failed.last().unwrap().params_json()["state"],
        "failed"
    );
    // Reclaim thaw recovers Failed -> Running.
    success(
        &rpc(
            &mut ctrl2,
            request("rec2", "thaw", json!({"freeze_gen": 1, "reclaim": true})),
        )
        .await,
    );
    let ping2_after = rpc(&mut ctrl2, request("p2b", "ping", json!({}))).await;
    assert_eq!(
        ping2_after.last().unwrap().params_json()["state"],
        "running"
    );

    // Case 3: Freeze timeout when cgroup.events is read-only (stuck at frozen 0) rolls back to Running and retires op_id.
    let events_path = cgroup_dir.join("cgroup.events");
    std::fs::set_permissions(&events_path, std::fs::Permissions::from_mode(0o444)).unwrap();
    let freeze_timeout = rpc(
        &mut ctrl2,
        request("fr-to", "freeze", json!({"op_id": "op-timeout"})),
    )
    .await;
    assert_eq!(
        freeze_timeout.last().unwrap().params_json()["error_code"],
        "internal"
    );
    std::fs::set_permissions(&events_path, std::fs::Permissions::from_mode(0o644)).unwrap();
    let ping3 = rpc(&mut ctrl2, request("p3", "ping", json!({}))).await;
    assert_eq!(ping3.last().unwrap().params_json()["state"], "running");
    // op-timeout was retired on rollback.
    let retry_retired = rpc(
        &mut ctrl2,
        request("fr-ret", "freeze", json!({"op_id": "op-timeout"})),
    )
    .await;
    assert_eq!(
        retry_retired.last().unwrap().params_json()["error_code"],
        "conflict"
    );

    // Case 4: Restart with empty/pruned workload cgroup (cgroup.freeze == 0) while latch_file exists
    // re-arms cgroup.freeze = 1 and initializes into Frozen(agent-restart-recovered); thaw clears it.
    let latch_file = tmp.path().join("sandbox-agent.freeze");
    std::fs::write(&latch_file, b"1\n").unwrap();
    std::fs::write(cgroup_dir.join("cgroup.freeze"), b"0\n").unwrap();
    std::fs::write(cgroup_dir.join("cgroup.events"), b"populated 0\nfrozen 0\n").unwrap();
    let freezer_marker = sandbox_agent::freezer::Freezer::open_workload_dir(
        &cgroup_dir,
        false,
        Duration::from_millis(200),
        Some(latch_file.clone()),
    )
    .await
    .unwrap();
    let agent_marker = Agent::with_freezer(
        Config {
            env_file: tmp.path().join("sandbox3.env"),
            machine_id: tmp.path().join("machine-id3"),
            uid: unsafe { libc::geteuid() },
            gid: unsafe { libc::getegid() },
            workload_cgroup: Some(cgroup_dir.clone()),
        },
        freezer_marker,
    );
    assert_eq!(
        std::fs::read_to_string(cgroup_dir.join("cgroup.freeze")).unwrap(),
        "1\n"
    );
    let mut ctrl3 = connection(agent_marker.clone(), Portal::Control);
    let ping4 = rpc(&mut ctrl3, request("p4", "ping", json!({}))).await;
    success(&ping4);
    assert_eq!(ping4.last().unwrap().params_json()["state"], "frozen");
    assert_eq!(
        ping4.last().unwrap().params_json()["op_id"],
        "agent-restart-recovered"
    );
    success(
        &rpc(
            &mut ctrl3,
            request("th4", "thaw", json!({"freeze_gen": 1, "reclaim": true})),
        )
        .await,
    );
    assert!(!latch_file.exists());
    let ping4_after = rpc(&mut ctrl3, request("p4b", "ping", json!({}))).await;
    assert_eq!(
        ping4_after.last().unwrap().params_json()["state"],
        "running"
    );
}

#[tokio::test]
async fn failed_state_recovers_via_reclaim_with_nonzero_gen_and_info_reports_gated_states() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().unwrap();
    let cgroup_dir = tmp.path().join("workload");
    std::fs::create_dir(&cgroup_dir).unwrap();
    std::fs::write(cgroup_dir.join("cgroup.procs"), b"").unwrap();

    // Case 1: Startup with kernel_freeze=0 while events stay frozen=1 times out into Failed(last_gen=1),
    // reports info.quiesced=true, and recovers via activate(keep_frozen=true) + thaw(reclaim=true).
    std::fs::write(cgroup_dir.join("cgroup.freeze"), b"0\n").unwrap();
    std::fs::write(cgroup_dir.join("cgroup.events"), b"populated 1\nfrozen 1\n").unwrap();
    let freezer_startup_failed = sandbox_agent::freezer::Freezer::open_workload_dir(
        &cgroup_dir,
        false,
        Duration::from_millis(60),
        None,
    )
    .await
    .unwrap();
    let agent1 = Agent::with_freezer(
        Config {
            env_file: tmp.path().join("sandbox1.env"),
            machine_id: tmp.path().join("machine-id1"),
            uid: unsafe { libc::geteuid() },
            gid: unsafe { libc::getegid() },
            workload_cgroup: Some(cgroup_dir.clone()),
        },
        freezer_startup_failed,
    );
    let mut ctrl1 = connection(agent1.clone(), Portal::Control);
    let mut wl1 = connection(agent1.clone(), Portal::Workload);

    let ping1 = rpc(&mut ctrl1, request("p1", "ping", json!({}))).await;
    success(&ping1);
    let pp1 = ping1.last().unwrap().params_json();
    assert_eq!(pp1["state"], "failed");
    assert_eq!(pp1["frozen"], false);
    assert_eq!(pp1["freeze_gen"], 1);

    let info1 = rpc(&mut wl1, request("i1", "info", json!({}))).await;
    success(&info1);
    let ip1 = info1.last().unwrap().params_json();
    assert_eq!(ip1["state"], "failed");
    assert_eq!(ip1["quiesced"], true);
    assert_eq!(ip1["frozen"], false);

    let act1_no_keep = rpc(
        &mut ctrl1,
        request(
            "a1-bad",
            "activate",
            json!({"sandbox_id": "sb-1", "network": "none", "keep_frozen": false}),
        ),
    )
    .await;
    assert_eq!(
        act1_no_keep.last().unwrap().params_json()["error_code"],
        "conflict"
    );

    let act1 = rpc(
        &mut ctrl1,
        request(
            "a1-ok",
            "activate",
            json!({"sandbox_id": "sb-1", "network": "none", "keep_frozen": true}),
        ),
    )
    .await;
    success(&act1);
    let ap1 = act1.last().unwrap().params_json();
    assert_eq!(ap1["state"], "failed");
    assert_eq!(ap1["frozen"], false);
    assert_eq!(ap1["freeze_gen"], 1);

    std::fs::write(cgroup_dir.join("cgroup.events"), b"populated 0\nfrozen 0\n").unwrap();
    let th1 = rpc(
        &mut ctrl1,
        request("th1", "thaw", json!({"freeze_gen": 1, "reclaim": true})),
    )
    .await;
    success(&th1);
    assert_eq!(th1.last().unwrap().params_json()["state"], "running");

    let info1_after = rpc(&mut wl1, request("i1-ok", "info", json!({}))).await;
    success(&info1_after);
    let ip1_after = info1_after.last().unwrap().params_json();
    assert_eq!(ip1_after["active"], true);
    assert_eq!(ip1_after["quiesced"], false);
    assert_eq!(ip1_after["frozen"], false);
    assert_eq!(ip1_after["state"], "running");

    let ex1 = rpc(
        &mut wl1,
        request("ex1", "exec", json!({"command": "printf ok"})),
    )
    .await;
    success(&ex1);
    assert_eq!(output(&ex1), "ok");

    // Case 2: First freeze fails AND rollback fails -> Failed(last_gen=1), recoverable via Rebind/Configure.
    std::fs::write(cgroup_dir.join("cgroup.freeze"), b"0\n").unwrap();
    std::fs::write(cgroup_dir.join("cgroup.events"), b"populated 0\nfrozen 0\n").unwrap();
    let freezer2 = sandbox_agent::freezer::Freezer::open_workload_dir(
        &cgroup_dir,
        false,
        Duration::from_millis(60),
        None,
    )
    .await
    .unwrap();
    let agent2 = Agent::with_freezer(
        Config {
            env_file: tmp.path().join("sandbox2.env"),
            machine_id: tmp.path().join("machine-id2"),
            uid: unsafe { libc::geteuid() },
            gid: unsafe { libc::getegid() },
            workload_cgroup: Some(cgroup_dir.clone()),
        },
        freezer2,
    );
    let mut ctrl2 = connection(agent2.clone(), Portal::Control);
    let mut wl2 = connection(agent2.clone(), Portal::Workload);

    // Corrupt cgroup.events and make it read-only so both freeze verification and rollback fail.
    let events_path = cgroup_dir.join("cgroup.events");
    std::fs::write(&events_path, b"").unwrap();
    std::fs::set_permissions(&events_path, std::fs::Permissions::from_mode(0o444)).unwrap();
    let fr2 = rpc(
        &mut ctrl2,
        request("fr2", "freeze", json!({"op_id": "op-first-fail"})),
    )
    .await;
    assert_eq!(fr2.last().unwrap().params_json()["error_code"], "internal");

    let ping2 = rpc(&mut ctrl2, request("p2", "ping", json!({}))).await;
    success(&ping2);
    assert_eq!(ping2.last().unwrap().params_json()["state"], "failed");
    assert_eq!(ping2.last().unwrap().params_json()["freeze_gen"], 1);

    std::fs::set_permissions(&events_path, std::fs::Permissions::from_mode(0o644)).unwrap();
    std::fs::write(&events_path, b"populated 0\nfrozen 1\n").unwrap();

    let act2 = rpc(
        &mut ctrl2,
        request(
            "a2",
            "activate",
            json!({"sandbox_id": "sb-2", "network": "none", "keep_frozen": true}),
        ),
    )
    .await;
    success(&act2);
    assert_eq!(act2.last().unwrap().params_json()["state"], "failed");
    assert_eq!(act2.last().unwrap().params_json()["freeze_gen"], 1);

    success(
        &rpc(
            &mut ctrl2,
            request("th2", "thaw", json!({"freeze_gen": 1, "reclaim": true})),
        )
        .await,
    );
    let info2 = rpc(&mut wl2, request("i2", "info", json!({}))).await;
    success(&info2);
    let ip2 = info2.last().unwrap().params_json();
    assert_eq!(ip2["active"], true);
    assert_eq!(ip2["quiesced"], false);
    assert_eq!(ip2["frozen"], false);
    assert_eq!(ip2["state"], "running");

    // Case 3: info reports quiesced=true, frozen=false during Freezing and Thawing transitions.
    // 3a) Freezing: hold spawn_barrier read lock while freeze awaits exclusive write lock.
    let barrier_guard = agent2.spawn_barrier.read().await;
    let mut ctrl2_bg = connection(agent2.clone(), Portal::Control);
    let freeze_task = tokio::spawn(async move {
        rpc(
            &mut ctrl2_bg,
            request("fr3", "freeze", json!({"op_id": "op-freezing"})),
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while agent2.freezer.snapshot().state != "freezing" {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("freezer did not enter freezing state");
    let info_freezing = rpc(&mut wl2, request("ifrz", "info", json!({}))).await;
    success(&info_freezing);
    assert_eq!(
        info_freezing.last().unwrap().params_json()["state"],
        "freezing"
    );
    assert_eq!(
        info_freezing.last().unwrap().params_json()["quiesced"],
        true
    );
    assert_eq!(info_freezing.last().unwrap().params_json()["frozen"], false);
    drop(barrier_guard);
    let freeze_res = freeze_task.await.unwrap();
    success(&freeze_res);
    let freeze_gen = freeze_res.last().unwrap().params_json()["freeze_gen"]
        .as_u64()
        .unwrap();

    // 3b) Thawing: keep cgroup.events read-only at frozen=1 while thaw waits.
    std::fs::set_permissions(&events_path, std::fs::Permissions::from_mode(0o444)).unwrap();
    let mut ctrl2_thaw = connection(agent2.clone(), Portal::Control);
    let thaw_task = tokio::spawn(async move {
        rpc(
            &mut ctrl2_thaw,
            request(
                "th3",
                "thaw",
                json!({"op_id": "op-freezing", "freeze_gen": freeze_gen}),
            ),
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while agent2.freezer.snapshot().state != "thawing" {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("freezer did not enter thawing state");
    let info_thawing = rpc(&mut wl2, request("ithw", "info", json!({}))).await;
    success(&info_thawing);
    assert_eq!(
        info_thawing.last().unwrap().params_json()["state"],
        "thawing"
    );
    assert_eq!(info_thawing.last().unwrap().params_json()["quiesced"], true);
    assert_eq!(info_thawing.last().unwrap().params_json()["frozen"], false);
    std::fs::set_permissions(&events_path, std::fs::Permissions::from_mode(0o644)).unwrap();
    std::fs::write(&events_path, b"populated 0\nfrozen 0\n").unwrap();
    success(&thaw_task.await.unwrap());
}

#[tokio::test]
async fn prepare_template_freezes_drains_detached_pipes_and_allows_capture_takeover() {
    let (_tmp, agent) = setup();
    let mut control = connection(agent.clone(), Portal::Control);
    let mut workload = connection(agent.clone(), Portal::Workload);

    success(
        &rpc(
            &mut control,
            request(
                "act0",
                "activate",
                json!({"sandbox_id": "build-1", "network": "none"}),
            ),
        )
        .await,
    );

    // Start a detached process that bursts 32 KiB then stays alive.
    let detached = rpc(
        &mut workload,
        request(
            "bg",
            "exec",
            json!({"command": "head -c 32768 /dev/zero | tr '\\0' 'A'; sleep 30", "detach": true}),
        ),
    )
    .await;
    success(&detached);
    let proc_id = detached.last().unwrap().params_json()["process_id"]
        .as_str()
        .unwrap()
        .to_owned();
    // Wait briefly for the burst to be written into the kernel pipe.
    tokio::time::sleep(Duration::from_millis(80)).await;

    let prep = rpc(&mut control, request("prep", "prepare_template", json!({}))).await;
    success(&prep);
    let pp = prep.last().unwrap().params_json();
    assert_eq!(pp["quiescent"], true);
    assert_eq!(pp["prepared"], true);
    assert_eq!(pp["frozen"], true);
    assert_eq!(pp["op_id"], "template-prepare");
    assert_eq!(pp["freeze_gen"], 1);

    // Capture operation takes over freeze ownership from template-prepare without unfreezing.
    let cap_frz = rpc(
        &mut control,
        request("cap-frz", "freeze", json!({"op_id": "op-capture-1"})),
    )
    .await;
    success(&cap_frz);
    assert_eq!(
        cap_frz.last().unwrap().params_json()["op_id"],
        "op-capture-1"
    );
    assert_eq!(cap_frz.last().unwrap().params_json()["freeze_gen"], 1);

    // Simulate clone activation: activate(keep_frozen=true) clears manual_quiesced while keeping Frozen,
    // then reclaim thaw opens admission cleanly.
    let act = rpc(
        &mut control,
        request(
            "act-clone",
            "activate",
            json!({"sandbox_id": "clone-1", "network": "none", "keep_frozen": true}),
        ),
    )
    .await;
    success(&act);
    assert_eq!(act.last().unwrap().params_json()["frozen"], true);
    success(
        &rpc(
            &mut control,
            request(
                "thaw-clone",
                "thaw",
                json!({"freeze_gen": 1, "reclaim": true}),
            ),
        )
        .await,
    );
    let info = rpc(&mut workload, request("info-clone", "info", json!({}))).await;
    success(&info);
    assert_eq!(info.last().unwrap().params_json()["active"], true);
    assert_eq!(info.last().unwrap().params_json()["quiesced"], false);
    assert_eq!(info.last().unwrap().params_json()["frozen"], false);

    // Detached process logs were drained before clearing -> zero pre-template burst residue.
    let logs = rpc(
        &mut workload,
        request("logs", "proc_logs", json!({"process_id": proc_id})),
    )
    .await;
    success(&logs);
    assert!(
        output(&logs).is_empty(),
        "expected empty logs after prepare_template drain+clear, got {} bytes",
        output(&logs).len()
    );

    // Clean up detached background sleeper.
    success(
        &rpc(
            &mut workload,
            request("kill", "cancel", json!({"process_id": proc_id})),
        )
        .await,
    );
}

#[tokio::test]
async fn spawn_barrier_stress_with_concurrent_freeze_thaw() {
    let (_tmp, agent) = setup();
    let mut handles = Vec::new();

    // 16 concurrent spawn workers (exec + session_create + pty_open) racing with freeze/thaw cycles.
    for i in 0..16usize {
        let agent = agent.clone();
        handles.push(tokio::spawn(async move {
            let mut wl = connection(agent, Portal::Workload);
            for j in 0..4usize {
                let id = format!("w-{i}-{j}");
                let res = match (i + j) % 3 {
                    0 => rpc(&mut wl, request(&id, "exec", json!({"command": "true"}))).await,
                    1 => {
                        let c = rpc(&mut wl, request(&id, "session_create", json!({}))).await;
                        if c.last().unwrap().error.is_empty() {
                            let sid = c.last().unwrap().params_json()["session_id"]
                                .as_str()
                                .unwrap()
                                .to_owned();
                            let _ = rpc(
                                &mut wl,
                                request(
                                    &format!("rm-{id}"),
                                    "session_rm",
                                    json!({"session_id": sid}),
                                ),
                            )
                            .await;
                        }
                        c
                    }
                    _ => {
                        rpc(
                            &mut wl,
                            request(&id, "pty_open", json!({"command": "true"})),
                        )
                        .await
                    }
                };
                let term = res.last().unwrap();
                if !term.error.is_empty() {
                    let code = term.params_json()["error_code"]
                        .as_str()
                        .unwrap_or("")
                        .to_owned();
                    assert_eq!(code, "quiesced", "unexpected spawn error: {term:?}");
                }
            }
        }));
    }

    let ctrl_agent = agent.clone();
    let freezer_task = tokio::spawn(async move {
        let mut ctrl = connection(ctrl_agent, Portal::Control);
        for round in 1..=6u64 {
            let op_id = format!("stress-op-{round}");
            let fr = rpc(&mut ctrl, request("f", "freeze", json!({"op_id": op_id}))).await;
            success(&fr);
            let freeze_gen = fr.last().unwrap().params_json()["freeze_gen"]
                .as_u64()
                .unwrap();
            tokio::time::sleep(Duration::from_millis(5)).await;
            let th = rpc(
                &mut ctrl,
                request(
                    "t",
                    "thaw",
                    json!({"op_id": op_id, "freeze_gen": freeze_gen}),
                ),
            )
            .await;
            success(&th);
        }
    });

    tokio::time::timeout(Duration::from_secs(15), async {
        freezer_task.await.unwrap();
        for h in handles {
            h.await.unwrap();
        }
    })
    .await
    .expect("spawn barrier stress timed out / deadlocked");

    let mut wl = connection(agent, Portal::Workload);
    let final_ok = rpc(
        &mut wl,
        request("final", "exec", json!({"command": "printf ok"})),
    )
    .await;
    success(&final_ok);
    assert_eq!(output(&final_ok), "ok");
}
