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
    assert_eq!(frames.last().unwrap().params_json()["portal"], "control");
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
