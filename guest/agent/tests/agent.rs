use sandbox_agent::{
    Agent, Config,
    server::{Portal, serve_connection},
    wire::{Frame, read_frame, write_frame},
};
use serde_json::{Value, json};
use std::{
    ffi::CString,
    os::unix::{
        ffi::OsStrExt,
        fs::{FileTypeExt, OpenOptionsExt},
    },
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
};

#[derive(Default)]
struct Freezer {
    frozen: std::sync::Mutex<bool>,
    fail: std::sync::Mutex<Option<&'static str>>,
}
impl Freezer {
    fn step(&self, operation: &str) -> sandbox_agent::Result<()> {
        let mut fail = self.fail.lock().unwrap();
        if *fail == Some(operation) {
            *fail = None;
            return Err(sandbox_agent::Error::new(
                sandbox_agent::ErrorCode::Internal,
                "filesystem failure",
            ));
        }
        Ok(())
    }
}
impl sandbox_agent::FilesystemFreezer for Freezer {
    fn sync(&self) -> sandbox_agent::Result<()> {
        assert!(!*self.frozen.lock().unwrap());
        self.step("sync")
    }
    fn freeze(&self) -> sandbox_agent::Result<()> {
        self.step("freeze")?;
        assert!(!std::mem::replace(&mut *self.frozen.lock().unwrap(), true));
        Ok(())
    }
    fn thaw(&self) -> sandbox_agent::Result<()> {
        self.step("thaw")?;
        assert!(std::mem::take(&mut *self.frozen.lock().unwrap()));
        Ok(())
    }
}
fn setup() -> (tempfile::TempDir, Arc<Agent>) {
    setup_with(Arc::new(Freezer::default()))
}
fn setup_with(freezer: Arc<Freezer>) -> (tempfile::TempDir, Arc<Agent>) {
    let tmp = tempfile::tempdir().unwrap();
    let agent = Agent::with_freezer(
        Config {
            env_file: tmp.path().join("sandbox.env"),
            machine_id: tmp.path().join("machine-id"),
            uid: unsafe { libc::geteuid() },
            gid: unsafe { libc::getegid() },
        },
        freezer,
    );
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
    connection_joinable(agent, portal).0
}
// Variant whose server task can be joined, so a test can prove the server
// observed a disconnect instead of inferring it from a sleep.
fn connection_joinable(
    agent: Arc<Agent>,
    portal: Portal,
) -> (UnixStream, tokio::task::JoinHandle<()>) {
    let (a, b) = UnixStream::pair().unwrap();
    let connection = serve_connection(agent, b, portal);
    let server = tokio::spawn(async move {
        let _ = connection.await;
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
async fn freeze_failures_restore_admission_only_when_safe() {
    let freezer = Arc::new(Freezer::default());
    let (_tmp, agent) = setup_with(freezer.clone());
    let mut control = connection(agent.clone(), Portal::Control);
    let mut work = connection(agent, Portal::Workload);
    let freeze = request("q", "quiesce", json!({"freeze_filesystem":true}));
    let thaw = request("u", "unquiesce", json!({}));
    let list = request("p", "proc_ps", json!({}));
    for step in ["sync", "freeze"] {
        *freezer.fail.lock().unwrap() = Some(step);
        assert!(!rpc(&mut control, freeze.clone()).await[0].error.is_empty());
        success(&rpc(&mut work, list.clone()).await);
    }
    for _ in 0..2 {
        assert_eq!(
            rpc(&mut control, freeze.clone()).await[0].params_json()["frozen"],
            true
        );
    }
    *freezer.fail.lock().unwrap() = Some("thaw");
    assert!(!rpc(&mut control, thaw.clone()).await[0].error.is_empty());
    assert_eq!(
        rpc(&mut work, list.clone()).await[0].params_json()["error_code"],
        "quiesced"
    );
    for _ in 0..2 {
        success(&rpc(&mut control, thaw.clone()).await);
    }
    assert!(!*freezer.frozen.lock().unwrap());
    success(&rpc(&mut work, list).await);
}

#[tokio::test]
async fn restored_guest_drops_inherited_connections_and_reaps_children_before_ack() {
    let freezer = Arc::new(Freezer::default());
    let (_tmp, agent) = setup_with(freezer.clone());
    let mut control = connection(agent.clone(), Portal::Control);
    let mut work = connection(agent.clone(), Portal::Workload);
    let mut pids = vec![];
    for frame in [
        request("s", "session_create", json!({})),
        request(
            "p",
            "exec",
            json!({"command":"exec sleep 60","detach":true}),
        ),
    ] {
        let response = rpc(&mut work, frame).await;
        success(&response);
        pids.push(response[0].params_json()["pid"].as_u64().unwrap() as i32);
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut raw = connection(agent.clone(), Portal::Workload);
    write_frame(
        &mut raw,
        &request(
            "r",
            "port_forward",
            json!({"port":listener.local_addr().unwrap().port()}),
        ),
    )
    .await
    .unwrap();
    assert_eq!(next(&mut raw).await.params_json()["ready"], true);
    let (mut peer, _) = listener.accept().await.unwrap();
    let q = rpc(
        &mut control,
        request("q", "quiesce", json!({"freeze_filesystem":true})),
    )
    .await;
    let counts = q[0].params_json();
    assert_eq!(counts["running_processes"], 1);
    assert_eq!(counts["sessions"], 1);
    assert_eq!(counts["in_flight"], 1);
    let idle = connection(agent.clone(), Portal::Workload);
    success(
        &rpc(
            &mut control,
            request(
                "a",
                "activate",
                json!({"sandbox_id":"child","reset_workloads":true}),
            ),
        )
        .await,
    );
    assert!(!*freezer.frozen.lock().unwrap());
    for pid in pids {
        assert!(!std::path::Path::new(&format!("/proc/{pid}")).exists());
    }
    for socket in [work, idle, raw] {
        use std::io::Read;
        assert_eq!(socket.into_std().unwrap().read(&mut [0]).unwrap(), 0);
    }
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), peer.read(&mut [0]))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    let mut fresh = connection(agent, Portal::Workload);
    for (method, key) in [("session_list", "sessions"), ("proc_ps", "processes")] {
        assert_eq!(
            rpc(&mut fresh, request(method, method, json!({}))).await[0].params_json()[key],
            json!([])
        );
    }
}

#[tokio::test]
async fn activation_defaults_and_per_spawn_overrides_reach_the_shell() {
    let (tmp, agent) = setup();
    let mut control = connection(agent.clone(), Portal::Control);
    let mut work = connection(agent.clone(), Portal::Workload);
    let uid = if agent.config.uid == 0 {
        65534
    } else {
        agent.config.uid
    };
    let name = std::process::Command::new("id")
        .args(["-nu", &uid.to_string()])
        .output()
        .unwrap();
    assert!(name.status.success());
    let name = String::from_utf8(name.stdout).unwrap();
    let name = name.trim();
    let gid = if agent.config.gid == 0 {
        65534
    } else {
        agent.config.gid
    };
    let pair = format!("{uid}:{gid}");
    let defaults = json!({
        "sandbox_id":"parent", "user":name,
        "workdir":tmp.path(), "env":{"MARK":"base"}
    });
    success(&rpc(&mut control, request("a", "activate", defaults)).await);
    let command = "printf '%s|%s|%s|%s' \"$USER\" \"$PWD\" \"$MARK\" \"$(id -u)\"";
    for method in ["exec", "pty_open", "session_create"] {
        for custom in [false, true] {
            let mut params = if custom {
                json!({"cwd":"/","user":pair,"env":{"MARK":"override"}})
            } else {
                json!({})
            };
            let expected = if custom {
                format!("{pair}|/|override|{uid}")
            } else {
                format!("{name}|{}|base|{uid}", tmp.path().display())
            };
            let frames = if method == "session_create" {
                let created = rpc(&mut work, request("s", method, params)).await;
                success(&created);
                let id = created[0].params_json()["session_id"].clone();
                let result = rpc(
                    &mut work,
                    request("run", "exec", json!({"session_id":id,"command":command})),
                )
                .await;
                success(
                    &rpc(
                        &mut work,
                        request("rm", "session_rm", json!({"session_id":id})),
                    )
                    .await,
                );
                result
            } else {
                params["command"] = json!(command);
                rpc(&mut work, request("run", method, params)).await
            };
            success(&frames);
            assert_eq!(output(&frames), expected);
        }
    }
    for user in ["root", "0:1", "1:0", "4294967295:1", "no-such-account-silo"] {
        let result = rpc(
            &mut work,
            request("bad", "exec", json!({"user":user,"command":"true"})),
        )
        .await;
        assert!(!result[0].error.is_empty());
    }
}

#[tokio::test]
async fn portal_separation_and_multiplex() {
    let (_tmp, agent) = setup();
    let mut workload = connection(agent.clone(), Portal::Workload);
    for method in [
        "reseed",
        "clock_sync",
        "ping",
        "activate",
        "quiesce",
        "unquiesce",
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
    // Keep stdin open until the second RPC completes on the same connection.
    let mut exec = request("one", "exec", json!({"command":"cat"}));
    exec.eof = false;
    write_frame(&mut workload, &exec).await.unwrap();
    let started = next(&mut workload).await;
    assert_eq!(started.id, "one");
    assert_eq!(started.params_json()["started"], true);
    success(&rpc(&mut workload, request("two", "info", json!({}))).await);
    let input = Frame {
        id: exec.id,
        data: b"resumed".to_vec(),
        eof: true,
        ..Default::default()
    };
    let frames = rpc(&mut workload, input).await;
    success(&frames);
    assert_eq!(output(&frames), "resumed");
}

#[tokio::test]
async fn structured_failures_cover_files_processes_sessions_and_admission() {
    let (tmp, agent) = setup();
    let capacity = agent.requests.available_permits();
    let mut workload = connection(agent.clone(), Portal::Workload);
    let missing = tmp.path().join("missing");
    let binary = tmp.path().join("binary");
    std::fs::write(&binary, [0xff]).unwrap();
    for (method, params, code) in [
        ("fs_read", json!({"path":missing}), "not_found"),
        ("fs_stat", json!({"path":binary.join("child")}), "conflict"),
        ("fs_read", json!({"path":"relative"}), "invalid"),
        (
            "proc_kill",
            json!({"process_id":"absent-process"}),
            "not_found",
        ),
        (
            "session_rm",
            json!({"session_id":"absent-session"}),
            "not_found",
        ),
        (
            "exec",
            json!({"command":"","env":{"PRIVATE_VALUE":"not-for-diagnostics"}}),
            "invalid",
        ),
    ] {
        let frames = rpc(&mut workload, request("failure", method, params)).await;
        let terminal = frames.last().unwrap();
        assert_eq!(terminal.params_json()["error_code"], code, "{terminal:?}");
        assert!(!terminal.error.is_empty());
        assert!(!terminal.error.contains("not-for-diagnostics"));
    }
    let permit = reserve_slots(&agent, capacity).await;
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
    let capacity = agent.requests.available_permits();
    let target = tmp.path().join("data");
    std::fs::write(&target, b"original").unwrap();
    let (mut stream, server) = connection_joinable(agent.clone(), Portal::Workload);
    let mut first = request("write", "fs_write", json!({"path":target}));
    first.data = b"partial".to_vec();
    first.eof = false;
    write_frame(&mut stream, &first).await.unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while agent.requests.available_permits() == capacity {
        assert!(
            tokio::time::Instant::now() < deadline,
            "server did not admit streaming fs_write"
        );
        tokio::task::yield_now().await;
    }
    drop(stream);
    server.await.unwrap();
    wait_for_slots(&agent, capacity).await;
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

async fn reserve_slots(agent: &Agent, capacity: usize) -> tokio::sync::SemaphorePermit<'_> {
    tokio::time::timeout(
        Duration::from_secs(5),
        agent.requests.acquire_many(capacity.try_into().unwrap()),
    )
    .await
    .expect("workload RPC permit leaked")
    .unwrap()
}

async fn wait_for_slots(agent: &Agent, capacity: usize) {
    drop(reserve_slots(agent, capacity).await);
}

#[tokio::test]
async fn filesystem_fifo_rejection_releases_rpc_slots() {
    let (tmp, agent) = setup();
    let capacity = agent.requests.available_permits();
    let fifo = tmp.path().join("fifo");
    let fifo_c = CString::new(fifo.as_os_str().as_bytes()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(fifo_c.as_ptr(), 0o600) }, 0);

    // Collect rejection outcome first; assertions happen only after cleanup so
    // a blocking implementation cannot hang this test command.
    let mut reader = connection(agent.clone(), Portal::Workload);
    let outcome = tokio::time::timeout(
        Duration::from_secs(5),
        rpc(
            &mut reader,
            request("fifo-read", "fs_read", json!({"path":fifo})),
        ),
    )
    .await;
    // Unblock open() on regression before reporting a timeout.
    let rescue = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(&fifo)
        .unwrap();
    wait_for_slots(&agent, capacity).await;
    drop(rescue);

    let frames = outcome.expect("fs_read on a FIFO hung instead of being rejected");
    let last = frames.last().unwrap();
    assert!(!last.error.is_empty(), "fs_read on a FIFO must be rejected");
    assert_eq!(last.params_json()["error_code"], "invalid");

    // A leaking handler eventually returns resource_exhausted.
    let mut stream = connection(agent.clone(), Portal::Workload);
    for i in 0..=capacity {
        let frames = rpc(
            &mut stream,
            request(&format!("fifo-{i}"), "fs_read", json!({"path":fifo})),
        )
        .await;
        let last = frames.last().unwrap();
        assert_eq!(last.params_json()["error_code"], "invalid", "#{i}");
    }
    wait_for_slots(&agent, capacity).await;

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
    wait_for_slots(&agent, capacity).await;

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
    assert_eq!(last.params_json()["error_code"], "invalid");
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

    std::fs::write(&agent.config.env_file, br#"{"ACT-BAD":"1"}"#).unwrap();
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
    std::fs::write(
        &agent.config.env_file,
        br#"{"ACT_VAR":"act1","SHARED":"from_act"}"#,
    )
    .unwrap();
    let mut workload = connection(agent, Portal::Workload);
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
}
