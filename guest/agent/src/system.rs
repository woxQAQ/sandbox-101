use crate::{
    Agent, env_map,
    freezer::{FEATURE_WORKLOAD_FREEZER, TEMPLATE_PREPARE_OP_ID, ThawRequest},
    number, string,
    wire::Frame,
};
use crate::{Error, ErrorCode, Result, ResultContext};
use serde_json::json;
use std::{fs::OpenOptions, io::Read, os::fd::AsRawFd, sync::Arc, sync::atomic::Ordering};

fn opt_bool(p: &serde_json::Value, key: &str) -> Result<bool> {
    match p.get(key) {
        None => Ok(false),
        Some(value) => value
            .as_bool()
            .ok_or_else(|| Error::new(ErrorCode::Invalid, format!("{key} must be a boolean"))),
    }
}

pub fn ping(agent: &Arc<Agent>, frame: &Frame) -> Result<Frame> {
    let snap = agent.freezer.snapshot();
    Ok(frame.reply(
        json!({
            "protocol": 1,
            "service": "sandbox-agent",
            "portal": "control",
            "features": [FEATURE_WORKLOAD_FREEZER],
            "state": snap.state,
            "frozen": snap.frozen,
            "op_id": snap.op_id,
            "freeze_gen": snap.freeze_gen,
        }),
        vec![],
        true,
    ))
}

pub async fn freeze(agent: &Arc<Agent>, frame: &Frame) -> Result<Frame> {
    let p = frame.params_json();
    let op_id = string(&p, "op_id")?;
    let outcome = agent.freezer.freeze(op_id, &agent.spawn_barrier).await?;
    Ok(frame.reply(
        json!({
            "frozen": outcome.frozen,
            "op_id": outcome.op_id,
            "freeze_gen": outcome.freeze_gen,
            "populated": outcome.populated,
            "state": "frozen",
        }),
        vec![],
        true,
    ))
}

pub async fn thaw(agent: &Arc<Agent>, frame: &Frame) -> Result<Frame> {
    let p = frame.params_json();
    let op_id = match p.get("op_id") {
        None => None,
        Some(_) => Some(string(&p, "op_id")?.to_owned()),
    };
    let freeze_gen = match p.get("freeze_gen") {
        None => None,
        Some(_) => Some(number(&p, "freeze_gen")?),
    };
    let abort = opt_bool(&p, "abort")?;
    let reclaim = opt_bool(&p, "reclaim")?;
    ensure!(
        !(abort && reclaim),
        "thaw cannot specify both abort and reclaim"
    );
    if let Some(id) = op_id.as_deref() {
        crate::freezer::validate_op_id(id)?;
    }
    let req = if abort {
        let op_id =
            op_id.ok_or_else(|| Error::new(ErrorCode::Invalid, "abort thaw requires op_id"))?;
        ThawRequest::Abort { op_id }
    } else if reclaim {
        let freeze_gen = freeze_gen
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "reclaim thaw requires freeze_gen"))?;
        ThawRequest::Reclaim { freeze_gen }
    } else {
        let op_id = op_id.ok_or_else(|| Error::new(ErrorCode::Invalid, "thaw requires op_id"))?;
        let freeze_gen =
            freeze_gen.ok_or_else(|| Error::new(ErrorCode::Invalid, "thaw requires freeze_gen"))?;
        ThawRequest::Owned { op_id, freeze_gen }
    };
    let outcome = agent.freezer.thaw(req).await?;
    Ok(frame.reply(
        json!({
            "frozen": outcome.frozen,
            "freeze_gen": outcome.freeze_gen,
            "state": "running",
        }),
        vec![],
        true,
    ))
}

pub fn dispatch(frame: &Frame) -> Result<Frame> {
    let p = frame.params_json();
    match frame.method.as_str() {
        "reseed" => {
            ensure!(
                (32..=4096).contains(&frame.data.len()),
                "reseed requires 32..4096 bytes of fresh host entropy"
            );
            // linux/random.h: entropy_count, buf_size, flexible byte array.
            let mut pool = vec![0i32; 2 + frame.data.len().div_ceil(4)];
            pool[0] = (frame.data.len() * 8) as i32;
            pool[1] = frame.data.len() as i32;
            unsafe {
                std::ptr::copy_nonoverlapping(
                    frame.data.as_ptr(),
                    pool.as_mut_ptr().add(2).cast::<u8>(),
                    frame.data.len(),
                );
            }
            let random = OpenOptions::new()
                .read(true)
                .write(true)
                .open("/dev/urandom")
                .or_context(|| "open /dev/urandom for reseed".into())?;
            if unsafe { libc::ioctl(random.as_raw_fd(), 0x40085203_u32 as _, pool.as_ptr()) } < 0 {
                return Err(Error::from(std::io::Error::last_os_error())
                    .context("RNDADDENTROPY /dev/urandom"));
            }
            let reseeded = if unsafe { libc::ioctl(random.as_raw_fd(), 0x5207 as _, 0) } < 0 {
                let error = std::io::Error::last_os_error();
                // Linux before 4.17 mixes credited entropy through RNDADDENTROPY.
                if error.raw_os_error() != Some(libc::ENOTTY) {
                    return Err(Error::from(error).context("RNDRESEEDCRNG /dev/urandom"));
                }
                false
            } else {
                true
            };
            Ok(frame.reply(
                json!({"entropy_bytes":frame.data.len(),"reseed_ioctl":reseeded}),
                vec![],
                true,
            ))
        }
        "clock_sync" => {
            let seconds = number(&p, "unix_seconds")?;
            let nanos = number(&p, "nanoseconds")?;
            ensure!(
                seconds <= i64::MAX as u64 && nanos < 1_000_000_000,
                "invalid realtime timestamp"
            );
            let ts = libc::timespec {
                tv_sec: seconds as _,
                tv_nsec: nanos as _,
            };
            if unsafe { libc::clock_settime(libc::CLOCK_REALTIME, &ts) } < 0 {
                return Err(Error::from(std::io::Error::last_os_error())
                    .context("clock_settime CLOCK_REALTIME"));
            }
            Ok(frame.reply(json!({}), vec![], true))
        }
        _ => bail!(Unauthorized => "method is not authorized on control portal"),
    }
}

pub async fn prepare_template(agent: &Arc<Agent>, frame: &Frame) -> Result<Frame> {
    agent.manual_quiesced.store(true, Ordering::SeqCst);
    ensure!(
        agent.requests.available_permits() == 128
            && agent.active_streams.load(Ordering::SeqCst) == 0,
        Quiesced => "other RPCs are still in flight; retry after draining"
    );
    ensure!(
        agent.sessions.lock().await.is_empty(),
        Quiesced => "remove persistent sessions before preparing a template"
    );
    // Freeze workload before draining pipes and clearing logs so detached processes
    // cannot emit new log chunks or dirty files after scrubbing and syncfs(/).
    let outcome = agent
        .freezer
        .freeze(TEMPLATE_PREPARE_OP_ID, &agent.spawn_barrier)
        .await?;
    let living: Vec<_> = agent
        .processes
        .lock()
        .await
        .values()
        .filter(|p| p.status.lock().unwrap().exit.is_none())
        .cloned()
        .collect();
    for process in &living {
        process.drain_outputs().await;
    }

    let mut activation = agent.activation.lock().await;
    activation.network = "none".into();
    activation.sandbox_id.clear();
    activation.generation += 1;
    agent.policy_changed.send_replace(activation.generation);
    crate::fs::atomic_write(&agent.config.env_file, b"{}", 0o600)?;
    crate::fs::atomic_write(&agent.config.machine_id, b"", 0o444)?;
    let ca = agent.config.env_file.with_file_name("sandbox-ca.pem");
    match std::fs::remove_file(&ca) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => {
            return Err(Error::from(e).context(format!("remove template CA {}", ca.display())));
        }
    }
    let mut table = agent.processes.lock().await;
    table.retain(|_, p| p.status.lock().unwrap().exit.is_none());
    for process in table.values() {
        let mut s = process.status.lock().unwrap();
        s.logs.clear();
        s.bytes = 0;
    }
    let root = std::fs::File::open("/").or_context(|| "open / for template syncfs".into())?;
    if unsafe { libc::syncfs(root.as_raw_fd()) } < 0 {
        return Err(
            Error::from(std::io::Error::last_os_error()).context("syncfs / preparing template")
        );
    }
    Ok(frame.reply(
        json!({
            "quiescent": true,
            "prepared": true,
            "frozen": true,
            "op_id": outcome.op_id,
            "freeze_gen": outcome.freeze_gen,
        }),
        vec![],
        true,
    ))
}

pub async fn activate(agent: &Arc<Agent>, frame: &Frame) -> Result<Frame> {
    let p = frame.params_json();
    let id = string(&p, "sandbox_id")?;
    ensure!(!id.is_empty() && id.len() <= 128, "invalid sandbox_id");
    let network = string(&p, "network")?;
    ensure!(
        ["none", "proxy", "direct"].contains(&network),
        "invalid network mode"
    );
    let env = env_map(&p)?;
    let reset = opt_bool(&p, "reset_identity")?;
    let keep_frozen = opt_bool(&p, "keep_frozen")?;
    let ca = p.get("ca_pem").and_then(|v| v.as_str()).unwrap_or("");
    ensure!(ca.len() <= 128 * 1024, ResourceExhausted => "CA PEM exceeds 128 KiB");
    if !ca.is_empty() {
        ensure!(
            ca.contains("-----BEGIN CERTIFICATE-----") && ca.contains("-----END CERTIFICATE-----"),
            "invalid CA PEM envelope"
        );
    }
    let hostname = if reset {
        let hostname = string(&p, "hostname")?;
        ensure!(
            !hostname.is_empty()
                && hostname.len() <= 63
                && hostname
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'.'),
            "invalid hostname"
        );
        Some(hostname)
    } else {
        None
    };

    let _op_guard = agent.freezer.lock_ops().await;
    let mut activation = agent.activation.lock().await;
    let snap = agent.freezer.snapshot();
    if !keep_frozen {
        ensure!(
            snap.state == "running",
            Conflict => "workload is not running ({}); thaw explicitly before activate",
            snap.state
        );
    } else {
        ensure!(
            matches!(snap.state, "running" | "frozen" | "failed"),
            Conflict => "workload freezer is in {} state",
            snap.state
        );
    }

    // Disallow egress while committing activation, including on a partial failure.
    activation.network = "none".into();
    activation.generation += 1;
    agent.policy_changed.send_replace(activation.generation);
    if let Some(hostname) = hostname {
        if unsafe { libc::sethostname(hostname.as_ptr().cast(), hostname.len()) } < 0 {
            return Err(Error::from(std::io::Error::last_os_error())
                .context("sethostname during activation"));
        }
        let mut bytes = [0u8; 16];
        std::fs::File::open("/dev/urandom")
            .and_then(|mut file| file.read_exact(&mut bytes))
            .or_context(|| "read /dev/urandom for machine-id".into())?;
        let machine_id = bytes.iter().map(|b| format!("{b:02x}")).collect::<String>() + "\n";
        crate::fs::atomic_write(&agent.config.machine_id, machine_id.as_bytes(), 0o444)?;
        crate::fs::atomic_write(
            &agent.config.machine_id.with_file_name("hostname"),
            format!("{hostname}\n").as_bytes(),
            0o644,
        )?;
    }
    let ca_file = agent.config.env_file.with_file_name("sandbox-ca.pem");
    if ca.is_empty() {
        match std::fs::remove_file(&ca_file) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => {
                return Err(
                    Error::from(e).context(format!("remove activation CA {}", ca_file.display()))
                );
            }
        }
    } else {
        crate::fs::atomic_write(&ca_file, ca.as_bytes(), 0o644)?;
    }
    crate::fs::atomic_write(&agent.config.env_file, &serde_json::to_vec(&env)?, 0o600)?;
    activation.sandbox_id = id.into();
    activation.network = network.into();
    if keep_frozen {
        // When frozen or failed, WorkloadLatch already gates all workload admission;
        // clear any manual_quiesced so subsequent thaw(reclaim=true) opens admission.
        // When running, gate new workload admission until explicit releaseWorkload.
        agent
            .manual_quiesced
            .store(snap.state == "running", Ordering::SeqCst);
    } else {
        agent.manual_quiesced.store(false, Ordering::SeqCst);
    }
    Ok(frame.reply(
        json!({
            "sandbox_id": id,
            "network": network,
            "identity_reset": reset,
            "state": snap.state,
            "frozen": snap.frozen,
            "op_id": snap.op_id,
            "freeze_gen": snap.freeze_gen,
        }),
        vec![],
        true,
    ))
}
