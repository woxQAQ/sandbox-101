use crate::{Agent, env_map, number, string, wire::Frame};
use crate::{Error, ErrorCode, Result, ResultContext};
use serde_json::json;
use std::{
    fs::OpenOptions,
    io::Read,
    os::fd::AsRawFd,
    sync::{Arc, atomic::Ordering},
};

pub fn dispatch(frame: &Frame) -> Result<Frame> {
    let p = frame.params_json();
    match frame.method.as_str() {
        "ping" => Ok(frame.reply(
            json!({"protocol":1,"service":"sandbox-agent","portal":"control"}),
            vec![],
            true,
        )),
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

fn optional_string<'a>(p: &'a serde_json::Value, key: &str) -> Result<&'a str> {
    match p.get(key) {
        None | Some(serde_json::Value::Null) => Ok(""),
        Some(value) => value
            .as_str()
            .ok_or_else(|| Error::new(ErrorCode::Invalid, format!("{key} must be a string"))),
    }
}

fn flag(p: &serde_json::Value, key: &str) -> Result<bool> {
    match p.get(key) {
        None => Ok(false),
        Some(value) => value
            .as_bool()
            .ok_or_else(|| Error::new(ErrorCode::Invalid, format!("{key} must be boolean"))),
    }
}

pub async fn activate(agent: &Arc<Agent>, frame: &Frame) -> Result<Frame> {
    let p = frame.params_json();
    let id = string(&p, "sandbox_id")?;
    ensure!(!id.is_empty() && id.len() <= 128, "invalid sandbox_id");
    let env = env_map(&p)?;
    let workdir = optional_string(&p, "workdir")?;
    ensure!(
        (workdir.is_empty() || workdir.starts_with('/')) && !workdir.contains('\0'),
        "invalid workdir"
    );
    let user = optional_string(&p, "user")?;
    ensure!(!user.contains('\0'), "invalid user");
    let reset_identity = flag(&p, "reset_identity")?;
    let reset_workloads = flag(&p, "reset_workloads")?;
    let ca = optional_string(&p, "ca_pem")?;
    ensure!(ca.len() <= 128 * 1024, ResourceExhausted => "CA PEM exceeds 128 KiB");
    if !ca.is_empty() {
        ensure!(
            ca.contains("-----BEGIN CERTIFICATE-----") && ca.contains("-----END CERTIFICATE-----"),
            "invalid CA PEM envelope"
        );
    }
    let hostname = if reset_identity {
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

    crate::process::resolve_user_identity(agent.config.uid, agent.config.gid, Some(user))?;
    let mut frozen = agent.frozen.lock().await;
    ensure!(reset_workloads || !agent.workloads.closed(), Conflict => "workload reset required");
    // A restored guest may still have its writable layer frozen. Thaw before
    // draining pending writes or updating /etc, keeping admission closed.
    thaw(agent, &mut frozen).await?;
    agent.quiesced.store(true, Ordering::SeqCst);
    if reset_workloads {
        tokio::time::timeout(std::time::Duration::from_secs(10), agent.reset_workloads()).await??;
    } else {
        agent.outbound.stop();
        agent.outbound.drained().await;
    }

    let mut activation = agent.activation.lock().await;
    activation.sandbox_id.clear();
    activation.generation += 1;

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
        activation.hostname = hostname.into();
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
    activation.workdir = workdir.into();
    activation.user = user.into();
    agent.workloads.open();
    agent.outbound.open();
    agent.quiesced.store(false, Ordering::SeqCst);

    Ok(frame.reply(
        json!({
            "sandbox_id": activation.sandbox_id,
            "hostname": activation.hostname,
            "generation": activation.generation,
        }),
        vec![],
        true,
    ))
}

pub async fn quiesce(agent: &Arc<Agent>, frame: &Frame) -> Result<Frame> {
    let p = frame.params_json();
    let freeze_filesystem = flag(&p, "freeze_filesystem")?;
    let mut frozen = agent.frozen.lock().await;
    let was_quiesced = agent.quiesced.swap(true, Ordering::SeqCst);
    if !*frozen {
        let freezer = agent.freezer.clone();
        let result = tokio::task::spawn_blocking(move || -> Result<()> {
            freezer.sync()?;
            if freeze_filesystem {
                freezer.freeze()?;
            }
            Ok(())
        })
        .await?;
        if let Err(error) = result {
            agent.quiesced.store(was_quiesced, Ordering::SeqCst);
            return Err(error);
        }
        *frozen = freeze_filesystem;
    }
    let frozen = *frozen;
    let running = agent
        .processes
        .lock()
        .await
        .values()
        .filter(|p| p.status.lock().unwrap().exit.is_none())
        .count();
    let sessions = agent.sessions.lock().await.len();
    let in_flight = crate::REQUEST_SLOTS - agent.requests.available_permits()
        + agent.active_streams.load(Ordering::SeqCst);

    Ok(frame.reply(
        json!({
            "quiescent": running == 0 && sessions == 0 && in_flight == 0,
            "in_flight": in_flight,
            "running_processes": running,
            "sessions": sessions,
            "frozen": frozen,
        }),
        vec![],
        true,
    ))
}

async fn thaw(agent: &Agent, frozen: &mut bool) -> Result<()> {
    if *frozen {
        let freezer = agent.freezer.clone();
        tokio::task::spawn_blocking(move || freezer.thaw()).await??;
        *frozen = false;
    }
    Ok(())
}

pub async fn unquiesce(agent: &Arc<Agent>, frame: &Frame) -> Result<Frame> {
    let mut frozen = agent.frozen.lock().await;
    ensure!(!agent.workloads.closed(), Conflict => "workload reset required");
    thaw(agent, &mut frozen).await?;
    agent.quiesced.store(false, Ordering::SeqCst);
    Ok(frame.reply(
        json!({
            "quiescent": false,
            "frozen": false,
        }),
        vec![],
        true,
    ))
}
