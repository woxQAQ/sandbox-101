use crate::{Error, ErrorCode, Result, ResultContext};
use serde_json::json;
use std::{
    collections::VecDeque,
    ffi::CString,
    os::{
        fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
        unix::{ffi::OsStrExt, fs::PermissionsExt},
    },
    path::{Path, PathBuf},
    sync::Mutex,
    time::Duration,
};
use tokio::io::unix::AsyncFd;

pub const FEATURE_WORKLOAD_FREEZER: &str = "workload_freezer";
pub const TEMPLATE_PREPARE_OP_ID: &str = "template-prepare";
pub const RESTART_RECOVERED_OP_ID: &str = "agent-restart-recovered";

const RETIRED_OPS_CAP: usize = 64;
const DEFAULT_FREEZE_TIMEOUT: Duration = Duration::from_secs(5);
const CGROUP2_SUPER_MAGIC: u64 = 0x6367_7270;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkloadState {
    Running,
    Freezing { op_id: String, next_gen: u64 },
    Frozen { op_id: String, freeze_gen: u64 },
    Thawing { op_id: String, freeze_gen: u64 },
    Failed { op_id: String, last_gen: u64 },
}

impl WorkloadState {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Freezing { .. } => "freezing",
            Self::Frozen { .. } => "frozen",
            Self::Thawing { .. } => "thawing",
            Self::Failed { .. } => "failed",
        }
    }

    pub fn is_running(&self) -> bool {
        matches!(self, Self::Running)
    }

    pub fn is_frozen(&self) -> bool {
        matches!(self, Self::Frozen { .. })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LatchSnapshot {
    pub state: &'static str,
    pub frozen: bool,
    pub op_id: String,
    pub freeze_gen: u64,
}

#[derive(Debug)]
pub struct WorkloadLatch {
    pub state: WorkloadState,
    pub last_gen: u64,
    pub retired_ops: VecDeque<String>,
}

impl WorkloadLatch {
    fn new(state: WorkloadState, last_gen: u64) -> Self {
        Self {
            state,
            last_gen,
            retired_ops: VecDeque::with_capacity(RETIRED_OPS_CAP),
        }
    }

    pub fn is_retired(&self, op_id: &str) -> bool {
        self.retired_ops.iter().any(|entry| entry == op_id)
    }

    pub fn retire_op(&mut self, op_id: &str) {
        if op_id.is_empty() || self.is_retired(op_id) {
            return;
        }
        if self.retired_ops.len() >= RETIRED_OPS_CAP {
            self.retired_ops.pop_front();
        }
        self.retired_ops.push_back(op_id.to_owned());
    }

    pub fn snapshot(&self) -> LatchSnapshot {
        match &self.state {
            WorkloadState::Running => LatchSnapshot {
                state: "running",
                frozen: false,
                op_id: String::new(),
                freeze_gen: self.last_gen,
            },
            WorkloadState::Freezing { op_id, .. } => LatchSnapshot {
                state: "freezing",
                frozen: false,
                op_id: op_id.clone(),
                freeze_gen: self.last_gen,
            },
            WorkloadState::Frozen { op_id, freeze_gen } => LatchSnapshot {
                state: "frozen",
                frozen: true,
                op_id: op_id.clone(),
                freeze_gen: *freeze_gen,
            },
            WorkloadState::Thawing { op_id, freeze_gen } => LatchSnapshot {
                state: "thawing",
                frozen: false,
                op_id: op_id.clone(),
                freeze_gen: *freeze_gen,
            },
            WorkloadState::Failed { op_id, last_gen } => LatchSnapshot {
                state: "failed",
                frozen: false,
                op_id: op_id.clone(),
                freeze_gen: *last_gen,
            },
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CgroupEvents {
    pub populated: bool,
    pub frozen: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FreezeOutcome {
    pub frozen: bool,
    pub op_id: String,
    pub freeze_gen: u64,
    pub populated: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThawOutcome {
    pub frozen: bool,
    pub freeze_gen: u64,
}

#[derive(Debug, Clone, Default)]
pub struct ThawRequest {
    pub op_id: Option<String>,
    pub freeze_gen: Option<u64>,
    pub abort: bool,
    pub reclaim: bool,
}

struct CgroupHandles {
    procs_fd: OwnedFd,
    freeze_fd: OwnedFd,
    events_fd: OwnedFd,
    inotify: AsyncFd<OwnedFd>,
    events_path: PathBuf,
    is_cgroup2: bool,
}

struct VirtualState {
    frozen: bool,
}

enum FreezerBackend {
    Cgroup(CgroupHandles),
    Virtual(Mutex<VirtualState>),
}

pub struct Freezer {
    backend: FreezerBackend,
    pub latch: Mutex<WorkloadLatch>,
    op_lock: tokio::sync::Mutex<()>,
    timeout: Duration,
}

impl Freezer {
    pub fn virtual_default() -> Self {
        Self {
            backend: FreezerBackend::Virtual(Mutex::new(VirtualState { frozen: false })),
            latch: Mutex::new(WorkloadLatch::new(WorkloadState::Running, 0)),
            op_lock: tokio::sync::Mutex::new(()),
            timeout: DEFAULT_FREEZE_TIMEOUT,
        }
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Bootstraps production cgroup v2 topology:
    /// resolves `<unit_cgroup>` (from `cgroup_root` or `/proc/self/cgroup`),
    /// verifies `CGROUP2_SUPER_MAGIC`, creates sibling `agent/` and `workload/`
    /// subdirectories (0755), migrates this process into `agent/`, pre-opens
    /// `workload/` control FDs + inotify, and reconciles initial latch state
    /// against kernel `workload/cgroup.freeze`.
    pub async fn bootstrap_unit(cgroup_root: Option<&Path>) -> Result<Self> {
        Self::bootstrap_unit_with_timeout(cgroup_root, DEFAULT_FREEZE_TIMEOUT).await
    }

    pub async fn bootstrap_unit_with_timeout(
        cgroup_root: Option<&Path>,
        timeout: Duration,
    ) -> Result<Self> {
        let unit_dir = resolve_unit_cgroup(cgroup_root)?;
        verify_cgroup2(&unit_dir)?;

        let agent_dir = unit_dir.join("agent");
        let workload_dir = unit_dir.join("workload");
        ensure_cgroup_dir(&agent_dir)?;
        ensure_cgroup_dir(&workload_dir)?;

        migrate_self_to_cgroup(&agent_dir)?;
        Self::open_workload_dir(&workload_dir, true, timeout).await
    }

    /// Opens an existing workload cgroup directory (real cgroup v2 or simulated
    /// test directory when `require_cgroup2 == false`) and reconciles initial
    /// `WorkloadLatch` state against `cgroup.freeze` / `cgroup.events`.
    pub async fn open_workload_dir(
        workload_dir: &Path,
        require_cgroup2: bool,
        timeout: Duration,
    ) -> Result<Self> {
        let is_cgroup2 = check_is_cgroup2(workload_dir)?;
        if require_cgroup2 && !is_cgroup2 {
            bail!(
                Internal =>
                "workload cgroup {} is not mounted on cgroup2",
                workload_dir.display()
            );
        }

        let procs_path = workload_dir.join("cgroup.procs");
        let freeze_path = workload_dir.join("cgroup.freeze");
        let events_path = workload_dir.join("cgroup.events");

        let procs_flags = if is_cgroup2 {
            libc::O_WRONLY | libc::O_CLOEXEC
        } else {
            libc::O_WRONLY | libc::O_APPEND | libc::O_CLOEXEC
        };
        let procs_fd = open_raw(&procs_path, procs_flags)?;
        let freeze_fd = open_raw(&freeze_path, libc::O_RDWR | libc::O_CLOEXEC)?;
        let events_fd = open_raw(&events_path, libc::O_RDONLY | libc::O_CLOEXEC)?;
        let inotify = create_events_inotify(&events_path)?;

        let handles = CgroupHandles {
            procs_fd,
            freeze_fd,
            events_fd,
            inotify,
            events_path,
            is_cgroup2,
        };

        let kernel_freeze = handles.read_freeze()?;
        let (initial_state, initial_gen) = if kernel_freeze {
            match handles.wait_frozen_state(true, timeout).await {
                Ok(_) => (
                    WorkloadState::Frozen {
                        op_id: RESTART_RECOVERED_OP_ID.to_owned(),
                        freeze_gen: 1,
                    },
                    1,
                ),
                Err(_) => (
                    WorkloadState::Failed {
                        op_id: RESTART_RECOVERED_OP_ID.to_owned(),
                        last_gen: 1,
                    },
                    1,
                ),
            }
        } else {
            match handles.wait_frozen_state(false, timeout).await {
                Ok(_) => (WorkloadState::Running, 0),
                Err(_) => (
                    WorkloadState::Failed {
                        op_id: RESTART_RECOVERED_OP_ID.to_owned(),
                        last_gen: 0,
                    },
                    0,
                ),
            }
        };

        Ok(Self {
            backend: FreezerBackend::Cgroup(handles),
            latch: Mutex::new(WorkloadLatch::new(initial_state, initial_gen)),
            op_lock: tokio::sync::Mutex::new(()),
            timeout,
        })
    }

    pub fn workload_procs_fd(&self) -> Option<RawFd> {
        match &self.backend {
            FreezerBackend::Cgroup(handles) => Some(handles.procs_fd.as_raw_fd()),
            FreezerBackend::Virtual(_) => None,
        }
    }

    pub fn is_running(&self) -> bool {
        self.latch.lock().unwrap().state.is_running()
    }

    pub fn is_frozen(&self) -> bool {
        self.latch.lock().unwrap().state.is_frozen()
    }

    pub fn snapshot(&self) -> LatchSnapshot {
        self.latch.lock().unwrap().snapshot()
    }

    pub async fn lock_ops(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.op_lock.lock().await
    }

    pub async fn freeze(
        &self,
        op_id: &str,
        reclaim: bool,
        spawn_barrier: &tokio::sync::RwLock<()>,
    ) -> Result<FreezeOutcome> {
        validate_op_id(op_id)?;
        let _op_guard = self.op_lock.lock().await;

        enum Action {
            AlreadyFrozen { op_id: String, freeze_gen: u64 },
            DriveFreeze { next_gen: u64 },
        }

        let action = {
            let mut latch = self.latch.lock().unwrap();
            if latch.is_retired(op_id) {
                let snap = latch.snapshot();
                return Err(Error::new(
                    ErrorCode::Conflict,
                    format!("freeze op_id {op_id:?} is already retired"),
                )
                .with_params(conflict_params(&snap)));
            }
            match &latch.state {
                WorkloadState::Frozen {
                    op_id: cur,
                    freeze_gen,
                } if cur == op_id => Action::AlreadyFrozen {
                    op_id: cur.clone(),
                    freeze_gen: *freeze_gen,
                },
                WorkloadState::Frozen {
                    op_id: cur,
                    freeze_gen,
                } if cur == TEMPLATE_PREPARE_OP_ID => {
                    let freeze_gen = *freeze_gen;
                    latch.state = WorkloadState::Frozen {
                        op_id: op_id.to_owned(),
                        freeze_gen,
                    };
                    Action::AlreadyFrozen {
                        op_id: op_id.to_owned(),
                        freeze_gen,
                    }
                }
                WorkloadState::Frozen { .. } => {
                    let snap = latch.snapshot();
                    return Err(Error::new(
                        ErrorCode::Conflict,
                        "workload already frozen by another operation",
                    )
                    .with_params(conflict_params(&snap)));
                }
                WorkloadState::Failed { .. } if !reclaim => {
                    let snap = latch.snapshot();
                    return Err(Error::new(
                        ErrorCode::Conflict,
                        "workload freezer is in failed state; reclaim required",
                    )
                    .with_params(conflict_params(&snap)));
                }
                WorkloadState::Running | WorkloadState::Failed { .. } => {
                    let next_gen = latch.last_gen + 1;
                    latch.state = WorkloadState::Freezing {
                        op_id: op_id.to_owned(),
                        next_gen,
                    };
                    Action::DriveFreeze { next_gen }
                }
                WorkloadState::Freezing { .. } | WorkloadState::Thawing { .. } => {
                    let snap = latch.snapshot();
                    return Err(Error::new(
                        ErrorCode::Conflict,
                        "workload freezer transition already in progress",
                    )
                    .with_params(conflict_params(&snap)));
                }
            }
        };

        match action {
            Action::AlreadyFrozen { op_id, freeze_gen } => {
                let events = self.read_events()?;
                if !events.frozen {
                    let mut latch = self.latch.lock().unwrap();
                    let last_gen = latch.last_gen;
                    latch.state = WorkloadState::Failed {
                        op_id: op_id.clone(),
                        last_gen,
                    };
                    bail!(Internal => "workload cgroup unexpectedly unfrozen during idempotent freeze");
                }
                Ok(FreezeOutcome {
                    frozen: true,
                    op_id,
                    freeze_gen,
                    populated: events.populated,
                })
            }
            Action::DriveFreeze { next_gen } => {
                // Drain every in-flight fork-to-exec spawn before writing cgroup.freeze=1.
                match tokio::time::timeout(self.timeout, spawn_barrier.write()).await {
                    Ok(write_guard) => drop(write_guard),
                    Err(_) => {
                        let events = self.read_events();
                        let mut latch = self.latch.lock().unwrap();
                        if matches!(events, Ok(ev) if !ev.frozen) {
                            latch.state = WorkloadState::Running;
                            latch.retire_op(op_id);
                        } else {
                            let last_gen = latch.last_gen;
                            latch.state = WorkloadState::Failed {
                                op_id: op_id.to_owned(),
                                last_gen,
                            };
                        }
                        bail!(Internal => "timed out draining spawn barrier before freeze");
                    }
                }

                let freeze_result = async {
                    self.write_freeze(true)?;
                    self.wait_frozen_state(true).await
                }
                .await;

                match freeze_result {
                    Ok(events) => {
                        let mut latch = self.latch.lock().unwrap();
                        latch.last_gen = next_gen;
                        latch.state = WorkloadState::Frozen {
                            op_id: op_id.to_owned(),
                            freeze_gen: next_gen,
                        };
                        Ok(FreezeOutcome {
                            frozen: true,
                            op_id: op_id.to_owned(),
                            freeze_gen: next_gen,
                            populated: events.populated,
                        })
                    }
                    Err(freeze_err) => {
                        let rollback_ok = self.write_freeze(false).is_ok()
                            && self.wait_frozen_state(false).await.is_ok();
                        let mut latch = self.latch.lock().unwrap();
                        if rollback_ok {
                            latch.state = WorkloadState::Running;
                            latch.retire_op(op_id);
                        } else {
                            let last_gen = latch.last_gen;
                            latch.state = WorkloadState::Failed {
                                op_id: op_id.to_owned(),
                                last_gen,
                            };
                        }
                        Err(freeze_err)
                    }
                }
            }
        }
    }

    pub async fn thaw(&self, req: ThawRequest) -> Result<ThawOutcome> {
        ensure!(
            !(req.abort && req.reclaim),
            "thaw cannot specify both abort and reclaim"
        );
        if let Some(op_id) = req.op_id.as_deref() {
            validate_op_id(op_id)?;
        }
        let _op_guard = self.op_lock.lock().await;

        if req.abort {
            let op_id = req
                .op_id
                .as_deref()
                .ok_or_else(|| Error::new(ErrorCode::Invalid, "abort thaw requires op_id"))?;
            return self.thaw_abort_locked(op_id).await;
        }
        if req.reclaim {
            let freeze_gen = req.freeze_gen.ok_or_else(|| {
                Error::new(ErrorCode::Invalid, "reclaim thaw requires freeze_gen")
            })?;
            ensure!(freeze_gen >= 1, "reclaim thaw requires freeze_gen >= 1");
            return self.thaw_reclaim_locked(freeze_gen).await;
        }

        let op_id = req
            .op_id
            .as_deref()
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "thaw requires op_id"))?;
        let freeze_gen = req
            .freeze_gen
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "thaw requires freeze_gen"))?;
        ensure!(freeze_gen >= 1, "thaw requires freeze_gen >= 1");
        self.thaw_owned_locked(op_id, freeze_gen).await
    }

    async fn thaw_abort_locked(&self, op_id: &str) -> Result<ThawOutcome> {
        enum Action {
            AlreadyRunning(u64),
            DriveThaw { retire: String, freeze_gen: u64 },
        }
        let action = {
            let mut latch = self.latch.lock().unwrap();
            match &latch.state {
                WorkloadState::Running => {
                    latch.retire_op(op_id);
                    Action::AlreadyRunning(latch.last_gen)
                }
                WorkloadState::Frozen {
                    op_id: cur,
                    freeze_gen,
                } if cur == op_id => {
                    let freeze_gen = *freeze_gen;
                    latch.state = WorkloadState::Thawing {
                        op_id: op_id.to_owned(),
                        freeze_gen,
                    };
                    Action::DriveThaw {
                        retire: op_id.to_owned(),
                        freeze_gen,
                    }
                }
                WorkloadState::Failed {
                    op_id: cur,
                    last_gen,
                } if cur == op_id => {
                    let freeze_gen = *last_gen;
                    latch.state = WorkloadState::Thawing {
                        op_id: op_id.to_owned(),
                        freeze_gen,
                    };
                    Action::DriveThaw {
                        retire: op_id.to_owned(),
                        freeze_gen,
                    }
                }
                _ => {
                    latch.retire_op(op_id);
                    let snap = latch.snapshot();
                    return Err(Error::new(
                        ErrorCode::Conflict,
                        "abort thaw rejected: freeze is owned by another operation",
                    )
                    .with_params(conflict_params(&snap)));
                }
            }
        };

        match action {
            Action::AlreadyRunning(last_gen) => {
                let events = self.read_events()?;
                ensure!(!events.frozen, Internal => "workload cgroup is frozen while latch is running");
                Ok(ThawOutcome {
                    frozen: false,
                    freeze_gen: last_gen,
                })
            }
            Action::DriveThaw { retire, freeze_gen } => {
                self.drive_thaw_locked(&retire, freeze_gen).await
            }
        }
    }

    async fn thaw_reclaim_locked(&self, freeze_gen: u64) -> Result<ThawOutcome> {
        enum Action {
            AlreadyRunning(u64),
            DriveThaw { retire: String, freeze_gen: u64 },
        }
        let action = {
            let mut latch = self.latch.lock().unwrap();
            match &latch.state {
                WorkloadState::Frozen {
                    op_id: cur,
                    freeze_gen: g,
                } if *g == freeze_gen => {
                    let cur = cur.clone();
                    latch.state = WorkloadState::Thawing {
                        op_id: cur.clone(),
                        freeze_gen,
                    };
                    Action::DriveThaw {
                        retire: cur,
                        freeze_gen,
                    }
                }
                WorkloadState::Failed {
                    op_id: cur,
                    last_gen: g,
                } if *g == freeze_gen => {
                    let cur = cur.clone();
                    latch.state = WorkloadState::Thawing {
                        op_id: cur.clone(),
                        freeze_gen,
                    };
                    Action::DriveThaw {
                        retire: cur,
                        freeze_gen,
                    }
                }
                WorkloadState::Running if latch.last_gen == freeze_gen => {
                    Action::AlreadyRunning(freeze_gen)
                }
                _ => {
                    let snap = latch.snapshot();
                    return Err(Error::new(
                        ErrorCode::Conflict,
                        "reclaim thaw freeze_gen mismatch",
                    )
                    .with_params(conflict_params(&snap)));
                }
            }
        };

        match action {
            Action::AlreadyRunning(g) => {
                let events = self.read_events()?;
                ensure!(!events.frozen, Internal => "workload cgroup is frozen while latch is running");
                Ok(ThawOutcome {
                    frozen: false,
                    freeze_gen: g,
                })
            }
            Action::DriveThaw { retire, freeze_gen } => {
                self.drive_thaw_locked(&retire, freeze_gen).await
            }
        }
    }

    async fn thaw_owned_locked(&self, op_id: &str, freeze_gen: u64) -> Result<ThawOutcome> {
        enum Action {
            IdempotentRunning(u64),
            DriveThaw { retire: String, freeze_gen: u64 },
        }
        let action = {
            let mut latch = self.latch.lock().unwrap();
            match &latch.state {
                WorkloadState::Frozen {
                    op_id: cur,
                    freeze_gen: g,
                } if cur == op_id && *g == freeze_gen => {
                    latch.state = WorkloadState::Thawing {
                        op_id: op_id.to_owned(),
                        freeze_gen,
                    };
                    Action::DriveThaw {
                        retire: op_id.to_owned(),
                        freeze_gen,
                    }
                }
                WorkloadState::Running
                    if latch.is_retired(op_id) && latch.last_gen == freeze_gen =>
                {
                    Action::IdempotentRunning(freeze_gen)
                }
                _ => {
                    let snap = latch.snapshot();
                    return Err(Error::new(
                        ErrorCode::Conflict,
                        "thaw op_id or freeze_gen mismatch",
                    )
                    .with_params(conflict_params(&snap)));
                }
            }
        };

        match action {
            Action::IdempotentRunning(g) => {
                let events = self.read_events()?;
                ensure!(!events.frozen, Internal => "workload cgroup is frozen while latch is running");
                Ok(ThawOutcome {
                    frozen: false,
                    freeze_gen: g,
                })
            }
            Action::DriveThaw { retire, freeze_gen } => {
                self.drive_thaw_locked(&retire, freeze_gen).await
            }
        }
    }

    async fn drive_thaw_locked(&self, retire_op: &str, freeze_gen: u64) -> Result<ThawOutcome> {
        let thaw_result = async {
            self.write_freeze(false)?;
            self.wait_frozen_state(false).await
        }
        .await;

        let mut latch = self.latch.lock().unwrap();
        match thaw_result {
            Ok(_) => {
                latch.retire_op(retire_op);
                latch.state = WorkloadState::Running;
                Ok(ThawOutcome {
                    frozen: false,
                    freeze_gen,
                })
            }
            Err(err) => {
                latch.state = WorkloadState::Failed {
                    op_id: retire_op.to_owned(),
                    last_gen: freeze_gen,
                };
                Err(err)
            }
        }
    }

    fn read_events(&self) -> Result<CgroupEvents> {
        match &self.backend {
            FreezerBackend::Cgroup(handles) => handles.read_events(),
            FreezerBackend::Virtual(state) => Ok(CgroupEvents {
                populated: false,
                frozen: state.lock().unwrap().frozen,
            }),
        }
    }

    fn write_freeze(&self, freeze: bool) -> Result<()> {
        match &self.backend {
            FreezerBackend::Cgroup(handles) => handles.write_freeze(freeze),
            FreezerBackend::Virtual(state) => {
                state.lock().unwrap().frozen = freeze;
                Ok(())
            }
        }
    }

    async fn wait_frozen_state(&self, target: bool) -> Result<CgroupEvents> {
        match &self.backend {
            FreezerBackend::Cgroup(handles) => {
                handles.wait_frozen_state(target, self.timeout).await
            }
            FreezerBackend::Virtual(state) => {
                let frozen = state.lock().unwrap().frozen;
                ensure!(
                    frozen == target,
                    Internal => "virtual freezer did not reach frozen={}",
                    u8::from(target)
                );
                Ok(CgroupEvents {
                    populated: false,
                    frozen,
                })
            }
        }
    }
}

impl CgroupHandles {
    fn read_freeze(&self) -> Result<bool> {
        let content = pread_to_string(self.freeze_fd.as_raw_fd(), "read cgroup.freeze")?;
        match content.trim() {
            "0" => Ok(false),
            "1" => Ok(true),
            other => bail!(Internal => "unexpected cgroup.freeze value {other:?}"),
        }
    }

    fn write_freeze(&self, freeze: bool) -> Result<()> {
        let data: &[u8] = if freeze { b"1\n" } else { b"0\n" };
        if !self.is_cgroup2 && unsafe { libc::ftruncate(self.freeze_fd.as_raw_fd(), 0) } < 0 {
            return Err(Error::from(std::io::Error::last_os_error())
                .context("truncate simulated cgroup.freeze"));
        }
        pwrite_all(self.freeze_fd.as_raw_fd(), data, "write cgroup.freeze")?;
        if !self.is_cgroup2 {
            // In simulated directory tests, mirror cgroup.freeze to cgroup.events when writable
            // so inotify wakes identically to the kernel; read-only cgroup.events lets tests
            // deterministically exercise freeze/thaw wait timeouts.
            let readonly = std::fs::metadata(&self.events_path)
                .map(|m| m.permissions().mode() & 0o222 == 0)
                .unwrap_or(true);
            if !readonly {
                let _ = std::fs::write(
                    &self.events_path,
                    format!("populated 0\nfrozen {}\n", u8::from(freeze)),
                );
            }
        }
        Ok(())
    }

    fn read_events(&self) -> Result<CgroupEvents> {
        let content = pread_to_string(self.events_fd.as_raw_fd(), "read cgroup.events")?;
        parse_cgroup_events(&content)
    }

    async fn wait_frozen_state(&self, target: bool, timeout: Duration) -> Result<CgroupEvents> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let ev = self.read_events()?;
            if ev.frozen == target {
                return Ok(ev);
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                bail!(
                    Internal =>
                    "timed out waiting for workload cgroup frozen={}",
                    u8::from(target)
                );
            }
            let slice = remaining.min(Duration::from_millis(100));
            if let Ok(ready) = tokio::time::timeout(slice, self.inotify.readable()).await {
                let mut guard = ready.map_code(ErrorCode::Internal, || {
                    "wait inotify on workload cgroup.events".into()
                })?;
                let _ = guard.try_io(|inner| drain_inotify_fd(inner.as_raw_fd()));
            }
        }
    }
}

fn conflict_params(snap: &LatchSnapshot) -> serde_json::Value {
    json!({
        "state": snap.state,
        "frozen": snap.frozen,
        "op_id": snap.op_id,
        "freeze_gen": snap.freeze_gen,
    })
}

pub fn validate_op_id(op_id: &str) -> Result<()> {
    ensure!(
        !op_id.is_empty()
            && op_id.len() <= 128
            && op_id.bytes().all(|b| b.is_ascii() && !b.is_ascii_control()),
        "op_id must be 1..=128 printable ASCII characters"
    );
    Ok(())
}

fn parse_cgroup_events(content: &str) -> Result<CgroupEvents> {
    let mut populated = None;
    let mut frozen = None;
    for line in content.lines() {
        let mut parts = line.split_whitespace();
        let Some(key) = parts.next() else {
            continue;
        };
        let Some(val) = parts.next() else {
            continue;
        };
        match key {
            "populated" => populated = Some(val != "0"),
            "frozen" => frozen = Some(val != "0"),
            _ => {}
        }
    }
    Ok(CgroupEvents {
        populated: populated.unwrap_or(false),
        frozen: frozen
            .ok_or_else(|| Error::new(ErrorCode::Internal, "cgroup.events missing frozen key"))?,
    })
}

pub fn resolve_unit_cgroup(cgroup_root: Option<&Path>) -> Result<PathBuf> {
    if let Some(root) = cgroup_root {
        ensure!(
            root.is_absolute() && root != Path::new("/") && root != Path::new("/sys/fs/cgroup"),
            Internal => "refusing invalid cgroup root {}", root.display()
        );
        return Ok(root.to_path_buf());
    }
    let content = std::fs::read_to_string("/proc/self/cgroup")
        .map_code(ErrorCode::Internal, || "read /proc/self/cgroup".into())?;
    parse_unit_cgroup_from_proc(&content)
}

fn parse_unit_cgroup_from_proc(content: &str) -> Result<PathBuf> {
    let rel = content
        .lines()
        .find_map(|line| line.strip_prefix("0::"))
        .map(str::trim)
        .ok_or_else(|| Error::new(ErrorCode::Internal, "cgroup v2 entry 0:: absent"))?;
    ensure!(
        rel.starts_with('/') && rel != "/",
        Internal => "refusing global cgroup root {rel:?}"
    );
    let mut dir = PathBuf::from("/sys/fs/cgroup").join(rel.trim_start_matches('/'));
    if dir.file_name().is_some_and(|name| name == "agent") {
        dir = dir
            .parent()
            .ok_or_else(|| Error::new(ErrorCode::Internal, "agent cgroup has no parent"))?
            .to_path_buf();
    }
    ensure!(
        dir != Path::new("/sys/fs/cgroup") && dir.starts_with("/sys/fs/cgroup"),
        Internal => "refusing root cgroup directory {}", dir.display()
    );
    Ok(dir)
}

fn check_is_cgroup2(path: &Path) -> Result<bool> {
    let c_path = CString::new(path.as_os_str().as_bytes()).map_code(ErrorCode::Internal, || {
        format!("NUL in path {}", path.display())
    })?;
    let mut stat: libc::statfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::statfs(c_path.as_ptr(), &mut stat) } < 0 {
        return Err(Error::from(std::io::Error::last_os_error())
            .context(format!("statfs {}", path.display())));
    }
    Ok(stat.f_type as u64 == CGROUP2_SUPER_MAGIC)
}

fn verify_cgroup2(path: &Path) -> Result<()> {
    ensure!(
        check_is_cgroup2(path)?,
        Internal => "path {} is not on cgroup2 filesystem", path.display()
    );
    Ok(())
}

fn ensure_cgroup_dir(path: &Path) -> Result<()> {
    match std::fs::create_dir(path) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(e) => {
            return Err(Error::from(e).context(format!("create cgroup dir {}", path.display())));
        }
    }
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755))
        .or_context(|| format!("chmod 0755 {}", path.display()))?;
    Ok(())
}

fn migrate_self_to_cgroup(agent_dir: &Path) -> Result<()> {
    let procs_path = agent_dir.join("cgroup.procs");
    let fd = open_raw(&procs_path, libc::O_WRONLY | libc::O_CLOEXEC)?;
    write_all_fd(
        fd.as_raw_fd(),
        b"0\n",
        "migrate agent into agent/cgroup.procs",
    )
}

fn open_raw(path: &Path, flags: libc::c_int) -> Result<OwnedFd> {
    let c_path = CString::new(path.as_os_str().as_bytes()).map_code(ErrorCode::Internal, || {
        format!("NUL in path {}", path.display())
    })?;
    let fd = unsafe { libc::open(c_path.as_ptr(), flags) };
    if fd < 0 {
        return Err(Error::from(std::io::Error::last_os_error())
            .context(format!("open {}", path.display())));
    }
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

fn create_events_inotify(events_path: &Path) -> Result<AsyncFd<OwnedFd>> {
    let raw = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
    if raw < 0 {
        return Err(Error::from(std::io::Error::last_os_error()).context("inotify_init1"));
    }
    let inotify_fd = unsafe { OwnedFd::from_raw_fd(raw) };
    let c_path = CString::new(events_path.as_os_str().as_bytes())
        .map_code(ErrorCode::Internal, || {
            format!("NUL in path {}", events_path.display())
        })?;
    let wd = unsafe {
        libc::inotify_add_watch(inotify_fd.as_raw_fd(), c_path.as_ptr(), libc::IN_MODIFY)
    };
    if wd < 0 {
        return Err(Error::from(std::io::Error::last_os_error())
            .context(format!("inotify_add_watch {}", events_path.display())));
    }
    // OwnedFd cannot change descriptor while registered with epoll.
    unsafe { AsyncFd::register(inotify_fd) }.map_err(|e| {
        Error::new(
            ErrorCode::Internal,
            format!(
                "register inotify AsyncFd for {}: {e}",
                events_path.display()
            ),
        )
    })
}

fn drain_inotify_fd(fd: RawFd) -> std::io::Result<()> {
    let mut buf = [0u8; 4096];
    loop {
        let n = unsafe { libc::read(fd, buf.as_mut_ptr().cast(), buf.len()) };
        if n < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            return Err(err);
        }
        if n == 0 {
            return Ok(());
        }
    }
}

fn pread_to_string(fd: RawFd, op: &str) -> Result<String> {
    let mut buf = [0u8; 4096];
    let mut offset = 0usize;
    loop {
        let n = unsafe {
            libc::pread(
                fd,
                buf.as_mut_ptr().add(offset).cast(),
                buf.len() - offset,
                offset as libc::off_t,
            )
        };
        if n < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            return Err(Error::from(err).context(op));
        }
        if n == 0 {
            break;
        }
        offset += n as usize;
        if offset == buf.len() {
            break;
        }
    }
    Ok(std::str::from_utf8(&buf[..offset])?.to_owned())
}

fn pwrite_all(fd: RawFd, data: &[u8], op: &str) -> Result<()> {
    let mut written = 0usize;
    while written < data.len() {
        let n = unsafe {
            libc::pwrite(
                fd,
                data.as_ptr().add(written).cast(),
                data.len() - written,
                written as libc::off_t,
            )
        };
        if n < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            return Err(Error::from(err).context(op));
        }
        written += n as usize;
    }
    Ok(())
}

fn write_all_fd(fd: RawFd, data: &[u8], op: &str) -> Result<()> {
    let mut written = 0usize;
    while written < data.len() {
        let n = unsafe { libc::write(fd, data.as_ptr().add(written).cast(), data.len() - written) };
        if n < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            return Err(Error::from(err).context(op));
        }
        written += n as usize;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_proc_cgroup_normalizes_agent_subgroup() {
        assert_eq!(
            parse_unit_cgroup_from_proc("0::/system.slice/sandbox-agent.service\n").unwrap(),
            PathBuf::from("/sys/fs/cgroup/system.slice/sandbox-agent.service")
        );
        assert_eq!(
            parse_unit_cgroup_from_proc("0::/system.slice/sandbox-agent.service/agent\n").unwrap(),
            PathBuf::from("/sys/fs/cgroup/system.slice/sandbox-agent.service")
        );
        assert!(parse_unit_cgroup_from_proc("0::/\n").is_err());
        assert!(parse_unit_cgroup_from_proc("0::/agent\n").is_err());
    }

    #[test]
    fn parse_events_extracts_populated_and_frozen() {
        let ev = parse_cgroup_events("populated 1\nfrozen 0\n").unwrap();
        assert!(ev.populated);
        assert!(!ev.frozen);

        let ev = parse_cgroup_events("populated 0\nfrozen 1\n").unwrap();
        assert!(!ev.populated);
        assert!(ev.frozen);

        assert!(parse_cgroup_events("populated 0\n").is_err());
    }

    #[test]
    fn retired_ops_ring_bounds_capacity_and_deduplicates() {
        let mut latch = WorkloadLatch::new(WorkloadState::Running, 0);
        for i in 0..80 {
            latch.retire_op(&format!("op-{i}"));
        }
        assert_eq!(latch.retired_ops.len(), RETIRED_OPS_CAP);
        assert!(!latch.is_retired("op-0"));
        assert!(!latch.is_retired("op-15"));
        assert!(latch.is_retired("op-16"));
        assert!(latch.is_retired("op-79"));
        latch.retire_op("op-79");
        assert_eq!(latch.retired_ops.len(), RETIRED_OPS_CAP);
    }
}
