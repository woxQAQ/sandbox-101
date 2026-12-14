use crate::{Error, ErrorCode, Result, ResultContext};
use crate::{
    number,
    server::{Input, Output, next_upload_input},
    string,
    wire::CHUNK,
};
use serde_json::json;
use std::{
    fs::{File, OpenOptions},
    io::Write,
    os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Component, Path, PathBuf},
};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};

const TRANSFER_LIMIT: u64 = 1024 * 1024 * 1024;

pub fn atomic_write(path: &Path, data: &[u8], mode: u32) -> Result<()> {
    (|| -> Result<()> {
        let parent = parent(path)?;
        let mut temp = tempfile::NamedTempFile::new_in(parent)?;
        temp.as_file()
            .set_permissions(std::fs::Permissions::from_mode(mode & 0o777))?;
        temp.write_all(data)?;
        temp.as_file().sync_all()?;
        temp.persist(path).map_err(|e| e.error)?;
        File::open(parent)?.sync_all()?;
        Ok(())
    })()
    .or_context(|| format!("atomic write {}", path.display()))
}

fn parent(path: &Path) -> Result<&Path> {
    path.parent()
        .filter(|p| !p.as_os_str().is_empty())
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "path needs a parent directory"))
}

fn validate_path(raw: &str) -> Result<PathBuf> {
    let path = PathBuf::from(raw);
    ensure!(path.is_absolute(), "path must be absolute");
    ensure!(
        !path.components().any(|c| matches!(c, Component::ParentDir)),
        "parent traversal is invalid"
    );
    Ok(path)
}

fn metadata(path: &Path) -> Result<serde_json::Value> {
    let m = std::fs::symlink_metadata(path).or_context(|| format!("stat {}", path.display()))?;
    Ok(json!({
        "path": path.to_string_lossy(),
        "size": m.len().to_string(),
        "mode": m.mode() & 0o7777,
        "uid": m.uid(),
        "gid": m.gid(),
        "mtime_seconds": m.mtime(),
        "directory": m.is_dir(),
        "symlink": m.file_type().is_symlink(),
    }))
}

// setfsuid/setfsgid via raw syscalls affect only this blocking worker thread.
// No async suspension or runtime thread runs with borrowed filesystem identity.
fn with_identity<T>(identity: (u32, u32), operation: impl FnOnce() -> Result<T>) -> Result<T> {
    struct Restore {
        uid: u32,
        gid: u32,
        groups: Option<Vec<libc::gid_t>>,
    }
    impl Drop for Restore {
        fn drop(&mut self) {
            unsafe {
                libc::syscall(libc::SYS_setfsuid, self.uid);
                libc::syscall(libc::SYS_setfsgid, self.gid);
                let groups_ok = self.groups.as_ref().is_none_or(|groups| {
                    libc::syscall(libc::SYS_setgroups, groups.len(), groups.as_ptr()) == 0
                });
                let restored_uid = libc::syscall(libc::SYS_setfsuid, u32::MAX) as u32;
                let restored_gid = libc::syscall(libc::SYS_setfsgid, u32::MAX) as u32;
                if !groups_ok || restored_uid != self.uid || restored_gid != self.gid {
                    std::process::abort();
                }
            }
        }
    }
    let groups = if unsafe { libc::geteuid() } == 0 {
        let n = unsafe { libc::getgroups(0, std::ptr::null_mut()) };
        ensure!(n >= 0, Internal => "cannot read supplementary groups");
        let mut groups = vec![0; n as usize];
        ensure!(
            unsafe { libc::getgroups(n, groups.as_mut_ptr()) } >= 0,
            Internal => "cannot read supplementary groups"
        );
        ensure!(
            unsafe { libc::syscall(libc::SYS_setgroups, 0, std::ptr::null::<libc::gid_t>()) } == 0,
            Internal => "cannot clear filesystem supplementary groups"
        );
        Some(groups)
    } else {
        None
    };
    let gid = unsafe { libc::syscall(libc::SYS_setfsgid, identity.1) } as u32;
    let uid = unsafe { libc::syscall(libc::SYS_setfsuid, identity.0) } as u32;
    let _restore = Restore { uid, gid, groups };
    let current_uid = unsafe { libc::syscall(libc::SYS_setfsuid, u32::MAX) } as u32;
    let current_gid = unsafe { libc::syscall(libc::SYS_setfsgid, u32::MAX) } as u32;
    ensure!(
        current_uid == identity.0 && current_gid == identity.1,
        Internal => "cannot assume workload filesystem identity"
    );
    operation()
}

async fn access<T: Send + 'static>(
    identity: (u32, u32),
    operation: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(move || with_identity(identity, operation)).await?
}

pub async fn dispatch(
    agent: &std::sync::Arc<crate::Agent>,
    out: &Output,
    mut input: Input,
) -> Result<()> {
    let identity = (agent.config.uid, agent.config.gid);
    let p = out.request.params_json();
    let target = validate_path(string(&p, "path")?)?;
    match out.request.method.as_str() {
        "fs_read" => {
            // O_NONBLOCK keeps a writer-less FIFO or device from stalling the
            // RPC slot; the type check runs on the acquired descriptor itself.
            let file = access(identity, move || {
                let file = OpenOptions::new()
                    .read(true)
                    .custom_flags(libc::O_NONBLOCK)
                    .open(&target)
                    .or_context(|| format!("open {} for read", target.display()))?;
                ensure!(file.metadata()?.is_file(), "read requires a regular file");
                Ok(file)
            })
            .await?;
            let mut file = tokio::fs::File::from_std(file);
            let offset = if p.get("offset").is_some() {
                number(&p, "offset")?
            } else {
                0
            };
            file.seek(std::io::SeekFrom::Start(offset)).await?;
            let mut remaining = if p.get("length").is_some() {
                number(&p, "length")?
            } else {
                u64::MAX
            };
            let mut buf = vec![0; CHUNK];
            let mut size = 0u64;
            while remaining > 0 {
                let limit = remaining.min(CHUNK as u64) as usize;
                let n = tokio::select! {
                    _ = out.cancel.cancelled() => bail!(Internal => "connection closed"),
                    result = file.read(&mut buf[..limit]) => result?,
                };
                if n == 0 {
                    break;
                }
                out.event(
                    json!({"offset": (offset + size).to_string()}),
                    buf[..n].to_vec(),
                )
                .await?;
                size += n as u64;
                remaining -= n as u64;
            }
            out.done(json!({"bytes": size.to_string()})).await
        }
        "fs_write" => {
            let mode = if p.get("mode").is_some() {
                number(&p, "mode")? as u32
            } else {
                0o600
            };
            let location = target.clone();
            let temp = access(identity, move || {
                let temp = tempfile::NamedTempFile::new_in(parent(&location)?)?;
                temp.as_file()
                    .set_permissions(std::fs::Permissions::from_mode(mode & 0o777))?;
                Ok(temp)
            })
            .await?;
            let size = receive(out, &mut input, temp.as_file()).await?;
            access(identity, move || {
                temp.as_file().sync_all()?;
                temp.persist(&target).map_err(|e| e.error)?;
                File::open(parent(&target)?)?.sync_all()?;
                Ok(())
            })
            .await?;
            out.done(json!({"bytes": size.to_string()})).await
        }
        _ => {
            let method = out.request.method.clone();
            let result = access(identity, move || -> Result<serde_json::Value> {
                match method.as_str() {
                    "fs_stat" => metadata(&target),
                    "fs_list" => {
                        let mut entries = Vec::new();
                        for entry in std::fs::read_dir(&target)? {
                            let entry = entry?;
                            ensure!(
                                entries.len() < 10_000,
                                ResourceExhausted => "directory listing exceeds 10000 entries"
                            );
                            entries.push(metadata(&entry.path())?);
                        }
                        let value = json!({"entries": entries});
                        ensure!(
                            serde_json::to_vec(&value)?.len() < 4 * 1024 * 1024,
                            ResourceExhausted => "directory listing too large"
                        );
                        Ok(value)
                    }
                    "fs_mkdir" => {
                        std::fs::create_dir_all(&target)?;
                        Ok(json!({}))
                    }
                    "fs_rm" => {
                        let recursive = match p.get("recursive") {
                            None => true,
                            Some(v) => v.as_bool().ok_or_else(|| {
                                Error::new(ErrorCode::Invalid, "recursive must be a boolean")
                            })?,
                        };
                        let m = std::fs::symlink_metadata(&target)?;
                        if m.is_dir() {
                            if recursive {
                                std::fs::remove_dir_all(&target)?;
                            } else {
                                std::fs::remove_dir(&target)?;
                            }
                        } else {
                            std::fs::remove_file(&target)?;
                        }
                        Ok(json!({}))
                    }
                    "fs_rename" => {
                        let destination = validate_path(string(&p, "destination")?)?;
                        std::fs::rename(&target, &destination).or_context(|| {
                            format!("rename {} -> {}", target.display(), destination.display())
                        })?;
                        File::open(parent(&destination)?)?.sync_all()?;
                        File::open(parent(&target)?)?.sync_all()?;
                        Ok(json!({}))
                    }
                    _ => bail!("unknown filesystem method"),
                }
            })
            .await?;
            out.done(result).await
        }
    }
}

async fn receive(out: &Output, input: &mut Input, file: &File) -> Result<u64> {
    let mut writer = tokio::fs::File::from_std(file.try_clone()?);
    let mut total = out.request.data.len() as u64;
    writer.write_all(&out.request.data).await?;
    let mut eof = out.request.eof;
    while !eof {
        let frame = next_upload_input(input, out).await?;
        total += frame.data.len() as u64;
        ensure!(total <= TRANSFER_LIMIT, ResourceExhausted => "transfer exceeds 1 GiB");
        writer.write_all(&frame.data).await?;
        eof = frame.eof;
    }
    writer.flush().await?;
    writer.sync_all().await?;
    ensure!(
        !out.cancel.is_cancelled(),
        Internal => "connection closed before commit"
    );
    Ok(total)
}
