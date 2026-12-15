use crate::{
    Agent, string,
    wire::{self, Frame},
};
use crate::{Error, ErrorCode, Result, ResultContext};
use serde_json::json;
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::{Mutex, mpsc},
};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Portal {
    Control,
    Workload,
}
#[derive(Clone)]
pub struct Output {
    pub request: Frame,
    pub tx: mpsc::Sender<Frame>,
    pub cancel: CancellationToken,
}
impl Output {
    pub async fn send(&self, frame: Frame) -> Result<()> {
        tokio::select! {
            _ = self.cancel.cancelled() => bail!(Internal => "connection closed"),
            result = tokio::time::timeout(Duration::from_secs(30), self.tx.send(frame)) => {
                match result {
                    Ok(Ok(())) => Ok(()),
                    _ => {
                        self.cancel.cancel();
                        bail!(Internal => "output stalled or disconnected")
                    }
                }
            }
        }
    }
    pub async fn event(&self, params: serde_json::Value, data: Vec<u8>) -> Result<()> {
        self.send(self.request.reply(params, data, false)).await
    }
    pub async fn done(&self, params: serde_json::Value) -> Result<()> {
        self.send(self.request.reply(params, vec![], true)).await
    }
}
pub type Input = mpsc::Receiver<Frame>;

pub async fn serve_connection<S>(agent: Arc<Agent>, mut stream: S, portal: Portal) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let mut first =
        tokio::time::timeout(Duration::from_secs(30), wire::read_frame(&mut stream)).await??;
    if portal == Portal::Workload && first.as_ref().is_some_and(|f| f.method == "port_forward") {
        use std::sync::atomic::Ordering;
        struct StreamGuard(Arc<Agent>);
        impl Drop for StreamGuard {
            fn drop(&mut self) {
                self.0.active_streams.fetch_sub(1, Ordering::SeqCst);
            }
        }
        agent.active_streams.fetch_add(1, Ordering::SeqCst);
        let _guard = StreamGuard(agent.clone());
        let request = first.take().unwrap();
        if agent.is_workload_gated() {
            wire::write_frame(
                &mut stream,
                &request.failure(Error::new(ErrorCode::Quiesced, "agent is quiesced")),
            )
            .await?;
            return Ok(());
        }
        return crate::proxy::raw_port_forward(stream, request).await;
    }
    let (mut read, mut write) = tokio::io::split(stream);
    let (tx, mut rx) = mpsc::channel::<Frame>(8);
    let cancel = CancellationToken::new();
    let writer_cancel = cancel.clone();
    let writer = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = writer_cancel.cancelled() => break,
                frame = rx.recv() => {
                    let Some(frame) = frame else { break; };
                    if !matches!(
                        tokio::time::timeout(Duration::from_secs(30), wire::write_frame(&mut write, &frame)).await,
                        Ok(Ok(()))
                    ) {
                        writer_cancel.cancel();
                        break;
                    }
                }
            }
        }
    });
    let active: Arc<Mutex<BTreeMap<String, mpsc::Sender<Frame>>>> =
        Arc::new(Mutex::new(BTreeMap::new()));
    let outcome = async {
        loop {
            let next = if let Some(frame) = first.take() {
                Some(frame)
            } else {
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    result = wire::read_frame(&mut read) => result?
                }
            };
            let Some(frame) = next else {
                break;
            };
            ensure!(
                !frame.id.is_empty() && frame.id.len() <= 128 && frame.method.len() <= 128,
                "invalid request identity"
            );
            ensure!(frame.error.is_empty(), "client error frames are invalid");
            if frame.method.is_empty() {
                ensure!(
                    frame.data.len() <= wire::CHUNK,
                    "input chunk exceeds 64 KiB"
                );
                ensure!(!frame.has_params(), "continuation must not carry params");
                let sender = active.lock().await.get(&frame.id).cloned();
                let Some(sender) = sender else {
                    // Ignore late continuation frames for an RPC that already finished
                    // instead of tearing down every concurrent RPC on this connection.
                    continue;
                };
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    result = tokio::time::timeout(Duration::from_secs(30), sender.send(frame)) => {
                        match result {
                            Ok(Ok(())) | Ok(Err(_)) => {}
                            Err(_) => bail!("input stalled"),
                        }
                    }
                }
                continue;
            }
            let mut requests = active.lock().await;
            // Duplicate active IDs are a connection error, never a second execution.
            ensure!(
                !requests.contains_key(&frame.id),
                "duplicate active request id"
            );
            let slots = if portal == Portal::Workload && frame.method != "info" {
                agent.requests.clone()
            } else {
                agent.control_requests.clone()
            };
            let permit = if requests.len() < 16 {
                slots.try_acquire_owned().ok()
            } else {
                None
            };
            let Some(permit) = permit else {
                drop(requests);
                Output {
                    request: frame.clone(),
                    tx: tx.clone(),
                    cancel: cancel.clone(),
                }
                .send(frame.failure(Error::new(
                    ErrorCode::ResourceExhausted,
                    "request capacity exhausted",
                )))
                .await?;
                continue;
            };
            let (input_tx, input) = mpsc::channel(8);
            requests.insert(frame.id.clone(), input_tx);
            drop(requests);
            let agent = agent.clone();
            let active = active.clone();
            let output = Output {
                request: frame.clone(),
                tx: tx.clone(),
                cancel: cancel.clone(),
            };
            tokio::spawn(async move {
                let _permit = permit;
                let result = dispatch(agent, portal, &output, input)
                    .await
                    .or_context(|| request_context(&frame));
                if let Err(error) = result {
                    let _ = output.send(frame.failure(error)).await;
                }
                active.lock().await.remove(&frame.id);
            });
        }
        Ok(())
    }
    .await;
    cancel.cancel();
    writer.await?;
    outcome
}

async fn dispatch(agent: Arc<Agent>, portal: Portal, out: &Output, input: Input) -> Result<()> {
    let f = &out.request;
    let p = f.params_json();
    if portal == Portal::Control {
        return match f.method.as_str() {
            "ping" => out.send(crate::system::ping(&agent, f)?).await,
            "reseed" | "clock_sync" => out.send(crate::system::dispatch(f)?).await,
            "freeze" => out.send(crate::system::freeze(&agent, f).await?).await,
            "thaw" => out.send(crate::system::thaw(&agent, f).await?).await,
            "activate" => out.send(crate::system::activate(&agent, f).await?).await,
            "prepare_template" => {
                out.send(crate::system::prepare_template(&agent, f).await?)
                    .await
            }
            "quiesce" => {
                agent
                    .manual_quiesced
                    .store(true, std::sync::atomic::Ordering::SeqCst);
                let running = agent
                    .processes
                    .lock()
                    .await
                    .values()
                    .filter(|p| p.status.lock().unwrap().exit.is_none())
                    .count();
                let sessions = agent.sessions.lock().await.len();
                let in_flight = 128 - agent.requests.available_permits()
                    + agent
                        .active_streams
                        .load(std::sync::atomic::Ordering::SeqCst);
                out.done(json!({
                    "quiescent": running == 0 && sessions == 0 && in_flight == 0,
                    "in_flight": in_flight,
                    "running_processes": running,
                    "sessions": sessions,
                }))
                .await
            }
            _ => bail!(Unauthorized => "method is not authorized on control portal"),
        };
    }
    if matches!(
        f.method.as_str(),
        "ping"
            | "reseed"
            | "clock_sync"
            | "activate"
            | "quiesce"
            | "prepare_template"
            | "freeze"
            | "thaw"
    ) {
        bail!(Unauthorized => "method is not authorized on workload portal");
    }
    ensure!(
        !agent.is_workload_gated() || f.method == "info",
        Quiesced => "agent is quiesced"
    );
    match f.method.as_str() {
        "info" => {
            let a = agent.activation.lock().await;
            let snap = agent.freezer.snapshot();
            let manual_quiesced = agent
                .manual_quiesced
                .load(std::sync::atomic::Ordering::SeqCst);
            out.done(json!({
                "protocol": 1,
                "portal": "workload",
                "sandbox_id": a.sandbox_id,
                "network": a.network,
                "active": !a.sandbox_id.is_empty(),
                "processes": agent.processes.lock().await.len(),
                "in_flight": (128 - agent.requests.available_permits())
                    + agent.active_streams.load(std::sync::atomic::Ordering::SeqCst),
                "quiesced": manual_quiesced || (!snap.frozen && snap.state != "running"),
                "frozen": snap.frozen,
                "state": snap.state,
            }))
            .await
        }
        "exec" if p.get("session_id").is_some() => crate::session::execute(&agent, out).await,
        "exec" | "pty_open" => crate::process::execute(&agent, out, input).await,
        "proc_ps" | "proc_kill" | "proc_logs" | "proc_attach" | "pty_resize" => {
            crate::process::dispatch(&agent, out).await
        }
        "session_create" | "session_list" | "session_rm" => {
            crate::session::dispatch(&agent, out).await
        }
        "fs_read" | "fs_write" | "fs_stat" | "fs_list" | "fs_mkdir" | "fs_rm" | "fs_rename" => {
            crate::fs::dispatch(&agent, out, input).await
        }
        "port_forward" => bail!("port_forward requires a fresh exclusive connection"),
        "cancel" => {
            let process_id = string(&p, "process_id")?;
            let process = agent
                .processes
                .lock()
                .await
                .get(process_id)
                .cloned()
                .ok_or_else(|| {
                    Error::new(ErrorCode::NotFound, format!("unknown process {process_id}"))
                })?;
            process.signal(libc::SIGKILL)?;
            out.done(json!({})).await
        }
        _ => bail!("unknown workload method"),
    }
}

pub async fn next_upload_input(input: &mut Input, out: &Output) -> Result<Frame> {
    next_upload_input_with_timeout(input, out, Duration::from_secs(60)).await
}

async fn next_upload_input_with_timeout(
    input: &mut Input,
    out: &Output,
    timeout: Duration,
) -> Result<Frame> {
    tokio::select! {
        _ = out.cancel.cancelled() => bail!(Internal => "connection closed"),
        result = tokio::time::timeout(timeout, input.recv()) => {
            result?.ok_or_else(|| Error::new(ErrorCode::Internal, "input closed without eof"))
        }
    }
}

pub async fn next_process_input(input: &mut Input, out: &Output) -> Result<Frame> {
    tokio::select! {
        _ = out.cancel.cancelled() => bail!(Internal => "connection closed"),
        frame = input.recv() => {
            frame.ok_or_else(|| Error::new(ErrorCode::Internal, "input closed without eof"))
        }
    }
}

// Do not format all params: commands and environment values are private.
pub(crate) fn request_context(frame: &Frame) -> String {
    let params = frame.params_json();
    let targets: Vec<_> = ["path", "destination", "process_id", "session_id", "port"]
        .iter()
        .filter_map(|key| {
            let value = params.get(key)?;
            if let Some(value) = value.as_str() {
                Some(format!("{key}={value:?}"))
            } else if *key == "port" {
                value.as_u64().map(|value| format!("port={value}"))
            } else {
                None
            }
        })
        .collect();
    format!("guest {} {}", frame.method, targets.join(" "))
}

#[cfg(test)]
mod input_timeout_tests {
    use super::*;

    fn test_output() -> (Output, mpsc::Receiver<Frame>) {
        let (tx, rx) = mpsc::channel(4);
        let out = Output {
            request: Frame {
                id: "1".into(),
                method: "test".into(),
                ..Default::default()
            },
            tx,
            cancel: CancellationToken::new(),
        };
        (out, rx)
    }

    #[tokio::test]
    async fn upload_input_times_out_when_idle() {
        let (_tx, mut rx) = mpsc::channel(1);
        let (out, _out_rx) = test_output();
        let err = next_upload_input_with_timeout(&mut rx, &out, Duration::from_millis(20))
            .await
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::Internal);
    }

    #[tokio::test]
    async fn process_input_survives_idle_and_cancels_on_disconnect() {
        let (tx, mut rx) = mpsc::channel(1);
        let (out, _out_rx) = test_output();
        let fut = tokio::spawn(async move { next_process_input(&mut rx, &out).await });
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert!(
            !fut.is_finished(),
            "process input must not time out while idle"
        );
        tx.send(Frame {
            id: "1".into(),
            data: b"hi".to_vec(),
            eof: true,
            ..Default::default()
        })
        .await
        .unwrap();
        let frame = fut.await.unwrap().unwrap();
        assert_eq!(frame.data, b"hi");
        assert!(frame.eof);
    }
}
