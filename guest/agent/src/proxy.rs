use crate::Agent;
use crate::{Result, ResultContext};
use serde_json::json;
use std::{sync::Arc, time::Duration};
use tokio::{net::TcpListener, sync::Semaphore};
use tokio_vsock::{VsockAddr, VsockStream};

pub async fn listeners(agent: Arc<Agent>) -> Result<()> {
    let http = match TcpListener::bind("127.0.0.1:3128").await {
        Ok(listener) => listener,
        Err(error) => {
            eprintln!("sandbox-agent: HTTP proxy bridge 127.0.0.1:3128 unavailable: {error}");
            std::future::pending::<()>().await;
            return Ok(());
        }
    };
    let socks = match TcpListener::bind("127.0.0.1:1080").await {
        Ok(listener) => listener,
        Err(error) => {
            eprintln!("sandbox-agent: SOCKS proxy bridge 127.0.0.1:1080 unavailable: {error}");
            std::future::pending::<()>().await;
            return Ok(());
        }
    };
    let slots = Arc::new(Semaphore::new(64));
    loop {
        let (mut guest, port) = tokio::select! {r=http.accept()=>{let(s,_)=r?;(s,2049)},r=socks.accept()=>{let(s,_)=r?;(s,2050)}};
        let Ok(permit) = slots.clone().try_acquire_owned() else {
            continue;
        };
        let bridge = bridge(&agent, async move {
            let _permit = permit;
            let mut host = tokio::time::timeout(
                Duration::from_secs(5),
                VsockStream::connect(VsockAddr::new(2, port)),
            )
            .await??;
            tokio::io::copy_bidirectional(&mut guest, &mut host).await?;
            Ok(())
        });
        tokio::spawn(bridge);
    }
}

fn bridge(
    agent: &Arc<Agent>,
    io: impl Future<Output = Result<()>> + 'static,
) -> impl Future<Output = Result<()>> + 'static {
    let state = agent.clone();
    crate::Streams::track(Some(&agent.outbound), async move {
        if state.quiesced.load(std::sync::atomic::Ordering::SeqCst) {
            return Ok(());
        }
        io.await
    })
}

pub async fn raw_port_forward<S>(mut stream: S, request: crate::wire::Frame) -> Result<()>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let result: Result<tokio::net::TcpStream> = async {
        ensure!(
            !request.id.is_empty() && request.id.len() <= 128 && request.error.is_empty(),
            "invalid port_forward request"
        );
        ensure!(
            request.data.is_empty(),
            "raw port_forward sends payload only after ready"
        );
        let port = crate::number(&request.params_json(), "port")?;
        ensure!((1..=65535).contains(&port), "invalid port");
        Ok(tokio::time::timeout(
            Duration::from_secs(5),
            tokio::net::TcpStream::connect((std::net::Ipv4Addr::LOCALHOST, port as u16)),
        )
        .await??)
    }
    .await
    .or_context(|| crate::server::request_context(&request));
    let mut guest = match result {
        Ok(guest) => guest,
        Err(error) => {
            crate::wire::write_frame(&mut stream, &request.failure(error)).await?;
            return Ok(());
        }
    };
    crate::wire::write_frame(
        &mut stream,
        &request.reply(json!({"ready":true}), vec![], false),
    )
    .await?;
    tokio::io::copy_bidirectional(&mut stream, &mut guest).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn reset_cancels_both_pending_and_unscheduled_dials() {
        let agent = Agent::new(crate::Config::default());
        agent.outbound.open();
        let pending = bridge(&agent, std::future::pending());
        tokio::pin!(pending);
        tokio::select! {
            biased;
            _ = &mut pending => panic!("dial ended before reset"),
            _ = tokio::task::yield_now() => {}
        }
        let queued = bridge(&agent, async {
            panic!("inherited dial started during reset")
        });
        let (reset, first, second) = tokio::time::timeout(Duration::from_secs(1), async {
            tokio::join!(biased; agent.reset_workloads(), pending, queued)
        })
        .await
        .unwrap();
        reset.unwrap();
        first.unwrap();
        second.unwrap();
    }
}
