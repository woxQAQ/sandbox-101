use crate::{Error, ErrorCode, Result, ResultContext};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value as Json};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub const MAX_FRAME: usize = 8 * 1024 * 1024;
pub const CHUNK: usize = 64 * 1024;

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Frame {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub method: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub params: Option<Map<String, Json>>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub eof: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub error: String,
    #[serde(skip)]
    pub data: Vec<u8>,
}

pub async fn read_frame<R: AsyncRead + Unpin>(r: &mut R) -> Result<Option<Frame>> {
    let mut prefix = [0u8; 4];
    if r.read(&mut prefix[..1])
        .await
        .or_context(|| "read frame prefix".into())?
        == 0
    {
        return Ok(None);
    }
    r.read_exact(&mut prefix[1..])
        .await
        .or_context(|| "read frame length".into())?;
    let total = u32::from_be_bytes(prefix) as usize;
    if !(6..=MAX_FRAME).contains(&total) {
        bail!("invalid frame length {total}");
    }
    let mut payload = vec![0; total];
    r.read_exact(&mut payload)
        .await
        .or_context(|| format!("read frame payload ({total} bytes)"))?;
    let header_len = u32::from_be_bytes(payload[..4].try_into().unwrap()) as usize;
    if header_len < 2 || header_len > total - 4 {
        bail!("invalid frame header length {header_len}");
    }
    let mut frame: Frame = serde_json::from_slice(&payload[4..4 + header_len])
        .map_code(ErrorCode::Invalid, || "decode frame header".into())?;
    if total > 4 + header_len {
        frame.data = payload[4 + header_len..].to_vec();
    }
    Ok(Some(frame))
}

pub async fn write_frame<W: AsyncWrite + Unpin>(w: &mut W, frame: &Frame) -> Result<()> {
    let header = serde_json::to_vec(frame)?;
    let total = 4 + header.len() + frame.data.len();
    if total > MAX_FRAME {
        bail!("invalid frame length {total}");
    }
    let mut prefix = [0u8; 8];
    prefix[..4].copy_from_slice(&(total as u32).to_be_bytes());
    prefix[4..8].copy_from_slice(&(header.len() as u32).to_be_bytes());
    w.write_all(&prefix)
        .await
        .or_context(|| "write frame length".into())?;
    w.write_all(&header)
        .await
        .or_context(|| "write frame header".into())?;
    if !frame.data.is_empty() {
        w.write_all(&frame.data)
            .await
            .or_context(|| "write frame payload".into())?;
    }
    Ok(())
}

impl Frame {
    pub fn params_json(&self) -> Json {
        match &self.params {
            Some(map) => Json::Object(map.clone()),
            None => Json::Object(Map::new()),
        }
    }

    pub fn has_params(&self) -> bool {
        self.params.as_ref().is_some_and(|m| !m.is_empty())
    }

    pub fn reply(&self, params: Json, data: Vec<u8>, eof: bool) -> Frame {
        let params = match params {
            Json::Object(map) if !map.is_empty() => Some(map),
            _ => None,
        };
        Frame {
            id: self.id.clone(),
            method: self.method.clone(),
            params,
            eof,
            error: String::new(),
            data,
        }
    }

    pub fn failure(&self, error: Error) -> Frame {
        let params = serde_json::json!({"error_code": error.code.as_str()});
        let mut f = self.reply(params, vec![], true);
        f.error = error.to_string();
        f
    }
}
