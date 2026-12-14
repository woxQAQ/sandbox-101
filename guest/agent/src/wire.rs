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
        self.failure_with(error.code, error.params.clone(), error.to_string())
    }

    pub fn failure_with(&self, code: ErrorCode, mut params: Json, message: impl ToString) -> Frame {
        params["error_code"] = serde_json::json!(code.as_str());
        let mut f = self.reply(params, vec![], true);
        f.error = message.to_string();
        f
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn framing_back_to_back_and_bounds() {
        let (mut a, mut b) = tokio::io::duplex(4096);
        let base = Frame {
            id: "x".into(),
            method: "info".into(),
            ..Default::default()
        };
        let f = base.reply(
            serde_json::json!({"n":42,"env":{"X":"y"}}),
            vec![1, 2],
            true,
        );
        write_frame(&mut a, &f).await.unwrap();
        write_frame(&mut a, &f).await.unwrap();
        for _ in 0..2 {
            assert_eq!(read_frame(&mut b).await.unwrap().unwrap(), f);
        }
        a.write_all(&((MAX_FRAME + 1) as u32).to_be_bytes())
            .await
            .unwrap();
        let err = read_frame(&mut b).await.unwrap_err();
        assert_eq!(err.code, ErrorCode::Invalid);
    }

    #[tokio::test]
    async fn golden_wire_matches_go() {
        let frame = Frame {
            id: "a".into(),
            method: "ping".into(),
            data: vec![0, 1],
            eof: true,
            ..Default::default()
        };
        let mut encoded = Vec::new();
        write_frame(&mut encoded, &frame).await.unwrap();
        // Fixed golden wire vector: total=43 (0x2b), header_len=37 (0x25), JSON header, [0x00, 0x01].
        const WANT: &[u8] = concat!(
            "\x00\x00\x00\x2b",
            "\x00\x00\x00\x25",
            r#"{"id":"a","method":"ping","eof":true}"#,
            "\x00\x01",
        )
        .as_bytes();
        assert_eq!(encoded, WANT);
    }

    #[tokio::test]
    async fn truncated_prefix_is_error() {
        let (mut a, mut b) = tokio::io::duplex(16);
        a.write_all(&[0, 0]).await.unwrap();
        drop(a);
        let err = read_frame(&mut b).await.unwrap_err();
        assert_eq!(err.code, ErrorCode::Internal);
    }

    fn decode_hex(s: &str) -> Vec<u8> {
        let bytes = s.as_bytes();
        assert_eq!(bytes.len() % 2, 0);
        (0..bytes.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
            .collect()
    }

    #[derive(Deserialize)]
    struct GoldenFixture {
        canonical_encode: Vec<GoldenCase>,
        decode_equivalence: Vec<GoldenCase>,
        invalid_wire: Vec<InvalidVector>,
    }

    #[derive(Deserialize)]
    struct GoldenCase {
        name: String,
        frame: GoldenFrame,
        wire_hex: String,
    }

    #[derive(Deserialize)]
    struct GoldenFrame {
        #[serde(default)]
        id: String,
        #[serde(default)]
        method: String,
        #[serde(default)]
        params: Option<Map<String, Json>>,
        #[serde(default)]
        eof: bool,
        #[serde(default)]
        error: String,
        #[serde(default)]
        data_hex: String,
    }

    #[derive(Deserialize)]
    struct InvalidVector {
        name: String,
        wire_hex: String,
    }

    impl GoldenFrame {
        fn into_frame(self) -> Frame {
            Frame {
                id: self.id,
                method: self.method,
                params: self.params,
                eof: self.eof,
                error: self.error,
                data: decode_hex(&self.data_hex),
            }
        }
    }

    #[tokio::test]
    async fn shared_golden_wire_vectors() {
        let raw = include_str!("../../../protocol/testdata/wire_v1_golden.json");
        let fixture: GoldenFixture = serde_json::from_str(raw).unwrap();
        for case in fixture.canonical_encode {
            let want = decode_hex(&case.wire_hex);
            let frame = case.frame.into_frame();
            let mut encoded = Vec::new();
            write_frame(&mut encoded, &frame).await.unwrap();
            assert_eq!(encoded, want, "encode mismatch for {}", case.name);
            let mut cursor = std::io::Cursor::new(want);
            let decoded = read_frame(&mut cursor).await.unwrap().unwrap();
            assert_eq!(decoded, frame, "decode mismatch for {}", case.name);
        }
        for case in fixture.decode_equivalence {
            let wire = decode_hex(&case.wire_hex);
            let want = case.frame.into_frame();
            let mut cursor = std::io::Cursor::new(wire);
            let decoded = read_frame(&mut cursor).await.unwrap().unwrap();
            assert_eq!(decoded, want, "decode_equiv mismatch for {}", case.name);
        }
        for case in fixture.invalid_wire {
            let wire = decode_hex(&case.wire_hex);
            let mut cursor = std::io::Cursor::new(wire);
            assert!(
                read_frame(&mut cursor).await.is_err(),
                "expected error for invalid vector {}",
                case.name
            );
        }
    }
}
