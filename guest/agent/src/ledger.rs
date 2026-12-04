//! Bounded in-memory keyed-exec deduplication scoped to the active sandbox identity.
//! Cross-rollback or cross-restart durability is enforced by the host control plane.
use crate::Result;
use std::{
    collections::HashMap,
    fs::File,
    io::Read,
    path::{Path, PathBuf},
    sync::Mutex,
};

pub const OUTPUT_BYTES: usize = 64 * 1024;
pub const MAX_ENTRIES: u32 = 1024;

#[derive(Clone, Default)]
pub struct Saved {
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
    pub stdout_bytes: u64,
    pub stderr_bytes: u64,
    pub exit_code: i32,
}

impl Saved {
    pub fn append(&mut self, stream: &str, bytes: &[u8]) {
        let (buffer, count) = if stream == "stdout" {
            (&mut self.stdout, &mut self.stdout_bytes)
        } else {
            (&mut self.stderr, &mut self.stderr_bytes)
        };
        *count = count.saturating_add(bytes.len() as u64);
        buffer.extend_from_slice(&bytes[..bytes.len().min(OUTPUT_BYTES - buffer.len())]);
    }
}

pub enum Admission {
    New([u8; 32]),
    Completed(Saved),
    InProgress,
    Unknown,
    Conflict,
    Exhausted,
}

#[derive(Clone)]
enum EntryState {
    InProgress,
    Completed(Saved),
    Unknown,
}

struct Entry {
    params_hash: [u8; 32],
    state: EntryState,
}

struct State {
    sandbox_id: String,
    entries: HashMap<[u8; 32], Entry>,
}

pub struct Ledger {
    state: Mutex<State>,
    salt: [u8; 32],
    max_entries: u32,
    pub directory: PathBuf,
}

impl Ledger {
    pub fn open(directory: &Path, max_entries: u32) -> Result<Self> {
        ensure!(
            (1..=MAX_ENTRIES).contains(&max_entries),
            "invalid exec ledger admission bound"
        );
        ensure!(
            directory.is_absolute(),
            "exec ledger directory must be absolute"
        );
        let mut salt = [0u8; 32];
        File::open("/dev/urandom")?.read_exact(&mut salt)?;
        let directory = directory
            .canonicalize()
            .unwrap_or_else(|_| directory.to_path_buf());
        Ok(Self {
            state: Mutex::new(State {
                sandbox_id: String::new(),
                entries: HashMap::new(),
            }),
            salt,
            max_entries,
            directory,
        })
    }

    pub fn identity(&self) -> Result<String> {
        Ok(self.state.lock().unwrap().sandbox_id.clone())
    }

    pub fn ensure_identity_switchable(&self, id: &str, prepare: bool) -> Result<()> {
        let state = self.state.lock().unwrap();
        if state.sandbox_id == id && !prepare {
            return Ok(());
        }
        let running = state
            .entries
            .values()
            .any(|e| matches!(e.state, EntryState::InProgress));
        ensure!(
            !running,
            Quiesced => "keyed exec is still in progress; drain before changing identity"
        );
        Ok(())
    }

    pub fn set_identity(&self, id: &str, prepare: bool) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        if state.sandbox_id == id && !prepare {
            return Ok(());
        }
        let running = state
            .entries
            .values()
            .any(|e| matches!(e.state, EntryState::InProgress));
        ensure!(
            !running,
            Quiesced => "keyed exec is still in progress; drain before changing identity"
        );
        state.entries.clear();
        state.sandbox_id = id.to_owned();
        Ok(())
    }

    pub fn fingerprint(&self, domain: &str, data: &[u8]) -> [u8; 32] {
        let mut hash = blake3::Hasher::new_keyed(&self.salt);
        hash.update(domain.as_bytes());
        hash.update(&[0]);
        hash.update(data);
        *hash.finalize().as_bytes()
    }

    pub fn admit(&self, identity: &str, key: &str, fingerprint: &[u8; 32]) -> Result<Admission> {
        let key_hash = self.fingerprint("exec-key-v1", key.as_bytes());
        let mut state = self.state.lock().unwrap();
        ensure!(
            state.sandbox_id == identity,
            Conflict => "exec ledger identity changed"
        );
        if let Some(entry) = state.entries.get(&key_hash) {
            return Ok(if &entry.params_hash != fingerprint {
                Admission::Conflict
            } else {
                match &entry.state {
                    EntryState::Completed(saved) => Admission::Completed(saved.clone()),
                    EntryState::InProgress => Admission::InProgress,
                    EntryState::Unknown => Admission::Unknown,
                }
            });
        }
        if state.entries.len() >= self.max_entries as usize {
            return Ok(Admission::Exhausted);
        }
        state.entries.insert(
            key_hash,
            Entry {
                params_hash: *fingerprint,
                state: EntryState::InProgress,
            },
        );
        Ok(Admission::New(key_hash))
    }

    pub fn complete(&self, key: &[u8; 32], saved: &Saved) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        let Some(entry) = state.entries.get_mut(key) else {
            bail!(Internal => "exec intent missing at completion");
        };
        ensure!(
            matches!(entry.state, EntryState::InProgress),
            Internal => "exec intent missing at completion"
        );
        entry.state = EntryState::Completed(saved.clone());
        Ok(())
    }

    pub fn unknown(&self, key: &[u8; 32]) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        if let Some(entry) = state.entries.get_mut(key)
            && matches!(entry.state, EntryState::InProgress)
        {
            entry.state = EntryState::Unknown;
        }
        Ok(())
    }
}
