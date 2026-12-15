# Guest wire protocol v1

Go wire types and framing helpers live directly in `protocol/` (`package protocol`, import path `github.com/woxQAQ/silo/protocol`); the matching Rust codec lives in `guest/agent/src/wire.rs`. No Protobuf compiler or code generator is used. Both sides share golden wire-format tests verifying byte-for-byte framing parity.

## Transport and authorization

Management listeners use AF_VSOCK exclusively, reject peers other than host CID 2, and do not require a guest NIC. Host Cloud Hypervisor UDS clients issue `CONNECT <port>\n` and consume its `OK <host_local_port>\n` before speaking this protocol.

| Guest port | Caller | Allowed methods |
|---|---|---|
| 2046 | Silo host control (`internal/host/guest`), never exposed through tenant relay | `ping`, `reseed`, `clock_sync`, `activate`, `quiesce`, `prepare_template`, `freeze`, `thaw` |
| 2048 | Authenticated Silo tenant byte relay | Workload methods below; rejects all control methods (including `freeze`/`thaw`) with `unauthorized` |

CID 2 identifies the host, not individual host applications. Host permissions on the per-VM UDS are authoritative. Silo must relay tenant traffic only to 2048 and must not permit a user-selected vsock port. Workload commands run with UID/GID 1000 by default, cleared supplementary groups and `PR_SET_NO_NEW_PRIVS`; the production binary refuses workload UID or GID zero. Workload filesystem path resolution and mutations run with the workload's filesystem credentials. These restrictions protect privileged agent configuration inside the guest; the VM and host relay remain the tenant isolation boundary.

Every message is:

```
[u32 big-endian total length][u32 big-endian header length][UTF-8 JSON header][raw binary data]
```

Total length must be 6..8,388,608 inclusive (`4 + len(header) + len(data)`). `header` is a UTF-8 JSON object containing `{id, method?, params?, eof?, error?}` and `data` carries raw unencoded binary bytes directly after the header. A partial prefix/payload, invalid length or JSON, invalid identity or continuation, duplicate active request ID, or stalled input terminates the connection. EOF between messages closes the connection and cancels its foreground RPCs. Request/response bytes use the same Frame schema:

| Field | Meaning |
|---|---|
| `id` | Required nonempty request identifier, at most 128 UTF-8 bytes; echoed on every response. Unique among active RPCs; use a fresh identifier per call. |
| `method` | Initial request method, at most 128 bytes. Replies echo it. Continuation requests use an empty method. |
| `params` | JSON object (`map[string]any` in Go, `serde_json::Map` in Rust) containing arguments or result/event fields. |
| `data` | Raw file/process/terminal/entropy bytes appended after the JSON header, never base64. |
| `eof` | Request: no more input for this RPC. Response: terminal completion, except raw forwarding described below. |
| `error` | Empty on requests. A terminal response with a nonempty string is failure; no successful result is implied. |

Integers supplied in `params` must be nonnegative exact integers <=2^53-1. Large byte counts/offsets returned by filesystem operations are decimal **strings**. Exit codes are signed numbers, with signal exits reported as 128+signal.

Ordinary calls set request `eof=true`. Streaming input starts with `eof=false`, then sends `{id, method:"", data, eof}` chunks of at most 65,536 bytes until `eof=true`. Continuations cannot carry params. Initial data may occupy the full permitted frame. Request EOF does not close the shared transport. Responses interleave by ID, allowing 16 concurrent RPCs per connection and unlimited sequential calls. Except forwarding, the final response has `eof=true`, no data, and completion params; prior frames have `eof=false`. A failed mutation can have committed before response loss; do not automatically retry exec or non-idempotent mutations. IDs provide active-call correlation, not durable execution deduplication.

Limits: 64 workload connections and 16 control connections with separate admission budgets; 128 workload RPCs and 32 control RPCs globally; 8 queued response frames per connection and 8 input chunks per RPC; 30-second output-stall timeout; 60-second streaming-input idle timeout. Slow readers backpressure foreground output; a stalled or disconnected reader cancels its connection and kills foreground process groups. Control capacity is separate from tenant capacity. No arbitrary command output is logged by the agent itself.

### Structured failures

Every failed RPC terminal frame retains a nonempty `error` and carries `params.error_code`, on both portals and on raw-forward setup failures. Malformed transport/continuation frames can instead close the connection without a reply.

| `error_code` | Caller action |
|---|---|
| `invalid` | Correct the argument type, range, path, encoding or unsupported combination; do not retry unchanged |
| `not_found` | The target file, process or session is absent; check its identity |
| `conflict` | Resolve incompatible current state, such as an exited process or cross-filesystem rename |
| `resource_exhausted` | Reduce usage or transfer size before retrying admission |
| `quiesced` | Drain existing work or await host-authorized activation before retrying |
| `unauthorized` | Use the correct portal/authority |
| `internal` | Unclassified I/O, syscall or internal failure; inspect diagnostics rather than assuming no side effects |

`error` is a human diagnostic containing operation/target context and `file:line:column` locations, not a machine-parsing contract. Diagnostic context does not dump command text or environment values. The SDK returns a plain Go error and retains `error_code` in the returned params; there is no separate Go RPC error hierarchy.

The Go host control client returns ordinary Go errors and maps structured codes (`conflict`/`quiesced`, `resource_exhausted`, `not_found`, `invalid` on `exec`) onto `internal/errs` sentinels. Missing management resources never become tenant-resource 404s. Private guest diagnostics are excluded from host control errors.

## Control methods (2046)

### System lifecycle

| Method | Request | Terminal params |
|---|---|---|
| `ping` | `{}` | `{protocol:1, service:"sandbox-agent", portal:"control", features:["workload_freezer"], state:"running"|"freezing"|"frozen"|"thawing"|"failed", frozen:bool, op_id:string, freeze_gen:number}` |
| `reseed` | `{}`, `data`: 32..4096 bytes of fresh host entropy | `{entropy_bytes:number, reseed_ioctl:bool}` |
| `clock_sync` | `{unix_seconds:number, nanoseconds:number}`; nanos <1e9 | `{}` |
| `freeze` | `{op_id:string}` (`1..128` printable ASCII chars; fixed 5000ms timeout) | `{frozen:true, op_id:string, freeze_gen:number, populated:bool, state:"frozen"}` |
| `thaw` | `{op_id?:string, freeze_gen?:number, abort?:bool, reclaim?:bool}` | `{frozen:false, freeze_gen:number, state:"running"}` |

Reseed uses `RNDADDENTROPY` on `/dev/urandom` and `RNDRESEEDCRNG`. Only ENOTTY from the latter is treated as an older kernel without that ioctl and explicitly returns `reseed_ioctl:false`; other errors fail. It never changes machine-id or user-space RNG state. Clock sync calls `clock_settime(CLOCK_REALTIME)`; the host samples its wall clock after vsock connection establishment right before sending the frame. Missing device access/capabilities fail; these methods never shell out and never synthesize success.

`freeze` acquires an exclusive `SpawnBarrier` write lock to drain in-flight workload spawns, writes `1` to `<unit_cgroup>/workload/cgroup.freeze`, and awaits kernel `frozen 1` confirmation via `inotify` plus readback within 5s. It rejects empty or invalid `op_id` values (`invalid`) and retired or foreign-owned `op_id` values (`conflict`), is idempotent for the currently active `op_id`, and rolls back + retires `op_id` on timeout. `thaw` supports three explicit modes: normal matched release (`op_id` + `freeze_gen`, idempotent on retry of the most recently thawed pair and `conflict` on stale generations), abort release (`abort:true, op_id`, retiring `op_id` even if already running so a delayed `freeze` cannot re-freeze the sandbox), and reclaim release (`reclaim:true, freeze_gen`, releasing inherited snapshot or restart-recovered freezes whose current generation matches `freeze_gen`). `thaw` never modifies `manual_quiesced`.

### Sandbox administration

`activate` params: `{sandbox_id:string, hostname?:string, reset_identity?:bool, env?:object<string,string>, network:"none"|"proxy"|"direct", ca_pem?:string, keep_frozen?:bool}`. Returns `{sandbox_id, network, identity_reset, state:"running"|"frozen"|"failed", frozen:bool, op_id:string, freeze_gen:number}`. When the workload latch is not `running` (`frozen` or `failed`), `keep_frozen=false` (the default) is rejected with `conflict` so release must go through explicit `thaw`. With `keep_frozen=true`, `activate` accepts `"running"`, `"frozen"`, or `"failed"`, applying identity, env, CA, and proxy bridge state without thawing; if the latch is `frozen` or `failed` it clears `manual_quiesced` so the subsequent `thaw(reclaim=true)` immediately opens workload admission, whereas if `running` (cold boot two-phase activation) it holds `manual_quiesced=true` until a follow-up `activate(keep_frozen=false)`.

Each activation atomically replaces `/run/sandbox.env` with a JSON string-to-string environment object, mode 0600, synced before same-directory rename and directory sync. Omitted/empty env clears previous claim variables. The file is JSON rather than shell syntax; quotes/newlines are represented without shell evaluation. Only guest-visible variables or harmless placeholders belong here; host-only credentials must never be sent. Child processes load it at creation, then apply request env overrides.

`reset_identity=true` is for forks/new identities: requires a nonempty hostname <=63 characters containing only ASCII letters/digits/dots/hyphens, calls `sethostname`, and atomically writes random `/etc/machine-id` and `/etc/hostname`. `reset_identity=false` preserves both, even if a hostname argument is supplied, for restore/auto-resume. Existing process identity caches are not rewritten. Activation side effects across separate files/syscalls are not transactional: on failure egress stays `none`, readiness is not granted, and the host must retry or dispose of the VM.

A nonempty `ca_pem` (<=128 KiB, certificate PEM envelope) replaces `/run/sandbox-ca.pem`, mode 0644. Omission/empty string removes the previous certificate. In proxy mode children receive `SSL_CERT_FILE`, `REQUESTS_CA_BUNDLE`, `CURL_CA_BUNDLE`, and `NODE_EXTRA_CA_CERTS` pointing there. This does not edit a distribution's global trust store; applications must honor these settings. PEM content is supplied by trusted host administration; only its envelope is checked here.

`network=proxy` enables the guest's localhost byte bridges `127.0.0.1:3128 -> host CID2:2049` and `127.0.0.1:1080 -> host CID2:2050`. HTTP/CONNECT/SOCKS are parsed and authorized **on the host**. The guest bridge is transparent, capped at 64 tunnels, and closes old tunnels on any activation/policy generation change. Child env receives upper/lowercase HTTP(S) proxy variables, ALL_PROXY/all_proxy `socks5h://127.0.0.1:1080`, and NO_PROXY for localhost. None/direct modes reject these bridge connections. Direct mode only records intent; host engine controls the NIC/firewall. Existing application environments and network sessions require application cooperation after policy changes; host egress authorization is always authoritative.

`quiesce` params `{}` gates new workload requests and returns `{quiescent:bool, in_flight:number, running_processes:number, sessions:number}`. It reports true only with no other workload RPCs/raw forwards, no running managed processes, and no persistent sessions. Existing work is not killed. Call again after draining; `activate` opens admission again.

`prepare_template` params `{}` gates admission, requires no active workload RPCs/raw forwards or persistent sessions, freezes the workload cgroup (`op_id: "template-prepare"`), performs a bounded nonblocking pipe drain (up to 64 KiB per open stdout/stderr FD) on living detached processes before clearing retained agent logs, disables proxy egress, clears sandbox ID, environment, CA, machine-id, and exited records, then `syncfs`s root. Returns `{quiescent:true, prepared:true, frozen:true, op_id:"template-prepare", freeze_gen:number}`. Running detached application processes remain frozen in `workload/` for warm templates. Their memory/env, application logs, shell histories and external registration state cannot be generically scrubbed by this method; the template builder must start from a clean build instance and explicitly clean application-specific material. Failure keeps admission gated. Activated template clones apply configuration under `keep_frozen=true` and reopen admission on `thaw(reclaim=true)`.

## Workload methods (2048)

`info {}` returns `{protocol:1, portal:"workload", sandbox_id, network, active:bool, processes:number, in_flight:number, quiesced:bool, frozen:bool, state:"running"|"freezing"|"frozen"|"thawing"|"failed"}`. `in_flight` excludes the info call itself and includes raw forwards. `quiesced` is `true` for manual quiesce or any non-`frozen`, non-`running` freezer state (`freezing`/`thawing`/`failed`). This handshake is permitted while quiesced or frozen; it is not an application health check. Host readiness checks require `active=true && !quiesced && !frozen && state=="running"`.

### Processes and terminals

`exec {command:string, argv?:array<string>, cwd?:string, env?:object, detach?:bool, session_id?:string}`. Without argv, command executes through `/bin/sh -c`; with argv (including `[]`) command is the executable and argv contains its arguments, excluding argv[0]. Empty command is invalid. Default PATH is standard image paths; HOME is `/home/sandbox`; cwd defaults to the agent's working directory. Set cwd explicitly for application workspaces. Request data/continuations feed stdin; EOF closes stdin.

Foreground response starts with `{started:true, process_id:string, pid:number}`, then raw output chunks with params `{stream:"stdout"|"stderr", sequence:number, process_id}`, then final `{exit_code:number, process_id}`. Each output stream preserves its own byte order; stdout/stderr interleaving follows scheduling. Linux pidfd readiness observes exit before reaping, allowing safe process-group cleanup while the leader PID remains reserved. Shell descendants in the same process group are killed when the command finishes or disconnects. A process that deliberately escapes its process group is outside this cleanup guarantee; VM/systemd lifecycle remains the final cleanup boundary.

`detach=true` closes stdin and immediately returns `{process_id, pid, detached:true}`. Detached jobs survive client disconnects. Each managed process has a 1 MiB ring of stdout/stderr chunks, at most 256 records total; exited records expire after five minutes (30-second sweep). There is no durable process/result journal or restart recovery beyond VM snapshots.

| Method | Params | Result |
|---|---|---|
| `proc_ps` | `{}` | `{processes:[{process_id,pid,exit_code:number|null,pty:bool}]}` for managed jobs, not every OS process |
| `proc_kill` | `{process_id, signal?:number}`; default SIGTERM, 1..64 | `{}`; signals managed process group, rejects exited jobs |
| `cancel` | `{process_id}` | `{}`; SIGKILL to managed process group |
| `proc_logs` | `{process_id}` | Initial `{first_sequence,last_sequence,truncated}`, output chunks `{stream,sequence}`, terminal `{exit_code:number|null,process_id}` |
| `proc_attach` | `{process_id}` | Same replay followed by live output and final exit code; a slow subscriber exceeding 32 queued log chunks receives an explicit overflow error, then can replay proc_logs |
| `pty_open` | Same as exec, plus `rows?:number, cols?:number`; cannot detach | A real controlling PTY with merged stdout/stderr in `stream:"stdout"`, registered process ID and final exit code |
| `pty_resize` | `{process_id,rows?:number,cols?:number}` | `{}`, native TIOCSWINSZ; defaults 24x80, each dimension 1..4096 |

PTY input uses the same continuation frames. Input EOF writes terminal VEOF (Ctrl-D), which follows terminal line-discipline semantics; it is not a socket shutdown. Signals use proc_kill. PTY/process attachment is output observation; stdin remains on the original RPC.

### Persistent shell sessions

`session_create {cwd?,env?}` starts one real `/bin/sh`, returns `{session_id,pid}`. `session_list {}` returns `{sessions:[string]}`. `session_rm {session_id}` kills and reaps the shell; it waits for a current command, which has a five-minute bound. Sessions have a 64-entry cap and expire after 30 idle minutes (30-second sweep).

`exec {session_id,command,cwd?,env?}` serializes commands into that existing shell, preserving shell variables, functions and cwd. It streams stdout/stderr and returns `{exit_code,process_id:"session:<session_id>",session_id}`. It does not accept argv, detach, or stdin data. Completion travels over reserved shell fd 3, independently of command stdout/stderr. Commands that close/repurpose fd 3, replace/exit the shell, or corrupt its parser can terminate the session; disconnect/error/timeout kills the shell group and removes the session. Claim env is refreshed on each command; session_create env supplies persistent defaults, and per-exec env overrides apply for that command. Managed exports omitted by a later command are unset. Shell-assigned variables outside those managed keys persist. Output from background jobs may appear in later commands; use detached exec for independent tracked jobs. Continuous output after completion is capped by the five-minute command timeout.

### Files

Paths must be absolute and contain no `..` parent traversal. Workload filesystem permissions apply, including symlink traversal permissions. `fs_stat` reports symlink metadata without following the final symlink. `fs_write` overwrites the final directory entry by rename rather than following a final symlink. No operation grants root filesystem authority to a tenant. Completion after rename may still fail on directory fsync; a lost/error response is not evidence that nothing changed.

| Method | Request params/data | Events / terminal params |
|---|---|---|
| `fs_read` | `{path,offset?:number,length?:number}` | 64 KiB data chunks `{offset:decimal_string}`, final `{bytes:decimal_string}` |
| `fs_write` | `{path,mode?:number}`, input data stream, <=1 GiB total; default mode 0600 | Same-directory temp file, full EOF then fsync+rename+directory fsync; final `{bytes:decimal_string}`; interrupted uploads discard staging |
| `fs_stat` | `{path}` | `{path,size:decimal_string,mode,uid,gid,mtime_seconds,directory,symlink}` |
| `fs_list` | `{path}` | `{entries:[stat_result]}`; max 10,000 entries / 4 MiB JSON-shaped metadata |
| `fs_mkdir` | `{path}` | Recursive mkdir, `{}` |
| `fs_rm` | `{path,recursive?:bool}` | Remove directory (`recursive` defaults to `true`; `false` requires empty directory) or unlink other entries, `{}` |
| `fs_rename` | `{path,destination:absolute_string}` | Native rename and both parent directory syncs, `{}`; cross-filesystem failure propagates |

### Raw port forwarding

`port_forward {port:number}` requires a **fresh exclusive workload connection**, valid loopback port 1..65535, and empty request data. The agent connects to `127.0.0.1:<port>`, replies with one Frame `{id,method:"port_forward",params:{ready:true},eof:false}`, then switches the whole connection to **raw bytes** in both directions. No additional frames, including final frames, occur after ready. Client and server TCP/vsock FINs independently half-close each direction; the reverse direction remains open until its own EOF. Setup failure is a normal terminal error Frame followed by connection close. Request `eof` has no raw-stream half-close meaning; use the transport's write shutdown after ready. Regular multiplexed connections reject a subsequent port_forward request. This works in none/proxy/direct network modes and does not depend on NIC access.

## Verification

`cargo test --locked --workspace` exercises framing bounds/golden bytes, UnixStream multiplexing/portal rejection, env replacement, output streaming, disconnection cleanup, bounded detached logs, real shell state, actual PTYs/resize, atomic file rollback, FIFO nonblocking rejection, raw half-close forwarding, and `sandbox-init` serial-role discovery. `go test ./protocol/...` checks Go framing, short writers, invalid/truncated sizes, and the same Rust/Go golden bytes.

Real AF_VSOCK peer-CID enforcement, privileged entropy/clock/hostname changes, complete initramfs mounting/switch_root, actual EROFS multi-device mapping, systemd boot and snapshot/resume require a Linux VM test environment. See `guest/README.md` for boot/image/build requirements and concrete limitations.
