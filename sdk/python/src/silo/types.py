from __future__ import annotations

from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any


class ImageState(StrEnum):
    IMPORTING = "importing"
    READY = "ready"
    DELETING = "deleting"


class SnapshotState(StrEnum):
    CAPTURING = "capturing"
    READY = "ready"
    DELETING = "deleting"


class SandboxState(StrEnum):
    CREATING = "creating"
    RUNNING = "running"
    PAUSED = "paused"
    FAILED = "failed"
    DESTROYED = "destroyed"


class ExpireAction(StrEnum):
    PAUSE = "pause"
    DESTROY = "destroy"


class SandboxSourceKind(StrEnum):
    IMAGE = "image"
    SNAPSHOT = "snapshot"


class SecretInjectionKind(StrEnum):
    HEADER = "header"
    PLACEHOLDER = "placeholder"


class Action(StrEnum):
    SANDBOX_CREATE = "sandbox:create"
    SANDBOX_READ = "sandbox:read"
    SANDBOX_FORK = "sandbox:fork"
    SANDBOX_RENEW = "sandbox:renew"
    SANDBOX_SET_EGRESS = "sandbox:set_egress"
    SANDBOX_CAPTURE = "sandbox:capture"
    SANDBOX_PAUSE = "sandbox:pause"
    SANDBOX_RESUME = "sandbox:resume"
    SANDBOX_DESTROY = "sandbox:destroy"
    SNAPSHOT_READ = "snapshot:read"
    SNAPSHOT_DELETE = "snapshot:delete"
    SESSION_OPEN = "session:open"
    PORT_OPEN = "port:open"


@dataclass(frozen=True, slots=True)
class SandboxSource:
    """Immutable image or snapshot source.

    For ``SandboxSourceKind.IMAGE``, creation requests accept either a bare
    single-platform ``sha256:...`` digest or a remote OCI reference
    (``[host[:port]/]repo[:tag][@sha256:...]``); persisted sandboxes always
    normalize ``id`` to the resolved single-platform digest.
    """

    kind: SandboxSourceKind
    id: str


@dataclass(frozen=True, slots=True)
class Shape:
    vcpus: int
    memory_mib: int
    disk_mib: int


@dataclass(frozen=True, slots=True)
class GuestConfig:
    env: dict[str, str] = field(default_factory=dict)
    workdir: str = ""
    user: str = ""


@dataclass(frozen=True, slots=True)
class LifecyclePolicy:
    on_expire: ExpireAction
    auto_renew: bool = False
    wake_on_access: bool = False


@dataclass(frozen=True, slots=True)
class Capacity:
    vcpus: int
    memory_mib: int
    disk_bytes: int


@dataclass(frozen=True, slots=True)
class SecretRule:
    host: str
    kind: SecretInjectionKind
    value: str
    header: str = ""
    placeholder: str = ""


@dataclass(frozen=True, slots=True)
class SecretBundle:
    rules: list[SecretRule]


@dataclass(frozen=True, slots=True)
class EgressSpec:
    allowed_hosts: list[str] = field(default_factory=list)
    sealed_blob: bytes | None = None


@dataclass(frozen=True, slots=True)
class EgressPublicKey:
    key_id: str
    key: bytes


@dataclass(frozen=True, slots=True)
class Capability:
    """Offline-verifiable Ed25519 Capability scoped to a single namespace.

    Intentionally omits Sandbox.revision so credentials remain valid across
    Renew, SetEgress, and Pause/Resume cycles.
    """

    kid: str
    ns: str
    exp: str
    act: list[Action]
    sid: str = ""
    ports: list[int] = field(default_factory=list)
    wake: bool = False
    renew: bool = False


@dataclass(frozen=True, slots=True)
class Image:
    digest: str
    state: ImageState
    arch: str
    default_guest: GuestConfig
    size_bytes: int
    created_at: str


@dataclass(frozen=True, slots=True)
class Snapshot:
    id: str
    namespace: str
    state: SnapshotState
    image_digest: str
    shape: Shape
    compat_fingerprint: str
    size_bytes: int
    created_at: str
    source_sandbox_id: str = ""


@dataclass(frozen=True, slots=True)
class Sandbox:
    id: str
    namespace: str
    state: SandboxState
    revision: int
    source: SandboxSource
    shape: Shape
    guest: GuestConfig
    lifecycle: LifecyclePolicy
    allowed_hosts: list[str]
    expires_at: str
    created_at: str
    updated_at: str
    labels: dict[str, str] = field(default_factory=dict)
    failure_reason: str = ""


@dataclass(frozen=True, slots=True)
class NodeStatus:
    healthy: bool
    draining: bool
    arch: str
    compat_fingerprint: str
    egress_public_key: EgressPublicKey
    total_capacity: Capacity
    available_capacity: Capacity
    stuck_releasing_count: int = 0


@dataclass(frozen=True, slots=True)
class CreateSandboxRequest:
    source: SandboxSource
    shape: Shape
    lifecycle: LifecyclePolicy
    ttl_seconds: int
    labels: dict[str, str] = field(default_factory=dict)
    guest: GuestConfig | None = None
    egress: EgressSpec | None = None


@dataclass(frozen=True, slots=True)
class ForkSandboxRequest:
    parent_sandbox_id: str
    ttl_seconds: int
    labels: dict[str, str] = field(default_factory=dict)
    guest: GuestConfig | None = None
    lifecycle: LifecyclePolicy | None = None
    egress: EgressSpec | None = None


@dataclass(frozen=True, slots=True)
class RenewSandboxRequest:
    sandbox_id: str
    ttl_seconds: int
    expected_revision: int = 0


@dataclass(frozen=True, slots=True)
class SetEgressRequest:
    sandbox_id: str
    egress: EgressSpec
    expected_revision: int = 0


@dataclass(frozen=True, slots=True)
class CaptureSnapshotRequest:
    sandbox_id: str


@dataclass(frozen=True, slots=True)
class PauseSandboxRequest:
    sandbox_id: str
    expected_revision: int = 0


@dataclass(frozen=True, slots=True)
class ResumeSandboxRequest:
    sandbox_id: str
    expected_revision: int = 0


@dataclass(frozen=True, slots=True)
class DestroySandboxRequest:
    sandbox_id: str
    expected_revision: int = 0


@dataclass(frozen=True, slots=True)
class ListSandboxesRequest:
    labels: dict[str, str] = field(default_factory=dict)
    states: list[SandboxState] = field(default_factory=list)
    limit: int = 0
    cursor: str = ""


@dataclass(frozen=True, slots=True)
class ListSandboxesResponse:
    sandboxes: list[Sandbox]
    next_cursor: str = ""


@dataclass(frozen=True, slots=True)
class ListSnapshotsRequest:
    source_sandbox_id: str = ""
    states: list[SnapshotState] = field(default_factory=list)
    limit: int = 0
    cursor: str = ""


@dataclass(frozen=True, slots=True)
class ListSnapshotsResponse:
    snapshots: list[Snapshot]
    next_cursor: str = ""


@dataclass(frozen=True, slots=True)
class DeleteSnapshotRequest:
    snapshot_id: str


@dataclass(frozen=True, slots=True)
class ImportImageRequest:
    """Request to import a local OCI layout/archive (``.tar``/``.tar.gz``/``.tar.zst``)
    or pull/refresh a remote OCI reference over the local admin UDS.
    """

    reference: str
    digest: str = ""


@dataclass(frozen=True, slots=True)
class ListImagesRequest:
    states: list[ImageState] = field(default_factory=list)
    limit: int = 0
    cursor: str = ""


@dataclass(frozen=True, slots=True)
class ListImagesResponse:
    images: list[Image]
    next_cursor: str = ""


@dataclass(frozen=True, slots=True)
class DeleteImageRequest:
    digest: str


@dataclass(frozen=True, slots=True)
class SetDrainingRequest:
    draining: bool


@dataclass(frozen=True, slots=True)
class CallOptions:
    idempotency_key: str = ""
    request_id: str = ""
    timeout: float | None = None


@dataclass(frozen=True, slots=True)
class WorkloadInfoResponse:
    protocol: int
    portal: str
    sandbox_id: str
    active: bool
    processes: int
    in_flight: int
    quiesced: bool


@dataclass(frozen=True, slots=True)
class ExecRequest:
    command: str
    argv: list[str] = field(default_factory=list)
    env: dict[str, str] = field(default_factory=dict)
    cwd: str = ""
    user: str = ""
    session_id: str = ""
    detach: bool = False
    timeout_ms: int = 0


@dataclass(frozen=True, slots=True)
class ExecResult:
    process_id: str
    exit_code: int
    stdout: bytes
    stderr: bytes
    timed_out: bool = False


@dataclass(frozen=True, slots=True)
class PTYOpenRequest:
    command: str
    argv: list[str] = field(default_factory=list)
    env: dict[str, str] = field(default_factory=dict)
    cwd: str = ""
    user: str = ""
    cols: int = 0
    rows: int = 0


@dataclass(frozen=True, slots=True)
class PTYResizeRequest:
    process_id: str
    cols: int
    rows: int


@dataclass(frozen=True, slots=True)
class ProcKillRequest:
    process_id: str
    signal: int = 0


@dataclass(frozen=True, slots=True)
class ProcLogsRequest:
    process_id: str


@dataclass(frozen=True, slots=True)
class ProcAttachRequest:
    process_id: str


@dataclass(frozen=True, slots=True)
class SessionCreateRequest:
    env: dict[str, str] = field(default_factory=dict)
    cwd: str = ""
    user: str = ""


@dataclass(frozen=True, slots=True)
class SessionRemoveRequest:
    session_id: str


@dataclass(frozen=True, slots=True)
class FSReadRequest:
    path: str
    offset: int = 0
    length: int = 0


@dataclass(frozen=True, slots=True)
class FSWriteRequest:
    path: str
    mode: int = 0


@dataclass(frozen=True, slots=True)
class FSPathRequest:
    path: str


@dataclass(frozen=True, slots=True)
class FSRmRequest:
    path: str
    recursive: bool = False


@dataclass(frozen=True, slots=True)
class FSRenameRequest:
    path: str
    destination: str


@dataclass(frozen=True, slots=True)
class CancelRequest:
    process_id: str


@dataclass(frozen=True, slots=True)
class FileEntry:
    name: str
    path: str
    is_dir: bool
    size: int
    mode: int
    mod_time: str


JSONObject = dict[str, Any]
