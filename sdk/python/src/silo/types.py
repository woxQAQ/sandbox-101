from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Literal

PolicyMode = Literal["none", "proxy", "direct"]
OnExpireMode = Literal["kill", "pause"]
ProvisionSource = Literal["cold", "clone", "warm", "fork"]


@dataclass(frozen=True, slots=True)
class Shape:
    vcpus: int
    memory_mib: int
    disk_mib: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "vcpus": self.vcpus,
            "memory_mib": self.memory_mib,
            "disk_mib": self.disk_mib,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Shape:
        return cls(
            vcpus=int(data["vcpus"]),
            memory_mib=int(data["memory_mib"]),
            disk_mib=int(data["disk_mib"]),
        )


@dataclass(frozen=True, slots=True)
class Policy:
    mode: str = "proxy"
    allowed_hosts: tuple[str, ...] = ()
    allowed_cidrs: tuple[str, ...] = ()
    max_connections: int = 0

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"mode": self.mode}
        if self.allowed_hosts:
            out["allowed_hosts"] = list(self.allowed_hosts)
        if self.allowed_cidrs:
            out["allowed_cidrs"] = list(self.allowed_cidrs)
        if self.max_connections:
            out["max_connections"] = self.max_connections
        return out

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Policy:
        return cls(
            mode=str(data.get("mode", "")),
            allowed_hosts=tuple(data.get("allowed_hosts") or ()),
            allowed_cidrs=tuple(data.get("allowed_cidrs") or ()),
            max_connections=int(data.get("max_connections", 0)),
        )


@dataclass(frozen=True, slots=True)
class Tenant:
    id: str
    max_sandboxes: int
    max_storage_mib: int
    token: str = ""

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "id": self.id,
            "max_sandboxes": self.max_sandboxes,
            "max_storage_mib": self.max_storage_mib,
        }
        if self.token:
            out["token"] = self.token
        return out

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Tenant:
        return cls(
            id=str(data["id"]),
            token=str(data.get("token", "")),
            max_sandboxes=int(data["max_sandboxes"]),
            max_storage_mib=int(data["max_storage_mib"]),
        )


@dataclass(frozen=True, slots=True)
class Template:
    id: str
    tenant_id: str
    image: str
    shape: Shape
    created_at: str
    expires_at: str | None = None

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Template:
        return cls(
            id=str(data["id"]),
            tenant_id=str(data["tenant_id"]),
            image=str(data["image"]),
            shape=Shape.from_dict(data["shape"]),
            created_at=str(data["created_at"]),
            expires_at=data.get("expires_at"),
        )


@dataclass(frozen=True, slots=True)
class Checkpoint:
    id: str
    tenant_id: str
    sandbox_id: str
    image: str
    shape: Shape
    created_at: str
    expires_at: str | None = None

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Checkpoint:
        return cls(
            id=str(data["id"]),
            tenant_id=str(data["tenant_id"]),
            sandbox_id=str(data["sandbox_id"]),
            image=str(data["image"]),
            shape=Shape.from_dict(data["shape"]),
            created_at=str(data["created_at"]),
            expires_at=data.get("expires_at"),
        )


@dataclass(frozen=True, slots=True)
class Sandbox:
    id: str
    tenant_id: str
    state: str
    image: str
    shape: Shape
    deadline: str
    paused_until: str
    ttl_seconds: int
    on_expire: str
    auto_renew: bool
    policy: Policy
    config_revision: int
    creation_epoch: str
    created_at: str
    vm_id: str = ""
    instance: str = ""
    provision_source: str = ""
    metadata: dict[str, str] = field(default_factory=dict)
    fenced: bool = False
    quarantine_reason: str = ""
    last_error: str = ""

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Sandbox:
        return cls(
            id=str(data["id"]),
            tenant_id=str(data["tenant_id"]),
            state=str(data["state"]),
            vm_id=str(data.get("vm_id", "")),
            instance=str(data.get("instance", "")),
            image=str(data["image"]),
            provision_source=str(data.get("provision_source", "")),
            shape=Shape.from_dict(data["shape"]),
            deadline=str(data.get("deadline", "")),
            paused_until=str(data.get("paused_until", "")),
            ttl_seconds=int(data.get("ttl_seconds", 0)),
            on_expire=str(data.get("on_expire", "")),
            auto_renew=bool(data.get("auto_renew", False)),
            metadata=dict(data.get("metadata") or {}),
            policy=Policy.from_dict(data.get("policy") or {}),
            config_revision=int(data.get("config_revision", 0)),
            fenced=bool(data.get("fenced", False)),
            quarantine_reason=str(data.get("quarantine_reason", "")),
            creation_epoch=str(data.get("creation_epoch", "")),
            last_error=str(data.get("last_error", "")),
            created_at=str(data.get("created_at", "")),
        )


@dataclass(frozen=True, slots=True)
class SandboxDelivery:
    sandbox: Sandbox
    token: str = ""

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> SandboxDelivery:
        return cls(
            sandbox=Sandbox.from_dict(data["sandbox"]),
            token=str(data.get("token", "")),
        )


@dataclass(frozen=True, slots=True)
class ForkDelivery:
    sandboxes: tuple[Sandbox, ...]
    tokens: dict[str, str] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> ForkDelivery:
        return cls(
            sandboxes=tuple(Sandbox.from_dict(s) for s in data.get("sandboxes") or ()),
            tokens=dict(data.get("tokens") or {}),
        )


@dataclass(frozen=True, slots=True)
class CredentialInput:
    value: str
    hosts: tuple[str, ...]
    header: str
    placeholder: str = ""

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "value": self.value,
            "hosts": list(self.hosts),
            "header": self.header,
        }
        if self.placeholder:
            out["placeholder"] = self.placeholder
        return out


@dataclass(frozen=True, slots=True)
class CredentialsVersion:
    version: str

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> CredentialsVersion:
        return cls(version=str(data["version"]))


@dataclass(frozen=True, slots=True)
class PreviewLink:
    url: str

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> PreviewLink:
        return cls(url=str(data["url"]))


@dataclass(frozen=True, slots=True)
class CreateTemplateRequest:
    image: str
    shape: Shape
    warmup: str = ""
    ttl_seconds: int = 0

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"image": self.image, "shape": self.shape.to_dict()}
        if self.warmup:
            out["warmup"] = self.warmup
        if self.ttl_seconds:
            out["ttl_seconds"] = self.ttl_seconds
        return out


@dataclass(frozen=True, slots=True)
class ClaimSandboxRequest:
    image: str = ""
    shape: Shape | None = None
    template_id: str = ""
    ttl_seconds: int = 0
    on_expire: str = ""
    auto_renew: bool = False
    env: dict[str, str] | None = None
    metadata: dict[str, str] | None = None
    policy: Policy = field(default_factory=Policy)
    credentials_version: str = ""

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"policy": self.policy.to_dict()}
        if self.image:
            out["image"] = self.image
        if self.shape is not None:
            out["shape"] = self.shape.to_dict()
        if self.template_id:
            out["template_id"] = self.template_id
        if self.ttl_seconds:
            out["ttl_seconds"] = self.ttl_seconds
        if self.on_expire:
            out["on_expire"] = self.on_expire
        if self.auto_renew:
            out["auto_renew"] = True
        if self.env:
            out["env"] = dict(self.env)
        if self.metadata:
            out["metadata"] = dict(self.metadata)
        if self.credentials_version:
            out["credentials_version"] = self.credentials_version
        return out


@dataclass(frozen=True, slots=True)
class ClaimCheckpointRequest:
    shape: Shape | None = None
    ttl_seconds: int = 0
    on_expire: str = ""
    auto_renew: bool = False
    env: dict[str, str] | None = None
    metadata: dict[str, str] | None = None
    policy: Policy = field(default_factory=Policy)
    credentials_version: str = ""

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"policy": self.policy.to_dict()}
        if self.shape is not None:
            out["shape"] = self.shape.to_dict()
        if self.ttl_seconds:
            out["ttl_seconds"] = self.ttl_seconds
        if self.on_expire:
            out["on_expire"] = self.on_expire
        if self.auto_renew:
            out["auto_renew"] = True
        if self.env:
            out["env"] = dict(self.env)
        if self.metadata:
            out["metadata"] = dict(self.metadata)
        if self.credentials_version:
            out["credentials_version"] = self.credentials_version
        return out


@dataclass(frozen=True, slots=True)
class ConfigureSandboxRequest:
    policy: Policy = field(default_factory=Policy)
    env: dict[str, str] | None = None
    credentials_version: str = ""

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"policy": self.policy.to_dict()}
        if self.env:
            out["env"] = dict(self.env)
        if self.credentials_version:
            out["credentials_version"] = self.credentials_version
        return out


@dataclass(frozen=True, slots=True)
class ForkRequest:
    count: int = 1
    ttl_seconds: int = 0
    on_expire: str = ""
    auto_renew: bool = False
    env: dict[str, str] | None = None
    metadata: dict[str, str] | None = None
    policy: Policy | None = None
    credentials_version: str = ""

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {}
        if self.count:
            out["count"] = self.count
        if self.ttl_seconds:
            out["ttl_seconds"] = self.ttl_seconds
        if self.on_expire:
            out["on_expire"] = self.on_expire
        if self.auto_renew:
            out["auto_renew"] = True
        if self.env:
            out["env"] = dict(self.env)
        if self.metadata:
            out["metadata"] = dict(self.metadata)
        if self.policy is not None:
            out["policy"] = self.policy.to_dict()
        if self.credentials_version:
            out["credentials_version"] = self.credentials_version
        return out


@dataclass(frozen=True, slots=True)
class ExecChunk:
    stream: str
    data: bytes
    sequence: int = 0
    process_id: str = ""


@dataclass(frozen=True, slots=True)
class ExecResult:
    exit_code: int
    stdout: bytes
    stderr: bytes
    process_id: str = ""


@dataclass(frozen=True, slots=True)
class FileStat:
    path: str
    size: int
    mode: int
    uid: int
    gid: int
    mtime_seconds: int
    directory: bool
    symlink: bool

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> FileStat:
        return cls(
            path=str(data["path"]),
            size=int(data["size"]),
            mode=int(data["mode"]),
            uid=int(data["uid"]),
            gid=int(data["gid"]),
            mtime_seconds=int(data["mtime_seconds"]),
            directory=bool(data["directory"]),
            symlink=bool(data["symlink"]),
        )
