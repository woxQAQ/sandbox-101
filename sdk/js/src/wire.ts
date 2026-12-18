export const PROTOCOL_VERSION = 1;
export const MAX_FRAME_BYTES = 8 * 1024 * 1024;
export const MAX_CHUNK_BYTES = 64 * 1024;
export const MIN_FRAME_TOTAL_BYTES = 6;
export const MIN_HEADER_BYTES = 2;
export const MAX_REQUEST_ID_LEN = 128;
export const MAX_METHOD_LEN = 128;

export const WorkloadMethod = {
  Info: "info",
  Exec: "exec",
  PTYOpen: "pty_open",
  PTYResize: "pty_resize",
  ProcPS: "proc_ps",
  ProcKill: "proc_kill",
  ProcLogs: "proc_logs",
  ProcAttach: "proc_attach",
  SessionCreate: "session_create",
  SessionList: "session_list",
  SessionRemove: "session_rm",
  FSRead: "fs_read",
  FSWrite: "fs_write",
  FSStat: "fs_stat",
  FSList: "fs_list",
  FSMkdir: "fs_mkdir",
  FSRm: "fs_rm",
  FSRename: "fs_rename",
  Cancel: "cancel",
  PortForward: "port_forward",
} as const;

export type WorkloadMethod = (typeof WorkloadMethod)[keyof typeof WorkloadMethod];

export interface Frame {
  id?: string;
  method?: string;
  params?: Record<string, unknown>;
  eof?: boolean;
  error?: string;
  data?: Uint8Array;
}

/**
 * Encodes a Frame into Silo's canonical wire format:
 * [4B BE total][4B BE header_len][JSON header][raw data].
 */
export function encodeFrame(frame: Frame): Uint8Array {
  throw new Error("unimplemented");
}

/**
 * Decodes a single wire-framed message from bytes, validating length bounds
 * before allocating payload buffers.
 */
export function decodeFrameBytes(bytes: Uint8Array): Frame {
  throw new Error("unimplemented");
}

/**
 * Incremental streaming decoder for back-to-back binary frames.
 */
export class FrameDecoder {
  push(chunk: Uint8Array): Frame[] {
    throw new Error("unimplemented");
  }

  reset(): void {
    throw new Error("unimplemented");
  }
}
