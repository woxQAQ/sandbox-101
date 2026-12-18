import type {
  CallOptions,
  DeleteImageRequest,
  Image,
  ImportImageRequest,
  ListImagesRequest,
  ListImagesResponse,
  NodeStatus,
  SetDrainingRequest,
} from "./types.ts";

export interface AdminClientOptions {
  socketPath: string;
  timeoutMs?: number;
}

/**
 * Local Unix domain socket administration client authenticated via kernel
 * SO_PEERCRED for node status, draining, and public Image catalog operations.
 */
export class AdminClient {
  constructor(options: AdminClientOptions) {
    throw new Error("unimplemented");
  }

  getNodeStatus(opts?: CallOptions): Promise<NodeStatus> {
    throw new Error("unimplemented");
  }

  setDraining(req: SetDrainingRequest, opts?: CallOptions): Promise<NodeStatus> {
    throw new Error("unimplemented");
  }

  importImage(req: ImportImageRequest, opts?: CallOptions): Promise<Image> {
    throw new Error("unimplemented");
  }

  getImage(digest: string, opts?: CallOptions): Promise<Image> {
    throw new Error("unimplemented");
  }

  listImages(req?: ListImagesRequest, opts?: CallOptions): Promise<ListImagesResponse> {
    throw new Error("unimplemented");
  }

  deleteImage(req: DeleteImageRequest, opts?: CallOptions): Promise<void> {
    throw new Error("unimplemented");
  }
}
