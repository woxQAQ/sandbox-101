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
import { Endpoint, listQuery, segment } from "./http.ts";

const images = "/v1/admin/images";

export interface AdminClientOptions {
  socketPath: string;
  timeoutMs?: number;
}

/**
 * Local Unix domain socket administration client authenticated via kernel
 * SO_PEERCRED for node status, draining, and public Image catalog operations.
 */
export class AdminClient {
  readonly #api: Endpoint;

  constructor(options: AdminClientOptions) {
    this.#api = new Endpoint({ socketPath: options.socketPath, timeoutMs: options.timeoutMs });
  }

  async getNodeStatus(opts?: CallOptions): Promise<NodeStatus> {
    return this.#api.call("GET", "/v1/admin/status", opts);
  }

  async setDraining(req: SetDrainingRequest, opts?: CallOptions): Promise<NodeStatus> {
    return this.#api.call("POST", "/v1/admin/drain", opts, req);
  }

  /** Import a local OCI layout/archive (.tar/.tar.gz/.tar.zst) or pull/refresh a remote OCI reference. */
  async importImage(req: ImportImageRequest, opts?: CallOptions): Promise<Image> {
    return this.#api.call("POST", images, opts, req);
  }

  async getImage(digest: string, opts?: CallOptions): Promise<Image> {
    return this.#api.call("GET", images + "/" + segment(digest), opts);
  }

  async listImages(req?: ListImagesRequest, opts?: CallOptions): Promise<ListImagesResponse> {
    return this.#api.call("GET", images + listQuery(req), opts);
  }

  async deleteImage(req: DeleteImageRequest, opts?: CallOptions): Promise<void> {
    return this.#api.call("DELETE", images + "/" + segment(req.digest), opts);
  }
}
