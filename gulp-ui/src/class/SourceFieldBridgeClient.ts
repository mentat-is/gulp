import type { Filter } from "@/entities/Filter";
import type { Source } from "@/entities/Source";
import { getSourceFieldRequestKey } from "@/class/SourceFieldCache";
import { WindowBridge } from "@/lib/WindowBridge";

/** Correlates private bridge requests without retaining completed field maps. */
export class SourceFieldBridgeClient {
	private readonly requests = new Map<string, {
		resolve: (fields: Filter.Options) => void;
		reject: (reason: Error) => void;
		cleanup: () => void;
	}>();

	/** Binds the client to one detached private channel. */
	constructor(private readonly bridge: WindowBridge.Bridge) { }

	/** Requests one missing source revision, forwarding caller cancellation. */
	getFields = (source: Source.Type, signal?: AbortSignal): Promise<Filter.Options> => {
		if (signal?.aborted) return Promise.reject(new DOMException("Aborted", "AbortError"));
		const requestId = WindowBridge.generateId();
		return new Promise((resolve, reject) => {
			/** Removes a caller's request and cancels only its main-side subscription. */
			const abort = (): void => {
				this.bridge.send(WindowBridge.MessageType.SOURCE_FIELDS_CANCEL, { requestId });
				this.requests.delete(requestId);
				signal?.removeEventListener("abort", abort);
				reject(new DOMException("Aborted", "AbortError"));
			};
			this.requests.set(requestId, {
				resolve, reject,
				cleanup: () => signal?.removeEventListener("abort", abort),
			});
			signal?.addEventListener("abort", abort, { once: true });
			this.bridge.send(WindowBridge.MessageType.SOURCE_FIELDS_REQUEST, {
				requestId, operationId: source.operation_id, contextId: source.context_id,
				sourceId: source.id,
				revision: getSourceFieldRequestKey("", source),
			});
		});
	};

	/** Resolves exactly the caller identified by a main-side result. */
	accept(payload: WindowBridge.SourceFieldsResultPayload): void {
		const request = this.requests.get(payload.requestId);
		if (!request) return;
		this.requests.delete(payload.requestId);
		request.cleanup();
		if (payload.status === "error") request.reject(new Error("Source field request failed"));
		else request.resolve(payload.status === "ready" ? payload.fields : {});
	}

	/** Releases pending callers when the coordinator disconnects or changes context. */
	cancel(): void {
		this.requests.forEach((request, requestId) => {
			this.bridge.send(WindowBridge.MessageType.SOURCE_FIELDS_CANCEL, { requestId });
			request.cleanup();
			request.reject(new DOMException("Aborted", "AbortError"));
		});
		this.requests.clear();
	}
}
