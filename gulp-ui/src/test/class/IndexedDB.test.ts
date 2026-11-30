import { GulpIndexedDB } from "@/class/IndexedDB";

/** Flushes IndexedDB wrapper continuations after a simulated browser event. */
async function flushStorage(): Promise<void> {
	for (let index = 0;index < 10;index += 1) await Promise.resolve();
}

describe("IndexedDB field cache operations", () => {
	const original = window.indexedDB;
	let transaction: IDBTransaction;
	let requests: IDBRequest[];
	let closed: number;
	beforeEach(() => {
		requests = []; closed = 0;
		transaction = new EventTarget() as unknown as IDBTransaction;
		Object.assign(transaction, {
			objectStore: () => ({
				/** Creates controllable browser requests for reads and writes. */
				get: () => { const request = {} as IDBRequest; requests.push(request); return request; },
				put: () => { const request = {} as IDBRequest; requests.push(request); return request; },
				delete: () => { const request = {} as IDBRequest; requests.push(request); return request; },
			})
		});
		const database = {
			objectStoreNames: { contains: () => true },
			transaction: () => transaction,
			close: () => { closed += 1; },
		};
		Object.defineProperty(window, "indexedDB", {
			configurable: true, value: {
				/** Simulates an asynchronously opened database without replacing wrapper logic. */
				open: () => {
					const request = {} as IDBOpenDBRequest;
					void Promise.resolve().then(() => request.onsuccess?.({ target: { result: database } } as unknown as Event));
					return request;
				},
			}
		});
	});
	afterEach(() => { Object.defineProperty(window, "indexedDB", { configurable: true, value: original }); });

	it("reads multiple entries in order and closes after transaction completion", async () => {
		const result = new GulpIndexedDB("fields", "fields").GetConfigurations(["first", "missing"]);
		await flushStorage();
		Object.assign(requests[0], { result: { fields: { "event.code": "keyword" } } });
		Object.assign(requests[1], { result: undefined });
		requests.forEach((request) => request.onsuccess?.call(request, new Event("success")));
		transaction.oncomplete?.call(transaction, new Event("complete"));
		transaction.dispatchEvent(new Event("complete"));
		expect(await result).toEqual([{ fields: { "event.code": "keyword" } }, undefined]);
		expect(closed).toBe(1);
	});

	it("rejects unavailable storage instead of leaving a cache read pending", async () => {
		Object.defineProperty(window, "indexedDB", { configurable: true, get: () => { throw new Error("Storage denied"); } });
		await expect(new GulpIndexedDB("fields", "fields").GetConfigurations(["source"]))
			.rejects.toThrow("Storage denied");
	});

	it("rejects an aborted write so fetched fields can still reach the caller", async () => {
		const result = new GulpIndexedDB("fields", "fields").UpdateConfiguration({ fields: {} }, "source");
		const rejected = expect(result).rejects.toThrow("IndexedDB write aborted");
		await flushStorage();
		transaction.onabort?.call(transaction, new Event("abort"));
		transaction.dispatchEvent(new Event("abort"));
		await rejected;
		expect(closed).toBe(1);
	});
});
