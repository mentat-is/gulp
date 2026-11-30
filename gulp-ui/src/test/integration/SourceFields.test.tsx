import { act, createContext, useContext as mockUseContext } from "react";
import { createRoot, type Root } from "react-dom/client";
import type { Info } from "@/class/Info";
import type { Filter } from "@/entities/Filter";
import type { Source } from "@/entities/Source";
import { SourceFieldCache, SourceFieldResolver, SOURCE_FIELDS_INVALIDATED_EVENT, type SourceFieldCacheStorage, type SourceFieldCacheEntry } from "@/class/SourceFieldCache";
import { useSourceFields } from "@/hooks/useSourceFields";

(globalThis as typeof globalThis & { IS_REACT_ACT_ENVIRONMENT: boolean; }).IS_REACT_ACT_ENVIRONMENT = true;
type FieldInfo = Pick<Info, "source_fields" | "source_fields_cached">;
const mockFieldContext = createContext<FieldInfo | null>(null);
jest.mock("@/context/Application.context", () => ({
	Application: { use: () => ({ Info: mockUseContext(mockFieldContext) }) },
}));
jest.mock("@/entities/addon/Internal", () => ({ Internal: { Settings: { server: "server" } } }));

/** Mimics the shared persistent store used by separately mounted consumers. */
class FieldStorage implements SourceFieldCacheStorage {
	readonly entries = new Map<string, unknown>();
	/** Reads an ordered cache batch. */
	async GetConfigurations(keys: string[]): Promise<unknown[]> { return keys.map((key) => this.entries.get(key)); }
	/** Commits one response. */
	async UpdateConfiguration(entry: SourceFieldCacheEntry, key: string): Promise<void> { this.entries.set(key, entry); }
	/** Removes invalid data. */
	async DeleteConfiguration(key: string): Promise<void> { this.entries.delete(key); }
}

/** Renders real hook state, including clickable fields during partial loads. */
function Fields({ sources, name }: { sources: Source.Type[]; name: string; }) {
	const metadata = useSourceFields(sources);
	return <section data-consumer={name}>
		<output>{metadata.ready}/{metadata.total}/{metadata.errors}</output>
		{metadata.fieldKeys.map((field) => <button key={field} data-count={metadata.fieldSourceCounts[field]}>{field}</button>)}
		<button onClick={metadata.retry}>retry</button>
	</section>;
}

/** Flushes cache reads, React updates and resolver queue microtasks. */
async function flush(): Promise<void> { await act(async () => { for (let i = 0;i < 30;i += 1) await Promise.resolve(); }); }

/** Creates one indexed source revision. */
function source(id: string): Source.Type {
	return { id, operation_id: "operation", context_id: "context", time_updated: 1, name: id, plugin: "test" } as Source.Type;
}

describe("progressive source fields integration", () => {
	let container: HTMLDivElement;
	let root: Root;
	let cache: SourceFieldCache;
	let info: FieldInfo;
	let backend: Map<string, { resolve: (fields: Filter.Options) => void; reject: (error: Error) => void; }>;
	let calls: string[];
	beforeEach(() => {
		container = document.createElement("div");
		document.body.appendChild(container);
		root = createRoot(container);
		cache = new SourceFieldCache(new FieldStorage());
		const resolver = new SourceFieldResolver(cache);
		backend = new Map(); calls = [];
		info = {
			source_fields_cached: (sources) => cache.getMany("server", sources),
			source_fields: (file, signal) => resolver.getFields("server", file, async (requested) => {
				calls.push(requested.id);
				return new Promise((resolve, reject) => backend.set(requested.id, { resolve, reject }));
			}, signal),
		};
	});
	afterEach(async () => { act(() => root.unmount()); backend.forEach((request) => request.resolve({})); await flush(); container.remove(); });

	it("shows cached fields before slow misses and progressively adds ready sources", async () => {
		const cached = source("cached"), slow = source("slow"), fast = source("fast");
		await cache.set("server", cached, { "source.ip": "ip" });
		act(() => root.render(<mockFieldContext.Provider value={info}><Fields sources={[slow, fast, cached]} name="dashboard" /></mockFieldContext.Provider>));
		await flush();
		expect(container.textContent).toBe("1/3/0source.ipretry");
		expect(calls.sort()).toEqual(["fast", "slow"]);
		backend.get("fast")!.resolve({ "event.code": "keyword" });
		await flush();
		expect(container.textContent).toBe("2/3/0event.codesource.ipretry");
		expect(container.querySelector("button")?.disabled).toBe(false);
		backend.get("slow")!.resolve({ "source.ip": "ip" });
		await flush();
		expect(container.querySelector("[data-count='2']")?.textContent).toBe("source.ip");
	});

	it("shares requests between consumers and reuses persistence after remount", async () => {
		const selected = [source("shared")];
		act(() => root.render(<mockFieldContext.Provider value={info}><Fields sources={selected} name="dashboard" /><Fields sources={selected} name="filters" /></mockFieldContext.Provider>));
		await flush();
		expect(calls).toEqual(["shared"]);
		backend.get("shared")!.resolve({ "event.code": "keyword" });
		await flush();
		expect(container.querySelectorAll("[data-count='1']")).toHaveLength(2);
		act(() => root.render(null));
		await flush();
		act(() => root.render(<mockFieldContext.Provider value={info}><Fields sources={selected} name="reopened" /></mockFieldContext.Provider>));
		await flush();
		expect(container.textContent).toBe("1/1/0event.coderetry");
		expect(calls).toEqual(["shared"]);
	});

	it("removes deselected fields immediately and ignores late responses", async () => {
		const selected = [source("late")];
		act(() => root.render(<mockFieldContext.Provider value={info}><Fields sources={selected} name="dashboard" /></mockFieldContext.Provider>));
		await flush();
		act(() => root.render(<mockFieldContext.Provider value={info}><Fields sources={[]} name="dashboard" /></mockFieldContext.Provider>));
		await flush();
		backend.get("late")!.resolve({ "event.code": "keyword" });
		await flush();
		expect(container.textContent).toBe("0/0/0retry");
	});

	it("keeps successful fields when another source fails and retries only the miss", async () => {
		const selected = [source("ready"), source("error")];
		await cache.set("server", selected[0], { "event.code": "keyword" });
		act(() => root.render(<mockFieldContext.Provider value={info}><Fields sources={selected} name="filters" /></mockFieldContext.Provider>));
		await flush();
		backend.get("error")!.reject(new Error("Unavailable"));
		await flush();
		expect(container.textContent).toBe("1/2/1event.coderetry");
		act(() => (container.querySelectorAll("button")[1] as HTMLButtonElement).click());
		await flush();
		backend.get("error")!.resolve({ "source.ip": "ip" });
		await flush();
		expect(container.textContent).toBe("2/2/0event.codesource.ipretry");
		expect(calls).toEqual(["error", "error"]);
	});
	it("keeps still-selected requests alive when another source is added or removed", async () => {
		const slow = source("slow"), added = source("added");
		act(() => root.render(<mockFieldContext.Provider value={info}><Fields sources={[slow]} name="dashboard" /></mockFieldContext.Provider>));
		await flush();
		act(() => root.render(<mockFieldContext.Provider value={info}><Fields sources={[slow, added]} name="dashboard" /></mockFieldContext.Provider>));
		await flush();
		expect(calls).toEqual(["slow", "added"]);
		backend.get("added")!.resolve({ "event.code": "keyword" });
		await flush();
		act(() => root.render(<mockFieldContext.Provider value={info}><Fields sources={[slow]} name="dashboard" /></mockFieldContext.Provider>));
		await flush();
		backend.get("slow")!.resolve({ "source.ip": "ip" });
		await flush();
		expect(container.textContent).toBe("1/1/0source.ipretry");
		expect(calls).toEqual(["slow", "added"]);
	});

	it("refreshes invalidated ingestion fields while preserving another pending source", async () => {
		const ready = source("ready"), slow = source("slow");
		await cache.set("server", ready, { "event.code": "keyword" });
		act(() => root.render(<mockFieldContext.Provider value={info}><Fields sources={[ready, slow]} name="filters" /></mockFieldContext.Provider>));
		await flush();
		await cache.invalidate("server", ready);
		act(() => window.dispatchEvent(new CustomEvent(SOURCE_FIELDS_INVALIDATED_EVENT,
			{ detail: { server: "server", operationId: ready.operation_id, sourceId: ready.id } })));
		await flush();
		expect(calls).toEqual(["slow", "ready"]);
		backend.get("ready")!.resolve({ "source.ip": "ip" });
		await flush();
		expect(container.textContent).toBe("1/2/0source.ipretry");
		backend.get("slow")!.resolve({ "source.ip": "ip" });
		await flush();
		expect(container.querySelector("[data-count='2']")?.textContent).toBe("source.ip");
	});

	it("publishes cached fields even when every HTTP slot is occupied", async () => {
		const cached = source("cached");
		const selected = [...Array.from({ length: 8 }, (_item, index) => source(`cold-${index}`)), cached];
		await cache.set("server", cached, { "source.ip": "ip" });
		act(() => root.render(<mockFieldContext.Provider value={info}><Fields sources={selected} name="dashboard" /></mockFieldContext.Provider>));
		await flush();
		expect(calls).toHaveLength(4);
		expect(container.textContent).toBe("1/9/0source.ipretry");
		backend.get("cold-0")!.resolve({ "event.code": "keyword" });
		await flush();
		expect(container.textContent).toBe("2/9/0event.codesource.ipretry");
		expect(calls).toHaveLength(5);
	});

});
