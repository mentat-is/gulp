import type { Filter } from "@/entities/Filter";
import type { Source } from "@/entities/Source";
import {
	getSourceFieldCacheKey,
	SourceFieldCache,
	type SourceFieldCacheEntry,
	type SourceFieldCacheStorage,
	SourceFieldResolver,
} from "@/class/SourceFieldCache";

class MemorySourceFieldCacheStorage implements SourceFieldCacheStorage {
	readonly entries = new Map<string, unknown>();

	/**
	 * Reads one in-memory cache entry.
	 * @param configurationKey Cache key to read.
	 * @returns Stored entry or undefined.
	 */
	async GetConfigurations(configurationKeys: string[]): Promise<unknown[]> {
		return configurationKeys.map((key) => this.entries.get(key));
	}

	/**
	 * Writes one in-memory cache entry.
	 * @param configuration Cache entry to write.
	 * @param configurationKey Cache key to write.
	 * @returns Nothing.
	 */
	async UpdateConfiguration(
		configuration: SourceFieldCacheEntry,
		configurationKey: string,
	): Promise<void> {
		this.entries.set(configurationKey, configuration);
	}

	/**
	 * Deletes one in-memory cache entry.
	 * @param configurationKey Cache key to delete.
	 * @returns Nothing.
	 */
	async DeleteConfiguration(configurationKey: string): Promise<void> {
		this.entries.delete(configurationKey);
	}
}

const SERVER = "http://localhost:8080";

/**
 * Creates a minimal source fixture for cache tests.
 * @param overrides Source fields to override.
 * @returns Source fixture.
 */
function createSource(overrides: Partial<Source.Type> = {}): Source.Type {
	return {
		id: "source-a" as Source.Id,
		operation_id: "operation-a" as Source.Type["operation_id"],
		context_id: "context-a" as Source.Type["context_id"],
		time_updated: 10,
		total: 100,
		name: "Source A",
		plugin: "test-plugin",
		timestamp: { min: 1, max: 2 },
		nanotimestamp: { min: BigInt(1), max: BigInt(2) },
		...overrides,
	} as Source.Type;
}

describe("SourceFieldCache", () => {
	it("returns cached fields while source freshness metadata matches", async () => {
		const storage = new MemorySourceFieldCacheStorage();
		const cache = new SourceFieldCache(storage, 1000, () => 100);
		const source = createSource();
		const fields: Filter.Options = { "event.code": "long" };

		await cache.set(SERVER, source, fields);

		expect(await cache.get(SERVER, source)).toEqual(fields);
	});

	it("expires old entries and removes them from storage", async () => {
		const storage = new MemorySourceFieldCacheStorage();
		const cache = new SourceFieldCache(storage, 50, () => 100);
		const source = createSource();
		const key = getSourceFieldCacheKey(SERVER, source);

		await cache.set(SERVER, source, { "event.code": "long" });
		const expiredCache = new SourceFieldCache(storage, 50, () => 151);

		expect(await expiredCache.get(SERVER, source)).toBeNull();
		expect(storage.entries.has(key)).toBe(false);
	});

	it("invalidates entries when source time_updated changes", async () => {
		const storage = new MemorySourceFieldCacheStorage();
		const cache = new SourceFieldCache(storage, 1000, () => 100);
		const source = createSource({ time_updated: 10 });

		await cache.set(SERVER, source, { "event.code": "long" });

		expect(
			await cache.get(SERVER, createSource({ time_updated: 11 })),
		).toBeNull();
	});

	it("keeps entries with matching time_updated when mutable source counters change", async () => {
		const storage = new MemorySourceFieldCacheStorage();
		const cache = new SourceFieldCache(storage, 1000, () => 100);
		const source = createSource({ time_updated: 10, total: 100 });
		const fields: Filter.Options = { "event.code": "long" };

		await cache.set(SERVER, source, fields);

		expect(
			await cache.get(
				SERVER,
				createSource({
					time_updated: 10,
					total: 200,
					timestamp: { min: 5, max: 10 },
					nanotimestamp: { min: BigInt(5), max: BigInt(10) },
				}),
			),
		).toEqual(fields);
	});

	it("invalidates entries when fallback fingerprint changes without time_updated", async () => {
		const storage = new MemorySourceFieldCacheStorage();
		const cache = new SourceFieldCache(storage, 1000, () => 100);
		const source = createSource({ time_updated: null, plugin: "test-plugin" });

		await cache.set(SERVER, source, { "event.code": "long" });

		expect(
			await cache.get(
				SERVER,
				createSource({ time_updated: null, plugin: "changed-plugin" }),
			),
		).toBeNull();
	});

	it("ignores corrupt entries and deletes them", async () => {
		const storage = new MemorySourceFieldCacheStorage();
		const cache = new SourceFieldCache(storage, 1000, () => 100);
		const source = createSource();
		const key = getSourceFieldCacheKey(SERVER, source);
		storage.entries.set(key, { fields: null });

		expect(await cache.get(SERVER, source)).toBeNull();
		expect(storage.entries.has(key)).toBe(false);
	});
});

describe("SourceFieldResolver", () => {
	it("shares concurrent same-source backend requests", async () => {
		const source = createSource();
		const fields: Filter.Options = { "event.code": "long" };
		const cache = {
			get: jest.fn<Promise<Filter.Options | null>, [string, Source.Type]>(
				async () => null,
			),
			set: jest.fn<Promise<void>, [string, Source.Type, Filter.Options]>(
				async () => undefined,
			),
		};
		const fetchFields = jest.fn<Promise<Filter.Options>, [Source.Type]>(
			async () => fields,
		);
		const resolver = new SourceFieldResolver(cache);

		const [first, second] = await Promise.all([
			resolver.getFields(SERVER, source, fetchFields),
			resolver.getFields(SERVER, source, fetchFields),
		]);

		expect(first).toEqual(fields);
		expect(second).toEqual(fields);
		expect(fetchFields).toHaveBeenCalledTimes(1);
		expect(cache.set).toHaveBeenCalledTimes(1);
	});

	it("uses separate backend requests for different sources", async () => {
		const firstSource = createSource({ id: "source-a" as Source.Id });
		const secondSource = createSource({ id: "source-b" as Source.Id });
		const cache = {
			get: jest.fn<Promise<Filter.Options | null>, [string, Source.Type]>(
				async () => null,
			),
			set: jest.fn<Promise<void>, [string, Source.Type, Filter.Options]>(
				async () => undefined,
			),
		};
		const fetchFields = jest.fn<Promise<Filter.Options>, [Source.Type]>(
			async (source) => ({ [source.id]: "keyword" }) as Filter.Options,
		);
		const resolver = new SourceFieldResolver(cache);

		const [first, second] = await Promise.all([
			resolver.getFields(SERVER, firstSource, fetchFields),
			resolver.getFields(SERVER, secondSource, fetchFields),
		]);

		expect(first).toEqual({ "source-a": "keyword" });
		expect(second).toEqual({ "source-b": "keyword" });
		expect(fetchFields).toHaveBeenCalledTimes(2);
	});

	it("returns cached fields without calling the backend fetcher", async () => {
		const source = createSource();
		const fields: Filter.Options = { "source.ip": "ip" };
		const cache = {
			get: jest.fn<Promise<Filter.Options | null>, [string, Source.Type]>(
				async () => fields,
			),
			set: jest.fn<Promise<void>, [string, Source.Type, Filter.Options]>(
				async () => undefined,
			),
		};
		const fetchFields = jest.fn<Promise<Filter.Options>, [Source.Type]>(
			async () => ({ "event.code": "long" }),
		);
		const resolver = new SourceFieldResolver(cache);

		expect(await resolver.getFields(SERVER, source, fetchFields)).toEqual(fields);
		expect(fetchFields).toHaveBeenCalledTimes(0);
		expect(cache.set).toHaveBeenCalledTimes(0);
	});
});

/** Lets cache lookups and queued request continuations settle. */
async function flushFields(): Promise<void> {
	for (let index = 0;index < 20;index += 1) await Promise.resolve();
}

describe("Source fields loading lifecycle", () => {
	afterEach(() => jest.useRealTimers());

	it("ignores persisted empty mappings and does not store new empty results", async () => {
		const storage = new MemorySourceFieldCacheStorage();
		const cache = new SourceFieldCache(storage);
		const source = createSource();
		const key = getSourceFieldCacheKey(SERVER, source);
		storage.entries.set(key, {
			fields: {}, source_updated_at: 10,
			source_fingerprint: "", cached_at: Date.now()
		});
		expect(await cache.get(SERVER, source)).toBeNull();
		await cache.set(SERVER, source, {});
		expect(storage.entries.has(key)).toBe(false);
	});

	it("reads a mixed selection in a single ordered batch", async () => {
		const storage = new MemorySourceFieldCacheStorage();
		const cache = new SourceFieldCache(storage);
		const first = createSource();
		const second = createSource({ id: "missing" as Source.Id });
		await cache.set(SERVER, first, { "event.code": "keyword" });
		const read = jest.spyOn(storage, "GetConfigurations");
		expect(await cache.getMany(SERVER, [second, first])).toEqual([null, { "event.code": "keyword" }]);
		expect(read).toHaveBeenCalledTimes(1);
	});

	it("falls back to HTTP after an IndexedDB read failure", async () => {
		const storage = new MemorySourceFieldCacheStorage();
		storage.GetConfigurations = async () => { throw new Error("Storage unavailable"); };
		const resolver = new SourceFieldResolver(new SourceFieldCache(storage));
		expect(await resolver.getFields(SERVER, createSource(), async () => ({ "event.code": "keyword" })))
			.toEqual({ "event.code": "keyword" });
	});

	it("does not share requests across source revisions", async () => {
		const cache = { get: async () => null, set: async () => { } };
		const resolver = new SourceFieldResolver(cache);
		const fetch = jest.fn<Promise<Filter.Options>, [Source.Type]>(async (source) => ({
			[String(source.time_updated)]: "keyword",
		}));
		const results = await Promise.all([
			resolver.getFields(SERVER, createSource({ time_updated: 10 }), fetch),
			resolver.getFields(SERVER, createSource({ time_updated: 11 }), fetch),
		]);
		expect(results).toEqual([{ "10": "keyword" }, { "11": "keyword" }]);
		expect(fetch).toHaveBeenCalledTimes(2);
	});

	it("limits HTTP concurrency and rechecks cache after queueing", async () => {
		const stored = new Map<string, Filter.Options>();
		const cache = {
			get: async (_server: string, source: Source.Type) => stored.get(source.id) ?? null,
			set: async (_server: string, source: Source.Type, fields: Filter.Options) => { stored.set(source.id, fields); },
		};
		const resolver = new SourceFieldResolver(cache, { concurrency: 1 });
		let resolveFirst!: (fields: Filter.Options) => void;
		const fetch = jest.fn<Promise<Filter.Options>, [Source.Type]>(() => new Promise((resolve) => { resolveFirst = resolve; }));
		const first = resolver.getFields(SERVER, createSource(), fetch);
		const secondSource = createSource({ id: "source-b" as Source.Id });
		const second = resolver.getFields(SERVER, secondSource, fetch);
		await flushFields();
		expect(fetch).toHaveBeenCalledTimes(1);
		stored.set(secondSource.id, { "source.ip": "ip" });
		resolveFirst({ "event.code": "keyword" });
		expect(await first).toEqual({ "event.code": "keyword" });
		expect(await second).toEqual({ "source.ip": "ip" });
		expect(fetch).toHaveBeenCalledTimes(1);
	});

	it("keeps shared HTTP work alive when one caller cancels", async () => {
		const resolver = new SourceFieldResolver({ get: async () => null, set: async () => { } });
		let finish!: (fields: Filter.Options) => void;
		let requestSignal: AbortSignal | undefined;
		const fetch = jest.fn<Promise<Filter.Options>, [Source.Type, AbortSignal?]>(async (_source, signal) => {
			requestSignal = signal;
			return new Promise((resolve) => { finish = resolve; });
		});
		const controller = new AbortController();
		const first = resolver.getFields(SERVER, createSource(), fetch, controller.signal);
		const rejected = expect(first).rejects.toThrow("Aborted");
		const second = resolver.getFields(SERVER, createSource(), fetch);
		await flushFields();
		controller.abort();
		await rejected;
		expect(requestSignal?.aborted).toBe(false);
		finish({ "event.code": "keyword" });
		expect(await second).toEqual({ "event.code": "keyword" });
		expect(fetch).toHaveBeenCalledTimes(1);
	});

	it("retries pending mappings and persists only the ready map", async () => {
		jest.useFakeTimers();
		const storage = new MemorySourceFieldCacheStorage();
		const cache = new SourceFieldCache(storage);
		const resolver = new SourceFieldResolver(cache);
		let count = 0;
		const fetch = jest.fn<Promise<Filter.Options>, [Source.Type]>(async (): Promise<Filter.Options> => {
			count += 1;
			return count === 1 ? {} : { "event.code": "keyword" };
		});
		const result = resolver.getFields(SERVER, createSource(), fetch);
		await flushFields();
		expect(storage.entries.size).toBe(0);
		jest.advanceTimersByTime(1000);
		await flushFields();
		expect(await result).toEqual({ "event.code": "keyword" });
		expect(fetch).toHaveBeenCalledTimes(2);
		expect(storage.entries.size).toBe(1);
	});

	it("stops after five empty responses without negative caching", async () => {
		jest.useFakeTimers();
		const storage = new MemorySourceFieldCacheStorage();
		const resolver = new SourceFieldResolver(new SourceFieldCache(storage));
		const fetch = jest.fn<Promise<Filter.Options>, [Source.Type]>(async () => ({}));
		const result = resolver.getFields(SERVER, createSource(), fetch);
		for (const delay of [1000, 2000, 4000, 8000]) {
			await flushFields();
			jest.advanceTimersByTime(delay);
		}
		await flushFields();
		expect(await result).toEqual({});
		expect(fetch).toHaveBeenCalledTimes(5);
		expect(storage.entries.size).toBe(0);
	});

	it("does not retry or cache request errors", async () => {
		const storage = new MemorySourceFieldCacheStorage();
		const resolver = new SourceFieldResolver(new SourceFieldCache(storage));
		const fetch = jest.fn<Promise<Filter.Options>, [Source.Type]>(async () => { throw new Error("HTTP failed"); });
		await expect(resolver.getFields(SERVER, createSource(), fetch)).rejects.toThrow("HTTP failed");
		expect(fetch).toHaveBeenCalledTimes(1);
		expect(storage.entries.size).toBe(0);
	});
	it("bounds a slow pending HTTP attempt to the preparation budget", async () => {
		jest.useFakeTimers();
		const resolver = new SourceFieldResolver({ get: async () => null, set: async () => { } });
		const fetch = jest.fn<Promise<Filter.Options>, [Source.Type, AbortSignal?]>(async (_source, signal) =>
			new Promise((_resolve, reject) => signal?.addEventListener("abort", () => reject(new DOMException("Aborted", "AbortError")))));
		const result = resolver.getFields(SERVER, createSource(), fetch);
		await flushFields();
		jest.advanceTimersByTime(30_000);
		await flushFields();
		expect(await result).toEqual({});
		expect(fetch).toHaveBeenCalledTimes(1);
	});

});
