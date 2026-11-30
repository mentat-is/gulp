import { GulpIndexedDB } from "@/class/IndexedDB";
import type { Filter } from "@/entities/Filter";
import type { Source } from "@/entities/Source";

/** Default safety expiration for cached source field metadata. */
export const SOURCE_FIELD_CACHE_TTL_MS = 24 * 60 * 60 * 1000;

/** IndexedDB store name used for source field metadata. */
const SOURCE_FIELD_CACHE_STORE = "gulp_source_field_cache";

/** IndexedDB instance dedicated to source field metadata. */
const sourceFieldCacheDB = new GulpIndexedDB(
	"gulp_DB",
	SOURCE_FIELD_CACHE_STORE,
);

/** Narrow notification used after an ingestion changes a source's indexed fields. */
export const SOURCE_FIELDS_INVALIDATED_EVENT = "gulp-source-fields-invalidated";

export interface SourceFieldInvalidation {
	server: string;
	operationId: Source.Type["operation_id"];
	sourceId: Source.Id;
}

/** Timestamp value used to compare a source with a stored field cache entry. */
export type SourceFieldCacheUpdatedAt = number | string | null;

/** Persisted source field metadata entry. */
export interface SourceFieldCacheEntry {
	/** Field map returned by /query_fields_by_source. */
	fields: Filter.Options;
	/** Backend source update marker, when available. */
	source_updated_at: SourceFieldCacheUpdatedAt;
	/** Stable source metadata fingerprint used when no update marker is available. */
	source_fingerprint: string;
	/** Wall-clock time when this entry was stored. */
	cached_at: number;
}

/** Storage API used by SourceFieldCache and replaced by in-memory tests. */
export interface SourceFieldCacheStorage {
	/** Reads ordered cache entries in one transaction. */
	GetConfigurations(configurationKeys: string[], storeName?: string): Promise<unknown[]>;
	/** Stores one cache entry by key. */
	UpdateConfiguration(
		configuration: SourceFieldCacheEntry,
		configurationKey: string,
		storeName?: string,
	): Promise<unknown>;
	/** Removes one cache entry by key. */
	DeleteConfiguration(configurationKey: string, storeName?: string): Promise<unknown>;
}

/** Cache operations required by the source field resolver. */
export interface SourceFieldLookupCache {
	/** Reads cached fields for one source. */
	get(server: string, source: Source.Type): Promise<Filter.Options | null>;
	/** Stores fetched fields for one source. */
	set(server: string, source: Source.Type, fields: Filter.Options): Promise<void>;
}

/** Backend fetcher used when cached source fields are unavailable. */
export type SourceFieldFetcher = (source: Source.Type, signal?: AbortSignal) => Promise<Filter.Options>;

/**
 * Checks whether a value is a nonempty map of fields to type strings.
 * @param value Value read from IndexedDB.
 * @returns True when the value can be used as Filter.Options.
 */
function isFieldOptions(value: unknown): value is Filter.Options {
	return typeof value === "object" && value !== null && !Array.isArray(value)
		&& Object.keys(value).length > 0
		&& Object.values(value).every((type) => typeof type === "string");
}

/**
 * Checks whether a value is a valid source field cache entry.
 * @param value Value read from IndexedDB.
 * @returns True when the value has the persisted entry shape.
 */
function isSourceFieldCacheEntry(value: unknown): value is SourceFieldCacheEntry {
	if (typeof value !== "object" || value === null) return false;

	const entry = value as Partial<SourceFieldCacheEntry>;
	const updatedAt = entry.source_updated_at;

	return (
		isFieldOptions(entry.fields) &&
		(typeof updatedAt === "number" ||
			typeof updatedAt === "string" ||
			updatedAt === null) &&
		typeof entry.source_fingerprint === "string" &&
		typeof entry.cached_at === "number"
	);
}

/**
 * Normalizes source update metadata into a persisted comparison value.
 * @param value Raw source time_updated value.
 * @returns Comparable update marker, or null when unavailable.
 */
function getSourceUpdatedAt(
	value: Source.Type["time_updated"],
): SourceFieldCacheUpdatedAt {
	if (typeof value === "number" && Number.isFinite(value)) return value;
	if (typeof value === "string" && value.trim()) return value;
	return null;
}

/**
 * Builds a stable source fingerprint for cache invalidation when time_updated is missing.
 * @param source Source whose field metadata is cached.
 * @returns String fingerprint derived from stable source metadata.
 */
export function getSourceFieldFingerprint(source: Source.Type): string {
	return JSON.stringify({
		id: source.id,
		operation_id: source.operation_id,
		context_id: source.context_id,
		name: source.name ?? null,
		plugin: source.plugin ?? null,
	});
}

/**
 * Builds the persistent cache key for one source on one backend server.
 * @param server Backend base URL used by the current UI session.
 * @param source Source whose field metadata is cached.
 * @returns Stable IndexedDB key.
 */
export function getSourceFieldCacheKey(
	server: string,
	source: Source.Type,
): string {
	return [
		"source_fields",
		encodeURIComponent(server || "default"),
		source.operation_id,
		source.context_id,
		source.id,
	].join(":");
}

/**
 * Persistent cache for /query_fields_by_source results.
 */
export class SourceFieldCache {
	private readonly storage: SourceFieldCacheStorage;
	private readonly ttlMs: number;
	private readonly now: () => number;

	/**
	 * Creates a source field cache.
	 * @param storage IndexedDB-compatible storage implementation.
	 * @param ttlMs Entry expiration in milliseconds.
	 * @param now Clock function used for cache age checks.
	 */
	constructor(
		storage: SourceFieldCacheStorage = sourceFieldCacheDB,
		ttlMs = SOURCE_FIELD_CACHE_TTL_MS,
		now: () => number = () => Date.now(),
	) {
		this.storage = storage;
		this.ttlMs = ttlMs;
		this.now = now;
	}

	/**
	 * Reads a valid cached field map for one source.
	 * @param server Backend base URL used by the current UI session.
	 * @param source Source whose fields should be loaded.
	 * @returns Cached fields, or null when missing, stale, expired, or unavailable.
	 */
	async get(server: string, source: Source.Type): Promise<Filter.Options | null> {
		return (await this.getMany(server, [source]))[0];
	}

	/**
	 * Reads and validates source entries in one IndexedDB transaction.
	 * @param server Backend identity used by the persisted cache keys.
	 * @param sources Ordered sources whose freshness metadata must match.
	 * @returns Ordered field maps, with null for missing or invalid entries.
	 */
	async getMany(server: string, sources: Source.Type[]): Promise<Array<Filter.Options | null>> {
		try {
			const keys = sources.map((source) => getSourceFieldCacheKey(server, source));
			const entries = await this.storage.GetConfigurations(keys);
			return sources.map((source, index) => {
				const entry = entries[index];
				if (!isSourceFieldCacheEntry(entry) || this.isExpired(entry)) {
					if (entry !== undefined) void this.delete(keys[index]);
					return null;
				}
				return this.matchesSource(entry, source) ? entry.fields : null;
			});
		} catch {
			return sources.map(() => null);
		}
	}

	/** Removes one source entry after a content-changing operation. */
	async invalidate(server: string, source: Source.Type): Promise<void> {
		await this.delete(getSourceFieldCacheKey(server, source));
	}

	/**
	 * Stores field metadata for one source.
	 * @param server Backend base URL used by the current UI session.
	 * @param source Source whose fields were fetched.
	 * @param fields Field metadata returned by the backend.
	 * @returns Promise resolved when best-effort persistence completes.
	 */
	async set(
		server: string,
		source: Source.Type,
		fields: Filter.Options,
	): Promise<void> {
		if (!isFieldOptions(fields)) return;
		const key = getSourceFieldCacheKey(server, source);
		const entry: SourceFieldCacheEntry = {
			fields,
			source_updated_at: getSourceUpdatedAt(source.time_updated),
			source_fingerprint: getSourceFieldFingerprint(source),
			cached_at: this.now(),
		};

		try {
			await this.storage.UpdateConfiguration(entry, key);
		} catch {
			// IndexedDB persistence is an optimization; callers should keep using server data.
		}
	}

	/**
	 * Checks whether a persisted entry is older than the configured TTL.
	 * @param entry Persisted cache entry.
	 * @returns True when the entry should be refreshed from the backend.
	 */
	private isExpired(entry: SourceFieldCacheEntry): boolean {
		return this.now() - entry.cached_at > this.ttlMs;
	}

	/**
	 * Checks whether a persisted entry still matches the current source metadata.
	 * @param entry Persisted cache entry.
	 * @param source Current source metadata.
	 * @returns True when the entry is fresh for the source.
	 */
	private matchesSource(
		entry: SourceFieldCacheEntry,
		source: Source.Type,
	): boolean {
		const sourceUpdatedAt = getSourceUpdatedAt(source.time_updated);
		if (sourceUpdatedAt !== null || entry.source_updated_at !== null) {
			return entry.source_updated_at === sourceUpdatedAt;
		}

		return entry.source_fingerprint === getSourceFieldFingerprint(source);
	}

	/**
	 * Deletes a cache entry without surfacing IndexedDB failures.
	 * @param key Persistent cache key to remove.
	 * @returns Promise resolved after best-effort deletion.
	 */
	private async delete(key: string): Promise<void> {
		try {
			await this.storage.DeleteConfiguration(key);
		} catch {
			// Deletion is best-effort; stale entries will be ignored on future reads.
		}
	}
}

/** Shared production cache instance for source field metadata. */
export const sourceFieldCache = new SourceFieldCache();

/** Identifies a source revision without including presentation-only settings. */
export function getSourceFieldRequestKey(server: string, source: Source.Type): string {
	return JSON.stringify([
		getSourceFieldCacheKey(server, source),
		getSourceUpdatedAt(source.time_updated) ?? getSourceFieldFingerprint(source),
	]);
}

interface SourceFieldFlight {
	promise: Promise<Filter.Options>;
	controller: AbortController;
	consumers: number;
}

/** Bounded retry policy for mappings prepared asynchronously by the backend. */
export interface SourceFieldResolverOptions {
	concurrency?: number;
	maxAttempts?: number;
	budgetMs?: number;
}

/** IndexedDB-backed source fields with shared, cancellable, bounded HTTP work. */
export class SourceFieldResolver {
	private readonly inFlightRequests = new Map<string, SourceFieldFlight>();
	private readonly queue: Array<() => void> = [];
	private activeCount = 0;
	private readonly concurrency: number;
	private readonly maxAttempts: number;
	private readonly budgetMs: number;

	/** Creates a resolver; only requests in flight are retained in memory. */
	constructor(
		private readonly cache: SourceFieldLookupCache = sourceFieldCache,
		options: SourceFieldResolverOptions = {},
	) {
		this.concurrency = options.concurrency ?? 4;
		this.maxAttempts = options.maxAttempts ?? 5;
		this.budgetMs = options.budgetMs ?? 30_000;
	}

	/**
	 * Loads one revision, sharing work until its last consumer cancels.
	 * @param server Backend identity used by cache and flight keys.
	 * @param source Source revision to resolve.
	 * @param fetchFields Fetcher called only after an IndexedDB miss at dispatch.
	 * @param signal Optional cancellation of this caller's subscription.
	 * @returns Ready fields, or an empty map after the pending retry budget.
	 */
	getFields(
		server: string,
		source: Source.Type,
		fetchFields: SourceFieldFetcher,
		signal?: AbortSignal,
	): Promise<Filter.Options> {
		if (signal?.aborted) return Promise.reject(new DOMException("Aborted", "AbortError"));
		const snapshot = { ...source };
		const key = getSourceFieldRequestKey(server, snapshot);
		let flight = this.inFlightRequests.get(key);
		if (!flight || flight.controller.signal.aborted) {
			const controller = new AbortController();
			const next: SourceFieldFlight = {
				controller, consumers: 0,
				promise: this.resolveFields(server, snapshot, fetchFields, controller.signal),
			};
			flight = next;
			this.inFlightRequests.set(key, next);
			// Install both handlers so abandoned flights never reject unobserved.
			const release = (): void => {
				if (this.inFlightRequests.get(key) === next) this.inFlightRequests.delete(key);
			};
			next.promise.then(release, release);
		}
		const current = flight;
		current.consumers += 1;
		return new Promise((resolve, reject) => {
			let settled = false;
			/** Releases this caller without aborting another caller's request. */
			const finish = (): boolean => {
				if (settled) return false;
				settled = true;
				signal?.removeEventListener("abort", abort);
				current.consumers -= 1;
				if (current.consumers === 0) current.controller.abort();
				return true;
			};
			/** Cancels this consumer immediately. */
			const abort = (): void => {
				if (finish()) reject(new DOMException("Aborted", "AbortError"));
			};
			signal?.addEventListener("abort", abort, { once: true });
			current.promise.then(
				(fields) => { if (finish()) resolve(fields); },
				(error: unknown) => { if (finish()) reject(error); },
			);
		});
	}

	/** Cancels outdated work for all revisions of one source. */
	cancelSource(server: string, source: Source.Type): void {
		const cacheKey = getSourceFieldCacheKey(server, source);
		this.inFlightRequests.forEach((flight, key) => {
			if ((JSON.parse(key) as string[])[0] === cacheKey) flight.controller.abort();
		});
	}

	/** Stops requests when the authenticated application context is replaced. */
	cancel(): void {
		this.inFlightRequests.forEach((flight) => flight.controller.abort());
		this.inFlightRequests.clear();
	}

	/** Schedules one attempt; waiting for a pending mapping does not occupy a slot. */
	private schedule<T>(task: () => Promise<T>, signal: AbortSignal): Promise<T> {
		return new Promise((resolve, reject) => {
			/** Dispatches queued work or rejects a cancelled queue entry. */
			const run = (): void => {
				if (signal.aborted) {
					reject(new DOMException("Aborted", "AbortError"));
					return;
				}
				this.activeCount += 1;
				task().then(resolve, reject).finally(() => {
					this.activeCount -= 1;
					this.drain();
				});
			};
			this.queue.push(run);
			this.drain();
		});
	}

	/** Dispatches work while HTTP capacity remains. */
	private drain(): void {
		while (this.activeCount < this.concurrency && this.queue.length > 0) {
			this.queue.shift()?.();
		}
	}

	/** Waits between pending responses, allowing cancellation during backoff. */
	private pause(delay: number, signal: AbortSignal): Promise<void> {
		return new Promise((resolve, reject) => {
			/** Clears the timer and reports cancellation. */
			const abort = (): void => {
				clearTimeout(timer);
				reject(new DOMException("Aborted", "AbortError"));
			};
			const timer = setTimeout(() => {
				signal.removeEventListener("abort", abort);
				resolve();
			}, delay);
			signal.addEventListener("abort", abort, { once: true });
			if (signal.aborted) abort();
		});
	}

	/** Rechecks IndexedDB at dispatch and retries only successful empty responses. */
	private async resolveFields(
		server: string,
		source: Source.Type,
		fetchFields: SourceFieldFetcher,
		signal: AbortSignal,
	): Promise<Filter.Options> {
		const cached = await this.cache.get(server, source);
		if (signal.aborted) throw new DOMException("Aborted", "AbortError");
		if (cached) return cached;
		let startedAt: number | undefined;
		for (let attempt = 0;attempt < this.maxAttempts;attempt += 1) {
			const fields = await this.schedule(async () => {
				const existing = await this.cache.get(server, source);
				if (signal.aborted) throw new DOMException("Aborted", "AbortError");
				if (existing) return existing;
				startedAt ??= Date.now();
				const remaining = this.budgetMs - (Date.now() - startedAt);
				if (remaining <= 0) return {};
				const controller = new AbortController();
				/** Forwards resolver cancellation to this HTTP attempt. */
				const abort = (): void => controller.abort();
				signal.addEventListener("abort", abort, { once: true });
				const timeout = setTimeout(abort, remaining);
				try {
					const result = await fetchFields(source, controller.signal);
					if (signal.aborted) throw new DOMException("Aborted", "AbortError");
					if (controller.signal.aborted) return {};
					if (Object.keys(result).length > 0) await this.cache.set(server, source, result);
					return result;
				} catch (error) {
					if (controller.signal.aborted && !signal.aborted) return {};
					throw error;
				} finally {
					clearTimeout(timeout);
					signal.removeEventListener("abort", abort);
				}
			}, signal);
			if (Object.keys(fields).length > 0) return fields;
			const delay = 1000 * 2 ** attempt;
			if (attempt + 1 === this.maxAttempts ||
				Date.now() - (startedAt ?? Date.now()) + delay >= this.budgetMs) return {};
			await this.pause(delay, signal);
		}
		return {};
	}
}

/** Shared production resolver; completed maps live exclusively in IndexedDB. */
export const sourceFieldResolver = new SourceFieldResolver();
