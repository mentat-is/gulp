import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Application } from "@/context/Application.context";
import { getSourceFieldRequestKey, SOURCE_FIELDS_INVALIDATED_EVENT, type SourceFieldInvalidation } from "@/class/SourceFieldCache";
import type { Filter } from "@/entities/Filter";
import type { Source } from "@/entities/Source";
import { Internal } from "@/entities/addon/Internal";

type SourceFieldState =
	| { status: "ready"; fields: Filter.Options; }
	| { status: "loading" | "pending" | "error"; };

/** Source-local progress and the merged fields currently usable by a consumer. */
export interface SourceFieldsMetadata {
	fieldTypeMap: Record<string, string>;
	fieldSourceCounts: Record<string, number>;
	fieldKeys: string[];
	ready: number;
	pending: number;
	errors: number;
	total: number;
	loading: number;
	retry: () => void;
}

/**
 * Publishes cached fields first and each missing source as it resolves.
 * @param sources Selected sources in deterministic field-type merge order.
 * @returns Usable fields, source counts, loading progress and a retry action.
 */
export function useSourceFields(sources: Source.Type[]): SourceFieldsMetadata {
	const { Info } = Application.use();
	const server = Internal.Settings.server;
	const revisions = sources.map((source) => getSourceFieldRequestKey(server, source));
	const signature = JSON.stringify(revisions);
	const sourcesRef = useRef(sources);
	sourcesRef.current = sources;
	const [states, setStates] = useState<Record<string, SourceFieldState>>({});
	const [retryRevision, setRetryRevision] = useState(0);
	const requestsRef = useRef(new Map<string, AbortController>());

	useEffect(() => {
		const requests = requestsRef.current;
		return () => {
			requests.forEach((controller) => controller.abort());
			requests.clear();
		};
	}, [Info, server]);

	useEffect(() => {
		/** Refreshes only the source invalidated by a completed ingestion. */
		const invalidate = (event: Event): void => {
			const detail = (event as CustomEvent<SourceFieldInvalidation>).detail;
			if (!detail || detail.server !== server) return;
			const source = sourcesRef.current.find((item) => item.id === detail.sourceId && item.operation_id === detail.operationId);
			if (!source) return;
			const key = getSourceFieldRequestKey(server, source);
			requestsRef.current.get(key)?.abort();
			requestsRef.current.delete(key);
			setStates((previous) => ({ ...previous, [key]: { status: "loading" } }));
			setRetryRevision((previous) => previous + 1);
		};
		window.addEventListener(SOURCE_FIELDS_INVALIDATED_EVENT, invalidate);
		return () => window.removeEventListener(SOURCE_FIELDS_INVALIDATED_EVENT, invalidate);
	}, [server]);

	useEffect(() => {
		const selectedSources = sourcesRef.current;
		const requests = requestsRef.current;
		const activeKeys = new Set(selectedSources.map((source) => getSourceFieldRequestKey(server, source)));
		requests.forEach((controller, key) => {
			if (!activeKeys.has(key)) { controller.abort(); requests.delete(key); }
		});
		setStates((previous) => Object.fromEntries(Object.entries(previous).filter(([key]) => activeKeys.has(key))));
		const additions = selectedSources.filter((source) => !requests.has(getSourceFieldRequestKey(server, source)));
		if (additions.length === 0) return;
		const controllers = additions.map((source) => {
			const controller = new AbortController();
			requests.set(getSourceFieldRequestKey(server, source), controller);
			return controller;
		});
		/** Publishes one still-selected source, releasing its completed subscription. */
		const publish = (index: number, state: SourceFieldState): void => {
			const key = getSourceFieldRequestKey(server, additions[index]);
			const controller = controllers[index];
			if (controller.signal.aborted || requests.get(key) !== controller) return;
			setStates((previous) => ({ ...previous, [key]: state }));
			if (state.status !== "loading") requests.delete(key);
		};
		/** Reads cached additions independently of active HTTP work for other sources. */
		const load = async (): Promise<void> => {
			const cached = await Info.source_fields_cached(additions);
			additions.forEach((source, index) => {
				const controller = controllers[index];
				if (controller.signal.aborted) return;
				const fields = cached[index];
				if (fields) { publish(index, { status: "ready", fields }); return; }
				publish(index, { status: "loading" });
				void Info.source_fields(source, controller.signal).then(
					(result) => publish(index, Object.keys(result).length > 0
						? { status: "ready", fields: result } : { status: "pending" }),
					() => publish(index, { status: "error" }),
				);
			});
		};
		void load().catch(() => additions.forEach((_source, index) => publish(index, { status: "error" })));
		// Selection changes release only removed sources. Shared subscriptions for
		// sources still selected survive until completion or the owner's unmount.
	}, [Info, server, signature, retryRevision]);

	/** Retries unavailable sources; valid entries continue to come from IndexedDB. */
	const retry = useCallback(() => setRetryRevision((previous) => previous + 1), []);
	const metadata = useMemo(() => {
		const fieldTypeMap: Record<string, string> = {};
		const fieldSourceCounts: Record<string, number> = {};
		let ready = 0;
		let pending = 0;
		let errors = 0;
		// Merge in selection order, so response arrival cannot change type precedence.
		const activeRevisions = JSON.parse(signature) as string[];
		for (const key of activeRevisions) {
			const state = states[key];
			if (state?.status === "ready") {
				ready += 1;
				Object.entries(state.fields).forEach(([field, type]) => {
					fieldTypeMap[field] = type;
					fieldSourceCounts[field] = (fieldSourceCounts[field] ?? 0) + 1;
				});
			} else if (state?.status === "error") errors += 1;
			else if (state?.status === "pending") pending += 1;
		}
		const total = activeRevisions.length;
		return {
			fieldTypeMap, fieldSourceCounts, ready, pending, errors, total,
			loading: total - ready - pending - errors,
			fieldKeys: Object.keys(fieldTypeMap).sort((left, right) => left.localeCompare(right))
		};
	}, [signature, states]);
	return { ...metadata, retry };
}
