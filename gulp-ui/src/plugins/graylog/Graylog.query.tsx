import { api, Application, Button, GulpIndexedDB, Input, Label, Locale, Popover, Select, Stack } from "@gulp/ui-plugin-sdk/v1";
import type { QueryExternalParameterProps } from "@gulp/ui-plugin-sdk/v1";
import { useCallback, useEffect, useRef, useState } from "react";

interface Stream {
	id: string;
	title: string;
	disabled: boolean;
}

interface StreamPage {
	streams: Stream[];
	total: number;
	page: number;
	per_page: number;
}

const defaultMapping = { name: "query_graylog.json", mappings: ["default"] };

/** Format a UTC value for a browser control displayed in the user's local time. */
function localInput(iso: string): string {
	const date = new Date(iso);
	if (!Number.isFinite(date.getTime())) return "";
	return new Date(date.getTime() - date.getTimezoneOffset() * 60_000).toISOString().slice(0, 19);
}

/** Convert the browser's local datetime into an absolute UTC value. */
function utcInput(local: string): string {
	const date = new Date(local);
	return Number.isFinite(date.getTime()) ? date.toISOString() : "";
}

const presets = [
	{ key: "last15m", minutes: 15 },
	{ key: "lastHour", minutes: 60 },
	{ key: "lastDay", minutes: 1440 },
	{ key: "lastWeek", minutes: 10080 },
];
const history = new GulpIndexedDB("gulp-query-graylog", "history");
const historySize = 10;

/** Resolve a relative choice once so Preview and Run use the same absolute dates. */
function recent(minutes: number) {
	const end = Math.floor(Date.now() / 1000) * 1000;
	return { from: new Date(end - minutes * 60_000).toISOString(), to: new Date(end).toISOString() };
}

/** Read the current browser's history, ignoring invalid entries. */
async function readHistory(key: string): Promise<string[]> {
	const stored: unknown = await history.GetConfiguration(key);
	return Array.isArray(stored)
		? stored.filter((entry): entry is string => typeof entry === "string" && !!entry.trim()).slice(0, historySize)
		: [];
}

/** Reapply text without changing the active query's scope, mapping or limit. */
function QueryHistory({ operationId, onQueryTextChange, registerQuerySuccessHandler }: QueryExternalParameterProps) {
	const { app } = Application.use();
	const { t } = Locale.use();
	const { server, user } = app.general;
	const key = user?.id ? JSON.stringify([server || window.location.origin, user.id, operationId]) : undefined;
	const [open, setOpen] = useState(false);
	const [entries, setEntries] = useState<string[]>([]);
	const [unavailable, setUnavailable] = useState(false);

	useEffect(() => {
		if (!key) return;
		return registerQuerySuccessHandler(async (text) => {
			const previous = await readHistory(key);
			const next = [text, ...previous.filter((entry) => entry !== text)].slice(0, historySize);
			await history.UpdateConfiguration(next, key);
		});
	}, [key, registerQuerySuccessHandler]);

	useEffect(() => {
		let active = true;
		setEntries([]);
		setUnavailable(false);
		if (open && key) {
			void readHistory(key).then(
				(list) => { if (active) setEntries(list); },
				() => { if (active) setUnavailable(true); },
			);
		}
		return () => { active = false; };
	}, [key, open]);

	if (!key) return null;
	return (
		<Popover.Root open={open} onOpenChange={setOpen}>
			<Popover.Trigger asChild>
				<Button type="button" variant="secondary" icon="ClockFading">{t("graylog.history")}</Button>
			</Popover.Trigger>
			<Popover.Content align="end">
				<Stack dir="column" ai="stretch" gap={4}>
					{unavailable && <span role="alert">{t("graylog.historyUnavailable")}</span>}
					{!unavailable && !entries.length && <span>{t("graylog.emptyHistory")}</span>}
					{entries.map((text) => (
						<Button type="button" variant="tertiary" key={text} title={text} onClick={() => {
							onQueryTextChange(text);
							setOpen(false);
						}}>
							<span style={{ overflow: "hidden", textOverflow: "ellipsis" }}>{text}</span>
						</Button>
					))}
					{entries.length > 0 && <Button type="button" variant="secondary" onClick={async () => {
						try {
							await history.DeleteConfiguration(key);
							setOpen(false);
						} catch {
							setUnavailable(true);
						}
					}}>{t("graylog.clearHistory")}</Button>}
				</Stack>
			</Popover.Content>
		</Popover.Root>
	);
}

/** Load one page at a time, keeping selected streams available across searches. */
function Streams({ operationId, ids, onChange }: {
	operationId: string;
	ids: string[];
	onChange: (ids: string[]) => void;
}) {
	const { t } = Locale.use();
	const request = useRef<AbortController | null>(null);
	const [title, setTitle] = useState("");
	const [searched, setSearched] = useState("");
	const [result, setResult] = useState<StreamPage>();
	const [selected, setSelected] = useState<Stream[]>([]);
	const [loading, setLoading] = useState(false);
	const [error, setError] = useState<string>();

	const discover = useCallback(async (page: number, search: string) => {
		request.current?.abort();
		const controller = new AbortController();
		request.current = controller;
		setLoading(true);
		setError(undefined);
		try {
			const response = await api<StreamPage>("/graylog/streams", {
				query: { operation_id: operationId, page, per_page: 50, query: search },
				showErrorToast: false,
				signal: controller.signal,
				toast: { onError: (failure) => {
					if (!controller.signal.aborted) setError(failure.data?.__error?.msg ?? "");
					return undefined;
				} },
			});
			if (controller.signal.aborted) return;
			if (response) {
				setSearched(search);
				setResult(response);
			} else {
				setError((details) => details ?? "");
			}
		} catch {
			if (!controller.signal.aborted) setError("");
		} finally {
			if (!controller.signal.aborted) setLoading(false);
		}
	}, [operationId]);

	useEffect(() => {
		void discover(1, "");
		return () => request.current?.abort();
	}, [discover]);

	const streams = new Map([...selected, ...(result?.streams ?? [])].map((stream) => [stream.id, stream]));
	const choices = ids.map((id) => streams.get(id) ?? { id, title: id, disabled: false });
	const visible = [...choices, ...(result?.streams ?? []).filter((stream) => !ids.includes(stream.id))];

	/** Keep only the selected labels when changing pages. */
	function select(next: string[]) {
		setSelected(visible.filter((stream) => next.includes(stream.id)));
		onChange(next);
	}

	return (
		<Stack dir="column" gap={6} ai="stretch">
			<Label value={t("graylog.stream")} />
			<Stack gap={8}>
				<Input aria-label={t("graylog.findStream")} placeholder={t("graylog.findStream")}
					value={title} onChange={(event) => setTitle(event.target.value)}
					onKeyDown={(event) => {
						if (event.key === "Enter") {
							event.preventDefault();
							void discover(1, title.trim());
						}
					}} />
				<Button type="button" loading={loading} onClick={() => void discover(1, title.trim())}>
					{t(error === undefined ? "graylog.search" : "graylog.retry")}
				</Button>
			</Stack>
			{error !== undefined && <span role="alert">{t("graylog.discoveryFailed")} {error}</span>}
			{result?.total === 0 && <span role="status">{t("graylog.noStreams")}</span>}
			<Stack gap={8}>
				<Select.Multi.Root value={ids} onValueChange={select}>
					<Select.Trigger data-no-icon aria-label={t("graylog.stream")}>
						<span>{choices.map((stream) => stream.title).join(", ") || t("graylog.allStreams")}</span>
					</Select.Trigger>
					<Select.Content>
						{visible.map((stream) => <Select.Item key={stream.id} value={stream.id}>
							{stream.title}{stream.disabled && ` (${t("graylog.paused")})`}
						</Select.Item>)}
					</Select.Content>
				</Select.Multi.Root>
				{ids.length > 0 && <Button type="button" variant="secondary"
					onClick={() => select([])}>{t("graylog.clearStreams")}</Button>}
			</Stack>
			{result && result.total > result.per_page && <Stack gap={8}>
				{result.page > 1 && <Button type="button" onClick={() => void discover(result.page - 1, searched)}>{t("graylog.previous")}</Button>}
				{result.page * result.per_page < result.total && <Button type="button" onClick={() => void discover(result.page + 1, searched)}>{t("graylog.next")}</Button>}
			</Stack>}
		</Stack>
	);
}

/** Render the native query, absolute UTC interval and independent mapping selection. */
export default function GraylogQuery(props: QueryExternalParameterProps) {
	const { operationId, customParameters, onCustomParametersChange, mappingFile, mappingId,
		hasInlineMapping, mappingFiles, onMappingChange, onValidityChange, queryField } = props;
	const { t } = Locale.use();
	const range = customParameters.timerange;
	const interval = range && typeof range === "object" && !Array.isArray(range) ? range : {};
	const from = typeof interval.from === "string" ? interval.from : "";
	const to = typeof interval.to === "string" ? interval.to : "";
	const validDates = Date.parse(from) < Date.parse(to);
	const [preset, setPreset] = useState(range ? "custom" : "lastDay");
	const activePreset = presets.find((item) => item.key === preset);
	const streamIds = customParameters.stream_ids;
	const validStreams = Array.isArray(streamIds) && streamIds.every((id): id is string => typeof id === "string" && !!id);
	const files = [...new Map([defaultMapping, ...mappingFiles].map((file) => [file.name, file])).values()];
	const ids = files.find((file) => file.name === mappingFile)?.mappings ?? [];

	useEffect(() => {
		if (!range || streamIds === undefined) {
			onCustomParametersChange({
				...customParameters,
				timerange: range || recent(1440),
				stream_ids: streamIds === undefined ? [] : streamIds,
			});
		}
		if (!mappingFile && !mappingId && !hasInlineMapping) {
			onMappingChange(defaultMapping.name, "default");
		}
	}, [range, streamIds, customParameters, mappingFile, mappingId, hasInlineMapping, onCustomParametersChange, onMappingChange]);

	useEffect(() => {
		onValidityChange(Boolean(validStreams && (mappingFile || hasInlineMapping) && mappingId && validDates));
	}, [validStreams, mappingFile, hasInlineMapping, mappingId, validDates, onValidityChange]);

	/** Persist the actual interval rather than a relative expression in the request. */
	function changeRange(timerange: { from: string; to: string }, choice = "custom") {
		setPreset(choice);
		onCustomParametersChange({ ...customParameters, timerange });
	}

	return (
		<Stack dir="column" gap={12} ai="stretch">
			<Streams operationId={operationId} ids={validStreams ? streamIds : []}
				onChange={(stream_ids) => onCustomParametersChange({ ...customParameters, stream_ids })} />
			<Stack dir="column" gap={6} ai="stretch">
				<Stack jc="space-between">
					<Label value={`${t("graylog.timeRange")} (${Intl.DateTimeFormat().resolvedOptions().timeZone})`} />
					{activePreset && <Button type="button" variant="tertiary" size="sm"
						onClick={() => changeRange(recent(activePreset.minutes), preset)}>{t("graylog.refreshRange")}</Button>}
				</Stack>
				<Select.Root value={preset} onValueChange={(key) => {
					const choice = presets.find((item) => item.key === key);
					if (choice) changeRange(recent(choice.minutes), key);
					else setPreset("custom");
				}}>
					<Select.Trigger data-no-icon aria-label={t("graylog.timeRange")}>{t(`graylog.${preset}`)}</Select.Trigger>
					<Select.Content>
						{[...presets.map(({ key }) => key), "custom"].map((key) =>
							<Select.Item key={key} value={key}>{t(`graylog.${key}`)}</Select.Item>)}
					</Select.Content>
				</Select.Root>
				<Stack gap={12}>
					{(["from", "to"] as const).map((field) => (
						<Input key={field} type="datetime-local" step={1}
							label={t(`graylog.${field}`)} aria-label={t(`graylog.${field}`)}
							aria-invalid={!validDates} valid={validDates}
							value={localInput(field === "from" ? from : to)}
							onChange={(event) => changeRange({ from, to, [field]: utcInput(event.target.value) })} />
					))}
				</Stack>
				{range && !validDates && <span role="alert">{t("graylog.invalidDates")}</span>}
			</Stack>
			<Stack dir="column" ai="stretch" gap={4}>
				<Stack jc="space-between">
					<span>{t("graylog.queryHint")}</span>
					<QueryHistory {...props} />
				</Stack>
				{queryField}
			</Stack>
			<Select.Root value={hasInlineMapping ? "" : mappingFile ?? ""} onValueChange={(file) => {
				const mappings = files.find((entry) => entry.name === file)?.mappings;
				onMappingChange(file, mappings?.length === 1 ? mappings[0] : "");
			}}>
				<Select.Trigger data-no-icon aria-label={t("graylog.mappingFile")}>
					{(!hasInlineMapping && mappingFile) || t("graylog.mappingFile")}
				</Select.Trigger>
				<Select.Content>
					{files.map((file) => <Select.Item key={file.name} value={file.name}>{file.name}</Select.Item>)}
				</Select.Content>
			</Select.Root>
			{!hasInlineMapping && <Select.Root value={mappingId ?? ""} onValueChange={(id) => mappingFile && onMappingChange(mappingFile, id)}>
				<Select.Trigger data-no-icon aria-label={t("graylog.mappingId")}>{mappingId || t("graylog.selectMapping")}</Select.Trigger>
				<Select.Content>{ids.map((id) => <Select.Item key={id} value={id}>{id}</Select.Item>)}</Select.Content>
			</Select.Root>}
		</Stack>
	);
}
