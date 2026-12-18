import { act, type ChangeEvent, type ReactNode, useState } from "react";
import { createRoot, type Root } from "react-dom/client";
import type { QueryExternalParameterProps, QueryExternalSuccessHandler } from "@gulp/ui-plugin-sdk/v1";
import manifest from "@/plugins/graylog/Graylog.query.tsx.json";

(globalThis as typeof globalThis & { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

type Values = QueryExternalParameterProps["customParameters"];
const api = jest.fn<Promise<unknown>, [string, { query: Record<string, unknown> }]>();
const triggers = jest.fn<void, [Record<string, unknown>]>();
const general = { server: "server-one", user: { id: "alice" } };
const stored = new Map<string, string[]>();
const read = jest.fn<Promise<string[] | undefined>, [string]>();
let onSuccess: QueryExternalSuccessHandler | undefined;
const onValidityChange = jest.fn<void, [boolean]>();
const registerQuerySuccessHandler = (handler: QueryExternalSuccessHandler) => {
	onSuccess = handler;
	return () => { onSuccess = undefined; };
};
const mockSdk = {
	api,
	Application: { use: () => ({ app: { general } }) },
	GulpIndexedDB: class {
		GetConfiguration = read;
		async UpdateConfiguration(list: string[], key: string) { stored.set(key, list); }
		async DeleteConfiguration(key: string) { stored.delete(key); }
	},
	Locale: { use: () => ({ t: (key: string) => key }) },
	Input: ({ label: _label, valid: _valid, ...props }: { label?: string; valid?: boolean }) => <input {...props} />,
	Label: () => null,
	Button: ({ children, onClick }: { children: ReactNode; onClick: () => void }) =>
		<button onClick={onClick}>{children}</button>,
	Stack: ({ children }: { children: ReactNode }) => <div>{children}</div>,
	Popover: {
		Root: ({ open, onOpenChange, children }: {
			open: boolean; onOpenChange: (value: boolean) => void; children: ReactNode[];
		}) => <><div onClick={() => onOpenChange(!open)}>{children[0]}</div>{open && children[1]}</>,
		Trigger: ({ children }: { children: ReactNode }) => <>{children}</>,
		Content: ({ children }: { children: ReactNode }) => <section>{children}</section>,
	},
	Select: {
		Root: ({ value, onValueChange, children }: {
			value: string; onValueChange: (value: string) => void; children: ReactNode;
		}) => <select value={value} onChange={(event: ChangeEvent<HTMLSelectElement>) => onValueChange(event.target.value)}>
			<option value="" />{children}
		</select>,
		Multi: {
			Root: ({ value, onValueChange, children }: {
				value: string[]; onValueChange: (value: string[]) => void; children: ReactNode;
			}) => <select multiple value={value} onChange={(event) =>
				onValueChange(Array.from(event.target.selectedOptions, (option) => option.value))}>{children}</select>,
		},
		Trigger: (props: Record<string, unknown>) => {
			triggers(props);
			return null;
		},
		Content: ({ children }: { children: ReactNode }) => <>{children}</>,
		Item: ({ value, children }: { value: string; children: ReactNode }) => <option value={value}>{children}</option>,
	},
};

// The form creates its history store on import, after the SDK fixture is ready.
jest.mock("@gulp/ui-plugin-sdk/v1", () => mockSdk);
const Component: typeof import("@/plugins/graylog/Graylog.query").default = require("@/plugins/graylog/Graylog.query").default;
let container: HTMLDivElement;
let root: Root;
let submitted: Values;

/** Supply controlled state like the Query External banner. */
function Form({ operation = "op1", initial = {} }: { operation?: string; initial?: Values }) {
	const [params, setParams] = useState<Values>(initial);
	const [query, setQuery] = useState("source:host");
	const [[file, id], setMapping] = useState<[string?, string?]>([]);
	submitted = params;
	return <Component operationId={operation} customParameters={params} onCustomParametersChange={setParams}
		queryText={query} onQueryTextChange={setQuery} queryField={<textarea readOnly value={query} />}
		registerQuerySuccessHandler={registerQuerySuccessHandler}
		mappingFile={file} mappingId={id} onMappingChange={(nextFile, nextId) => setMapping([nextFile, nextId])}
		hasInlineMapping={false} mappingFiles={[{ name: "customer.json", mappings: ["first", "second"] }]}
		onValidityChange={onValidityChange} />;
}

beforeEach(async () => {
	jest.clearAllMocks();
	stored.clear();
	read.mockImplementation(async (key) => stored.get(key));
	general.user.id = "alice";
	general.server = "server-one";
	container = document.body.appendChild(document.createElement("div"));
	root = createRoot(container);
	api.mockResolvedValue({
		page: 1, total: 51, per_page: 50,
		streams: [{ id: "one", title: "First" }, { id: "two", title: "Second", disabled: true }],
	});
	await act(async () => root.render(<Form />));
});

afterEach(() => {
	act(() => root.unmount());
	expect(onSuccess).toBeUndefined();
	container.remove();
});

/** Select one or more options with a browser change event. */
function select(control: HTMLSelectElement, ...values: string[]) {
	act(() => {
		for (const option of Array.from(control.options)) option.selected = values.includes(option.value);
		control.dispatchEvent(new Event("change", { bubbles: true }));
	});
}

/** Click a visible form action by its locale key or query text. */
async function click(label: string) {
	const button = Array.from(container.querySelectorAll("button")).find((item) => item.textContent === label);
	expect(button).toBeDefined();
	await act(async () => button!.click());
}

it("registers the core form for the Graylog external query editor", () => {
	expect(manifest).toMatchObject({
		backend_plugin: "query_graylog",
		type: ["query-external-parameters"],
		requires_ui_api: { major: 1, minor: 2 },
		renders_query_field: true,
	});
	expect(container.querySelectorAll("textarea")).toHaveLength(1);
});

it("starts global, discovers automatically and keeps selections and mappings across pages", async () => {
	const [stream, , mappingFile, mappingId] = container.querySelectorAll("select");
	expect(triggers.mock.calls.slice(0, 4).map(([props]) => props["data-no-icon"])).toEqual([true, true, true, true]);
	expect(submitted.stream_ids).toEqual([]);
	expect(onValidityChange.mock.calls.at(-1)).toEqual([true]);
	expect(mappingFile.value).toBe("query_graylog.json");
	expect(mappingId.value).toBe("default");
	const [path, { query }] = api.mock.calls[0];
	expect(path).toBe("/graylog/streams");
	expect(query).toEqual({ operation_id: "op1", page: 1, per_page: 50, query: "" });
	expect(stream.options[1].textContent).toContain("graylog.paused");
	select(stream, "one");
	select(mappingFile, "customer.json");
	select(mappingId, "second");
	api.mockResolvedValueOnce({ page: 2, total: 51, per_page: 50, streams: [{ id: "three", title: "Third" }] });
	await click("graylog.next");
	expect(stream.options[0].textContent).toBe("First");
	select(stream, "one", "three");
	expect(submitted.stream_ids).toEqual(["one", "three"]);
	api.mockResolvedValueOnce(undefined);
	await click("graylog.search");
	expect(container.querySelector("[role=alert]")?.textContent?.trim()).toBe("graylog.discoveryFailed");
	expect(submitted.stream_ids).toEqual(["one", "three"]);
	await click("graylog.retry");
	expect(container.querySelector("[role=alert]")).toBeNull();
	select(stream, "three");
	expect(submitted.stream_ids).toEqual(["three"]);
	await click("graylog.clearStreams");
	expect(submitted.stream_ids).toEqual([]);
	expect(mappingFile.value).toBe("customer.json");
	expect(mappingId.value).toBe("second");
});

it("freezes preset dates on preview return and validates custom local dates", async () => {
	const duration = () => {
		const range = submitted.timerange as { from: string; to: string };
		expect(range.from.endsWith("Z")).toBe(true);
		return (Date.parse(range.to) - Date.parse(range.from)) / 60000;
	};
	expect(duration()).toBe(1440);
	const preset = container.querySelectorAll("select")[1];
	for (const [key, minutes] of [["last15m", 15], ["lastHour", 60], ["lastWeek", 10080]] as const) {
		select(preset, key);
		expect(duration()).toBe(minutes);
	}
	const previous = submitted;
	await act(async () => root.render(<Form key="back" initial={previous} />));
	expect(submitted.timerange).toEqual(previous.timerange);
	expect(container.querySelectorAll("select")[1].value).toBe("custom");
	const [from, to] = container.querySelectorAll<HTMLInputElement>("input[type=datetime-local]");
	act(() => {
		Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")?.set?.call(from, to.value);
		from.dispatchEvent(new Event("input", { bubbles: true }));
	});
	expect(onValidityChange.mock.calls.at(-1)).toEqual([false]);
	expect(from.getAttribute("aria-invalid")).toBe("true");
});

it("stores only the ten most recent distinct texts and restores text alone", async () => {
	for (let n = 0; n <= 10; n++) await onSuccess!(`source:${n}`, "preview");
	await onSuccess!("source:2", "run");
	const list = Array.from(stored.values())[0];
	expect(list).toHaveLength(10);
	expect(list.slice(0, 2)).toEqual(["source:2", "source:10"]);
	expect(list).not.toContain("source:0");
	select(container.querySelector("select")!, "one");
	const previous = submitted;
	await click("graylog.history");
	await click("source:2");
	expect(container.querySelector("textarea")?.value).toBe("source:2");
	expect(submitted).toEqual(previous);
	await click("graylog.history");
	await click("graylog.clearHistory");
	expect(stored.size).toBe(0);
});

it("isolates history by operation, user and server and tolerates blocked storage", async () => {
	await onSuccess!("secret text", "preview");
	await click("graylog.history");
	expect(container.textContent).toContain("secret text");
	await act(async () => root.render(<Form operation="other" />));
	expect(container.textContent).not.toContain("secret text");
	general.user.id = "bob";
	await act(async () => root.render(<Form />));
	expect(container.textContent).not.toContain("secret text");
	general.user.id = "alice";
	general.server = "server-two";
	await act(async () => root.render(<Form />));
	expect(container.textContent).not.toContain("secret text");
	read.mockRejectedValueOnce(new Error("blocked"));
	await click("graylog.history");
	await click("graylog.history");
	expect(container.textContent).toContain("graylog.historyUnavailable");
	expect(onValidityChange.mock.calls.at(-1)).toEqual([true]);
});
