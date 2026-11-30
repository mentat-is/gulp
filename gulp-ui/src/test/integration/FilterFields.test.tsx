import { act, type ReactNode, type ButtonHTMLAttributes } from "react";
import { createRoot, type Root } from "react-dom/client";
import type { App } from "@/entities/App";
import type { Source } from "@/entities/Source";
import { FilterFileBanner } from "@/banners/FilterFile.banner";

(globalThis as typeof globalThis & { IS_REACT_ACT_ENVIRONMENT: boolean; }).IS_REACT_ACT_ENVIRONMENT = true;
let mockPicker: Source.Select.Multi.Props;
let mockCached: Record<string, string> | null;
let mockTypes: Record<string, string>;
let mockFinish: (value: Record<string, string>) => void;
const mockCalls: string[] = [];
const mockSources = [{ id: "cached", operation_id: "op", settings: { offset: 0 } },
{ id: "slow", operation_id: "op", settings: { offset: 0 } }] as Source.Type[];
const mockApp = { target: { files: mockSources }, timeline: { frame: { min: 0, max: 10 } } } as App.Type;
const mockInfo = {
	getQuery: () => undefined,
	getLastQueries: async () => [],
	source_fields_cached: async (sources: Source.Type[]) => sources.map((source) => source.id === "cached" ? mockCached : null),
	source_fields: async (source: Source.Type): Promise<Record<string, string>> => {
		mockCalls.push(source.id);
		return new Promise((resolve) => { mockFinish = resolve; });
	},
};
jest.mock("@/context/Application.context", () => ({ Application: { use: () => ({ app: mockApp, Info: mockInfo }) } }));
jest.mock("@/locales", () => ({ Locale: { use: () => ({ t: (key: string) => key }) } }));
jest.mock("@/ui/utils", () => ({ fws: {}, cn: (...values: unknown[]) => values.filter(Boolean).join(" ") }));
jest.mock("@/entities/addon/Internal", () => ({
	Internal: {
		Settings: { server: "server" }, Transformator: { toNanos: (value: number) => BigInt(value) },
	}
}));
jest.mock("@/entities/Filter", () => ({
	Filter: {
		Entity: {
			/** Records types used by actual filter query generation. */
			query: ({ fieldTypeMap }: { fieldTypeMap?: Record<string, string>; }) => { mockTypes = fieldTypeMap ?? {}; return {}; },
		}
	}
}));
jest.mock("@/entities/Source", () => ({
	Source: {
		Entity: { id: (_app: App.Type, id: string) => mockSources.find((source) => source.id === id) },
		Select: { Multi: (props: Source.Select.Multi.Props) => { mockPicker = props; return null; } },
	}
}));
jest.mock("@/entities/Operation", () => ({ Operation: {} }));
jest.mock("@/entities/Doc", () => ({ Doc: {} }));
jest.mock("@/banners/Preview.banner", () => ({ Preview: {} }));
jest.mock("@/components/QueriesHistory", () => ({ QueriesHistory: () => null }));
jest.mock("@/ui/Banner", () => ({ Banner: ({ children, done }: { children: ReactNode; done: ReactNode; }) => <div>{children}{done}</div> }));
jest.mock("@/ui/Stack", () => ({ Stack: ({ children }: { children: ReactNode; }) => <div>{children}</div> }));
jest.mock("@/ui/Button", () => ({ Button: ({ children, icon, loading, variant, ...props }: ButtonHTMLAttributes<HTMLButtonElement> & { icon?: string; loading?: boolean; variant?: string; }) => <button {...props}>{children ?? icon}</button> }));
jest.mock("@/ui/Tooltip", () => ({ TooltipProvider: ({ children }: { children: ReactNode; }) => children }));
jest.mock("@/ui/Tabs", () => ({
	Tabs: ({ children }: { children: ReactNode; }) => children,
	TabsList: () => null, TabsTrigger: () => null, TabsContent: ({ children }: { children: ReactNode; }) => children
}));
jest.mock("@/ui/Icon", () => ({ Icon: () => null }));
jest.mock("@/ui/Checkbox", () => ({ Checkbox: () => null }));
jest.mock("@/ui/Label", () => ({ Label: () => null }));
jest.mock("@/ui/Textarea", () => ({ Textarea: () => null }));
jest.mock("@/components/QueryBuilder", () => ({
	OpenSearchQueryBuilder: {
		Preview: () => null,
		Query: {
			String: () => null, Add: () => null,
			Filters: ({ keys }: { keys: string[]; }) => <output>{keys.join(",")}</output>
		},
	}
}));

/** Flushes batch cache reads and filter/query updates. */
async function flushFilter(): Promise<void> { await act(async () => { for (let i = 0;i < 20;i += 1) await Promise.resolve(); }); }

describe("Apply Filters progressive fields", () => {
	let root: Root;
	let container: HTMLDivElement;
	beforeEach(() => {
		mockCalls.length = 0; mockCached = { "event.code": "keyword" }; mockTypes = {};
		container = document.createElement("div"); document.body.appendChild(container); root = createRoot(container);
	});
	afterEach(() => { act(() => root.unmount()); container.remove(); });

	it("loads field types even with initKeys and publishes a slow source separately", async () => {
		act(() => root.render(<FilterFileBanner sources={mockSources} keys={["event.code"]} />));
		await flushFilter();
		expect(container.querySelector("output")?.textContent).toBe("event.code");
		expect(mockTypes).toEqual({ "event.code": "keyword" });
		expect(mockCalls).toEqual(["slow"]);
		mockFinish({ "source.ip": "ip" });
		await flushFilter();
		expect(container.querySelector("output")?.textContent).toBe("event.code,source.ip");
		expect(mockTypes).toEqual({ "event.code": "keyword", "source.ip": "ip" });
	});

	it("drops fields outside the new scope and disables applying an empty selection", async () => {
		act(() => root.render(<FilterFileBanner sources={[mockSources[0]]} keys={["event.code"]} />));
		await flushFilter();
		act(() => mockPicker.setSelected([mockSources[1].id]));
		await flushFilter();
		expect(container.querySelector("output")?.textContent).toBe("");
		mockFinish({ "source.ip": "ip" });
		await flushFilter();
		expect(container.querySelector("output")?.textContent).toBe("source.ip");
		act(() => mockPicker.setSelected([]));
		await flushFilter();
		expect(container.querySelector("output")?.textContent).toBe("");
		const apply = [...container.querySelectorAll("button")].find((button) => button.textContent === "Check");
		expect(apply?.disabled).toBe(true);
	});
});
