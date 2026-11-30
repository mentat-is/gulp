import { act, useState } from "react";
import type { ReactNode } from "react";
import { createRoot, type Root } from "react-dom/client";
import type { App } from "@/entities/App";
import { Source } from "@/entities/Source";

(globalThis as typeof globalThis & { IS_REACT_ACT_ENVIRONMENT: boolean; }).IS_REACT_ACT_ENVIRONMENT = true;
let mockApp: App.Type;
jest.mock("@/context/Application.context", () => {
	const ReactModule = require("react") as typeof import("react");
	return { Application: { Context: ReactModule.createContext({ currentDocument: globalThis.document }), use: () => ({ app: mockApp }) } };
});
jest.mock("@/locales", () => ({ Locale: { use: () => ({ t: (key: string) => key }) } }));
jest.mock("@/entities/Context", () => ({ Context: { Entity: { selected: (app: App.Type) => app.target.contexts } } }));
jest.mock("@/entities/Operation", () => ({ Operation: {} }));
jest.mock("@/entities/Doc", () => ({ Doc: {} }));
jest.mock("@/entities/Note", () => ({ Note: {} }));
jest.mock("@/entities/Request", () => ({ Request: {} }));
jest.mock("@/entities/Glyph", () => ({ Glyph: {} }));
jest.mock("@/entities/Color", () => ({ Color: {} }));
jest.mock("@/entities/addon/Parser", () => ({
	Parser: {
		use: (app: App.Type) => app.target.files,
		useUUID: (value: string) => value,
	}
}));
jest.mock("@/entities/addon/Internal", () => ({ Internal: { IconExtractor: { activate: () => () => "File" } } }));
jest.mock("@/class/Engine.dto", () => ({ Engine: {} }));
jest.mock("@/dto/Engine.dto", () => ({ enginesBase: [] }));
jest.mock("@/banners/FilterFile.banner", () => ({ FilterFileBanner: () => null }));
jest.mock("@/ui/utils", () => ({ cn: (...values: unknown[]) => values.filter(Boolean).join(" "), HASH_FUNCTIONS: {} }));
jest.mock("@/ui/Icon", () => ({ Icon: () => <span /> }));
jest.mock("@/ui/Banner", () => ({ Banner: () => null }));
jest.mock("@/ui/Button", () => ({ Button: () => null }));
jest.mock("@/ui/Color", () => ({ ColorPicker: () => null, ColorPickerTrigger: () => null, ColorPickerPopover: () => null }));
jest.mock("@/ui/Tooltip", () => ({ TooltipProvider: ({ children }: { children: ReactNode; }) => children }));

/** Holds exactly the same controlled selection contract used by Dashboard and Filters. */
function Picker() {
	const [selected, setSelected] = useState<Source.Id[]>(mockApp.target.files.map((source) => source.id));
	return <><Source.Select.Multi sources={mockApp.target.files} selected={selected} setSelected={setSelected} />
		<output>{JSON.stringify(selected)}</output></>;
}

/** Clicks a visible source option in the real shared selector. */
function clickOption(text: string): void {
	const option = [...document.querySelectorAll<HTMLElement>("[role='option']")].find((item) => item.textContent === text);
	if (!option) throw new Error(`Missing source option: ${text}`);
	act(() => option.click());
}

describe("shared source selector integration", () => {
	let root: Root;
	let container: HTMLDivElement;
	beforeEach(() => {
		mockApp = {
			target: {
				files: [{ id: "a", name: "Source A", context_id: "context", selected: true },
				{ id: "b", name: "Source B", context_id: "context", selected: true }],
				contexts: [{ id: "context", name: "Context", selected: true }],
			}, timeline: {}
		} as unknown as App.Type;
		container = document.createElement("div"); document.body.appendChild(container);
		root = createRoot(container);
		act(() => root.render(<Picker />));
		act(() => container.querySelector("[role='combobox']")!.dispatchEvent(new KeyboardEvent("keydown", { key: "ArrowDown", bubbles: true })));
	});
	afterEach(() => { act(() => root.unmount()); container.remove(); });

	it("supports deselect/select all and deselecting the last individual source", () => {
		clickOption("common.deselectAll");
		expect(container.querySelector("output")?.textContent).toBe("[]");
		clickOption("common.selectAll");
		expect(container.querySelector("output")?.textContent).toBe('["a","b"]');
		clickOption("Source A");
		expect(container.querySelector("output")?.textContent).toBe('["b"]');
		clickOption("Source B");
		expect(container.querySelector("output")?.textContent).toBe("[]");
	});

	it("toggles the full context and keeps its indeterminate state", () => {
		const contextCheckbox = document.querySelector("[role='group'] [role='checkbox']") as HTMLButtonElement;
		act(() => contextCheckbox.click());
		expect(container.querySelector("output")?.textContent).toBe("[]");
		clickOption("Source A");
		expect(contextCheckbox.getAttribute("data-state")).toBe("indeterminate");
		act(() => contextCheckbox.click());
		expect(container.querySelector("output")?.textContent).toBe('["a","b"]');
	});
});
