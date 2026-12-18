import { GulpDataset } from "@/class/Info";
import { Application } from "@/context/Application.context";
import { Banner as UIBanner } from "@/ui/Banner";
import { Select } from "@/ui/Select";
import { Icon } from "@/ui/Icon";
import { Dispatch, SetStateAction, useCallback, useContext, useId, useRef, useState } from "react";
import s from "./styles/QueryExternalBanner.module.css";
import { Label } from "@/ui/Label";
import { Input } from "@/ui/Input";
import { Preview } from "./Preview.banner";
import { SelectFiles } from "./SelectFiles.banner";
import { Button } from "@/ui/Button";
import { Stack } from "@/ui/Stack";
import { Textarea } from "@/ui/Textarea";
import { toast } from "sonner";
import { AdvancedPluginParams } from "@/components/AdvancedPluginParams";
import { Locale } from "@/locales";
import { CustomParameters } from "@/components/CustomParameters";
import { Extension } from "@/context/Extension.context";
import { Mapping } from "@/entities/Mapping";
import type { QueryExternalParameterProps, QueryExternalSuccessHandler } from "@/plugin-api/v1";

type PluginParams = Record<string, unknown> & {
	mapping_parameters?: {
		mapping_file?: string;
		mapping_id?: string;
		mappings?: unknown;
		[key: string]: unknown;
	};
};

type AdvancedParams = PluginParams & {
	method?: string;
	mapping?: string;
	custom_parameters?: CustomParameters.ValueMap;
};

/** Convert fields emitted by the shared advanced editor to the external query schema. */
function externalPluginParams(params: AdvancedParams): PluginParams {
	const { method, mapping, mappings, additional_mapping_files, additional_mappings,
		offset, sigma_mappings, ...body } = params;
	if (typeof offset === "number") body.timestamp_offset_msec = offset;
	const additionalFiles = typeof additional_mapping_files === "string"
		? additional_mapping_files.split(",").map((pair) => pair.trim().split("/").map((item) => item.trim()))
			.filter((pair) => pair.length === 2 && pair.every(Boolean))
		: additional_mapping_files;
	if (method || mapping || mappings || additionalFiles || additional_mappings || sigma_mappings) {
		body.mapping_parameters = {
			...body.mapping_parameters,
			mapping_file: method, mapping_id: mapping, mappings,
			additional_mapping_files: additionalFiles, additional_mappings, sigma_mappings,
		};
	}
	return body;
}

/** Build custom fields from the selected backend plugin's defaults. */
function pluginDefaults(plugin?: GulpDataset.PluginList.Interface): CustomParameters.ValueMap {
	return Object.fromEntries((plugin?.custom_parameters ?? []).map(
		(parameter) => [parameter.name, parameter.default_value ?? null],
	));
}

function formatQueryOptions(options: Record<string, unknown>): string {
	return Object.keys(options).length ? JSON.stringify(options, null, 2) : "";
}

export namespace QueryExternal {
	const PluginSelection = ({
		options,
		selectedOption,
		onSelect,
	}: {
		options: GulpDataset.PluginList.Interface[];
		selectedOption: GulpDataset.PluginList.Interface | null;
		onSelect: (name: string) => void;
	}) => {
		const { t } = Locale.use();
		return (
			<Select.Root
				value={selectedOption?.filename}
				onValueChange={onSelect}
			>
				<Select.Trigger>
					<Icon name="Puzzle" />
					{selectedOption
						? selectedOption.display_name
						: t("queryExternal.selectPlugin")}
				</Select.Trigger>
				<Select.Content>
					{options.map((option) => (
						<Select.Item
							key={option.filename}
							value={option.filename}
						>
							<Icon name="Puzzle" />
							{option.display_name}
						</Select.Item>
					))}
				</Select.Content>
			</Select.Root>
		);
	};

	export const DynamicRequestBuilder = ({
		selectedOption,
		params,
		setParams,
		onValidityChange,
	}: {
		selectedOption: GulpDataset.PluginList.Interface | null;
		params: CustomParameters.ValueMap;
		setParams: Dispatch<SetStateAction<CustomParameters.ValueMap>>;
		onValidityChange?: (isValid: boolean) => void;
	}) => {
		if (!selectedOption) return null;

		return (
			<CustomParameters.Editor
				plugin={selectedOption}
				customParameters={params}
				setCustomParameters={setParams}
				onValidityChange={onValidityChange}
			/>
		);
	};

	export namespace Banner {
		export interface Props extends UIBanner.Props {
			preselectedOption?: GulpDataset.PluginList.Interface;
			preparams?: CustomParameters.ValueMap;
			prePluginParams?: PluginParams;
			preQ?: unknown;
			preQOptions?: Record<string, unknown>;
		}
	}

	/** Render the external query form with an optional plugin-owned parameter panel. */
	export const Banner = ({
		preselectedOption,
		preparams,
		prePluginParams,
		preQ,
		preQOptions,
		...props
	}: QueryExternal.Banner.Props) => {
		const { Info, spawnBanner, app } = Application.use();
		const extensionContext = useContext(Extension.Context);
		const { t } = Locale.use();
		const options = app.target.plugins.filter((plugin) => plugin.type.includes("external"));
		const [selectedOption, setSelectedOption] = useState(
			preselectedOption ?? null,
		);
		const [loading, setLoading] = useState<number>(0);
		const [params, setParams] = useState<CustomParameters.ValueMap>(() => preparams ?? pluginDefaults(preselectedOption));
		const initialLimitOnly = preselectedOption?.data?.query_options_mode === "total_limit";
		const [qOptions, setQOptions] = useState(() => initialLimitOnly ? {} : preQOptions ?? {});
		const [totalLimitText, setTotalLimitText] = useState(() =>
			initialLimitOnly && typeof preQOptions?.total_limit === "number"
				? String(preQOptions.total_limit)
				: "",
		);
		const limitHintId = useId();
		const [qText, setQText] = useState(
			typeof preQ === "string" ? preQ : preQ ? JSON.stringify(preQ, null, 2) : "",
		);
		const [qOptionsText, setQOptionsText] = useState(() => formatQueryOptions(qOptions));
		const [showAdvanced, setShowAdvanced] = useState(false);
		const [pluginParams, setPluginParams] = useState<PluginParams>(prePluginParams ?? {});

		const [failedPanel, setFailedPanel] = useState<string>();
		const [readyPanel, setReadyPanel] = useState<string>();
		const operationId = app.target.operations.find((operation) => operation.selected)?.id;
		const panel = selectedOption && operationId && extensionContext
			? Extension.getQueryExternalParameters(extensionContext.extensions, selectedOption.filename)
			: undefined;
		const panelKey = panel && operationId ? `${panel.filename}:${operationId}` : undefined;
		const activePanel = panelKey && panelKey !== failedPanel ? panel : undefined;
		const mapping = pluginParams.mapping_parameters ?? {};
		const limitOnly = selectedOption?.data?.query_options_mode === "total_limit";
		const limitText = totalLimitText.trim();
		const totalLimit = limitText === "" ? undefined : Number(limitText);
		const validLimit = totalLimit === undefined || (/^\d+$/.test(limitText) && Number.isSafeInteger(totalLimit));
		const query = qText.trim();
		const showQuery = Boolean(activePanel) || limitOnly;
		const queryReady = Boolean(
			selectedOption && !loading && (!showQuery || query)
			&& (!limitOnly || validLimit) && (!activePanel || readyPanel === panelKey),
		);

		const reportValidity = useCallback((valid: boolean) => {
			setReadyPanel(valid ? panelKey : undefined);
		}, [panelKey]);

		const changeMapping = useCallback((file: string, id: string) => {
			setPluginParams((previous) => {
				const { mappings: _inlineMapping, ...otherMappings } = previous.mapping_parameters ?? {};
				return { ...previous, mapping_parameters: { ...otherMappings, mapping_file: file, mapping_id: id } };
			});
		}, []);

		const queryField = (
			<Stack dir="column" gap={8} ai="stretch">
				<Label htmlFor="external-query-text" value={t("queryExternal.queryJson")} />
				<Textarea
					id="external-query-text"
					value={qText}
					onChange={(event) => setQText(event.target.value)}
					className={s.jsonInput}
				/>
			</Stack>
		);
		const successHandler = useRef<QueryExternalSuccessHandler | undefined>(undefined);
		/** Register one completion listener and return cleanup for the panel's effect. */
		const registerQuerySuccessHandler = useCallback((handler: QueryExternalSuccessHandler) => {
			successHandler.current = handler;
			return () => {
				if (successHandler.current === handler) successHandler.current = undefined;
			};
		}, []);
		const panelProps: QueryExternalParameterProps | undefined = activePanel && operationId ? {
			operationId,
			queryText: qText,
			onQueryTextChange: setQText,
			queryField: activePanel.renders_query_field ? queryField : undefined,
			registerQuerySuccessHandler,
			customParameters: params,
			onCustomParametersChange: setParams,
			mappingFile: mapping.mapping_file,
			mappingId: mapping.mapping_id,
			hasInlineMapping: Boolean(mapping.mappings),
			mappingFiles: Mapping.Entity.files(app, selectedOption?.filename),
			onMappingChange: changeMapping,
			onValidityChange: reportValidity,
		} : undefined;

		/**
		 * Submit the query and refresh source counts after a successful import.
		 * @param preview Display matching documents without importing them.
		 * @returns Resolves after opening the result banner or reporting a failure.
		 */
		const handleQuery = async (preview = false) => {
			if (!queryReady || !selectedOption) return;
			const requestOptions = limitOnly
				? (totalLimit === undefined ? {} : { total_limit: totalLimit })
				: qOptions;
			const onSuccess = activePanel && successHandler.current;
			setLoading(preview ? 2 : 1);
			try {
				const result = await Info.query_external(
					selectedOption.filename,
					{ ...pluginParams, custom_parameters: params },
					preview,
					query,
					requestOptions,
				);
				if (onSuccess && onSuccess === successHandler.current) {
					// A panel's optional side effects must never change the request outcome.
					void Promise.resolve().then(() => onSuccess(query, preview ? "preview" : "run"))
						.catch(() => console.warn("External query completion handler failed"));
				}
				if (result) {
					spawnBanner(
						<Preview.Banner
							total={result.total_hits || result.docs.length}
							fixed
							values={result.docs}
							back={() =>
								spawnBanner(
									<QueryExternal.Banner
										preparams={params}
										preselectedOption={selectedOption}
										preQ={qText}
										prePluginParams={pluginParams}
										preQOptions={requestOptions}
										{...props}
									/>,
								)
							}
						/>,
					);
					return;
				}

				const refreshed = await Info.sync({ fresh: true }).catch(() => undefined);
				if (refreshed) {
					toast.success(t("queryExternal.executed"), {
						description: t("queryExternal.selectNewSource"),
						icon: <Icon name="Check" />,
						richColors: true,
					});
				} else {
					toast.warning(t("queryExternal.executed"), {
						description: t("operationDetails.loadFailed"),
						richColors: true,
					});
				}

				spawnBanner(<SelectFiles.Banner />);
			} catch (error) {
				toast.error(t("queryExternal.failed"), {
					description: error instanceof Error && error.message ? error.message : undefined,
					icon: <Icon name="X" />,
					richColors: true,
				});
			} finally {
				setLoading(0);
			}
		};

		const updatePluginParams = ({ custom_parameters, ...next }: AdvancedParams) => {
			setPluginParams(externalPluginParams(next));
			if (custom_parameters) setParams(custom_parameters);
		};

		const applyQueryOptions = () => {
			try {
				const value = qOptionsText.trim();
				const parsed: unknown = value ? JSON.parse(value) : {};
				if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
					const options = parsed as Record<string, unknown>;
					setQOptions(options);
					setQOptionsText(value ? JSON.stringify(options, null, 2) : "");
					return;
				}
			} catch {
				// Restore the last valid options after an incomplete JSON edit.
			}
			setQOptionsText(formatQueryOptions(qOptions));
		};

		const done = (
			<Button
				icon="Check"
				loading={loading === 1}
				aria-disabled={!queryReady}
				onClick={() => handleQuery()}
				variant="glass"
			/>
		);

		const optionButton = (
			<Button
				icon="PreviewEye"
				variant="tertiary"
				loading={loading === 2}
				aria-disabled={!queryReady}
				onClick={() => handleQuery(true)}
			/>
		);

		const generic = <DynamicRequestBuilder selectedOption={selectedOption} params={params} setParams={setParams} />;
		return (
			<UIBanner
				title={t("queryExternal.title")}
				done={done}
				option={optionButton}
				{...props}
			>
				<PluginSelection
					options={options}
					selectedOption={selectedOption}
					onSelect={(name) => {
						const next = options.find((option) => option.filename === name);
						if (!next || next === selectedOption) return;
						setPluginParams({});
						setParams(pluginDefaults(next));
						setReadyPanel(undefined);
						setFailedPanel(undefined);
						setSelectedOption(next);
					}}
				/>
				{activePanel && panelProps ? (
					<Extension.Component
						key={panelKey}
						name={activePanel.filename}
						props={{ ...panelProps }}
						fallback={generic}
						onError={() => setFailedPanel(panelKey)}
					/>
				) : generic}
				{showQuery && !activePanel?.renders_query_field && queryField}
				{limitOnly && (
					<Stack dir="column" gap={6} ai="stretch">
						<Input
							label={t("queryExternal.totalLimit")}
							inputMode="numeric"
							value={totalLimitText}
							valid={validLimit}
							aria-invalid={!validLimit}
							aria-describedby={limitHintId}
							onChange={(event) => setTotalLimitText(event.target.value)}
						/>
						<span id={limitHintId} className={s.description}>
							{t(validLimit ? "queryExternal.totalLimitHint" : "queryExternal.totalLimitInvalid")}
						</span>
					</Stack>
				)}
				<AdvancedPluginParams
					plugin={selectedOption}
					pluginParams={{ ...pluginParams, custom_parameters: params }}
					updatePluginParams={updatePluginParams}
				/>
				{!limitOnly && (
					<Stack dir="column" className={s.wrapper} ai="stretch" gap={16}>
						<Button
							onClick={() => setShowAdvanced(!showAdvanced)}
							variant="tertiary"
							icon={showAdvanced ? "ChevronUp" : "ChevronDown"}
						>
							{t("queryExternal.advancedOptions")}
						</Button>
						{showAdvanced && (
							<>
								{!showQuery && queryField}
								<Stack dir="column" gap={8} ai="stretch">
									<Label value={t("queryExternal.queryOptionsJson")} />
									<Textarea
										value={qOptionsText}
										onChange={(event) => setQOptionsText(event.target.value)}
										onBlur={applyQueryOptions}
										placeholder='{"limit": 1000, "fields": ["@timestamp", "event.id"]}'
										className={s.jsonInput}
									/>
									<span className={s.description}>
										{t("queryExternal.queryOptionsHint")}
									</span>
								</Stack>
							</>
						)}
					</Stack>
				)}
				<p className={s.hint}>
					{t("queryExternal.requiredParams")} <Icon name="Asterisk" />
				</p>
			</UIBanner>
		);
	};
}
