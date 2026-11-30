import type { SourceFieldsMetadata } from "@/hooks/useSourceFields";
import { Locale } from "@/locales";
import { Button } from "@/ui/Button";
import { Stack } from "@/ui/Stack";

/** Shows source-local metadata progress without disabling usable fields. */
export function SourceFieldsStatus({ metadata }: { metadata: SourceFieldsMetadata; }): React.ReactElement | null {
	const { t } = Locale.use();
	if (metadata.total === 0) return null;
	return (
		<Stack dir="column" ai="stretch" gap={4} role="status" aria-live="polite">
			<small>{t("sourceFields.progress", { ready: metadata.ready, total: metadata.total })}</small>
			{metadata.pending > 0 ? <small>{t("sourceFields.pending", { count: metadata.pending })}</small> : null}
			{metadata.errors > 0 ? <small>{t("sourceFields.errors", { count: metadata.errors })}</small> : null}
			{metadata.pending + metadata.errors > 0 ? (
				<Button variant="secondary" onClick={metadata.retry}>{t("sourceFields.retry")}</Button>
			) : null}
		</Stack>
	);
}
