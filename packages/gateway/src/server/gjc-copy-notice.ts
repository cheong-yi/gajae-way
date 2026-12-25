import type { ChatMessagePayload, OriginRef } from "@gajae-gateway/protocol";
import { buildDeliveryPayload, type DeliveryService } from "../delivery/delivery";
import type { Store } from "../store";

const LAST_NOTICE_KEY = "gjc_copy_notice";

/**
 * Persists one owner notice when `line` differs from the last one the owner was sent. The
 * line and its delivery commit together, so a restart with the same copy sends nothing.
 * Without an owner nothing is recorded, and the notice goes out once an owner is configured.
 */
export function prepareGjcCopyNotice(
	database: Store,
	delivery: DeliveryService,
	owner: OriginRef | undefined,
	line: string,
): ChatMessagePayload | undefined {
	if (owner === undefined) return undefined;
	return database.transaction((tx) => {
		if (database.core.metaGet(LAST_NOTICE_KEY) === line) return undefined;
		const deliveryId = `gw-g-${crypto.randomUUID()}`;
		const payload = buildDeliveryPayload(deliveryId, owner, `[operator notice] ${line}`, deliveryId, undefined, false);
		if (!payload || !delivery.persistInTransaction(tx, payload)) return undefined;
		database.core.metaSet(LAST_NOTICE_KEY, line);
		return payload;
	});
}
