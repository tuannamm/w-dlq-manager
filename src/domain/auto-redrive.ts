import type { ParkedMessage } from './message';

export interface AutoRedrivePolicy {
  enabled: boolean;
  delaysMs: number[];
  exclude: string[];
  scanIntervalMs: number;
}
export const DEFAULT_AUTO_REDRIVE: AutoRedrivePolicy = {
  enabled: true,
  delaysMs: [600000, 3600000, 21600000],
  exclude: [],
  scanIntervalMs: 60000,
};
export const AUTO_REDRIVE_ACTOR = { userId: 'system:auto-redrive' };

export function scheduleAutoRedrive(
  message: ParkedMessage,
  previous: ParkedMessage | undefined,
  policy: AutoRedrivePolicy,
): ParkedMessage {
  // shortcut: messages without messageId have a per-document budget; require publisher IDs for chain-wide limits.
  const autoRedriveCount =
    previous?.autoRedriveCount ?? message.autoRedriveCount ?? 0;
  const exhausted = autoRedriveCount >= policy.delaysMs.length;
  const scheduled =
    !exhausted &&
    policy.enabled &&
    !policy.exclude.includes(message.sourceQueue) &&
    !policy.exclude.includes(message.dlq);
  return {
    ...message,
    previousId: previous?.id ?? message.previousId,
    autoRedriveCount,
    status: exhausted ? 'exhausted' : 'parked',
    nextAutoRedriveAt: scheduled
      ? new Date(message.parkedAt.getTime() + policy.delaysMs[autoRedriveCount])
      : null,
  };
}
