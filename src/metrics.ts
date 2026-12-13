import { meter } from '@lib-infrastructure/observability';
import { MongoDlqStore } from './infrastructure/persistence/mongo-dlq.store';

export class DlqMetrics {
  private readonly gauge = meter('w-dlq-manager').createObservableGauge('pm_dlq_messages');
  private lastQuery = 0;
  private rows: { dlq: string; parked: number; redriving: number; exhausted: number }[] = [];
  private readonly collect = async (result: { observe(value: number, attributes: Record<string, string>): void }) => {
    if (Date.now() - this.lastQuery >= 30_000) {
      this.lastQuery = Date.now();
      try { this.rows = await this.store.summary(true) as typeof this.rows; } catch { this.rows = []; }
    }
    const totals = new Map<string, number>();
    for (const row of this.rows) for (const status of ['parked', 'redriving', 'exhausted'] as const) {
      const key = JSON.stringify([row.dlq, status]);
      totals.set(key, (totals.get(key) ?? 0) + row[status]);
    }
    for (const [key, value] of totals) {
      const [dlq, status] = JSON.parse(key) as [string, string];
      result.observe(value, { dlq, status });
    }
  };
  constructor(private readonly store: MongoDlqStore) { this.gauge.addCallback(this.collect); }
  onModuleDestroy() { this.gauge.removeCallback(this.collect); }
}
