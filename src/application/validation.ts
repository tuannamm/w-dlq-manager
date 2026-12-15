import { DlqError } from '../domain/message';
import { isISO8601 } from 'class-validator';
import type { Filter, ListInput } from './ports';

export function invalid(message: string): never {
  throw new DlqError(422, 'VALIDATION_ERROR', message);
}
export function object(input: unknown): Record<string, unknown> {
  if (!input || typeof input !== 'object' || Array.isArray(input))
    return invalid('Input must be an object');
  return input as Record<string, unknown>;
}
export function identifier(value: unknown): string {
  if (typeof value !== 'string' || !/^[a-f0-9]{64}$/.test(value))
    return invalid('Invalid identifier');
  return value;
}
export function ids(value: unknown): string[] {
  if (!Array.isArray(value) || value.length < 1 || value.length > 100)
    return invalid('ids must contain 1 to 100 identifiers');
  return [...new Set(value.map(identifier))];
}
export function filterInput(value: unknown, list = false): ListInput {
  const input = object(value);
  const allowed = [
    'dlq',
    'sourceQueue',
    'type',
    'from',
    'to',
    ...(list ? ['status', 'limit', 'cursor'] : []),
  ];
  if (Object.keys(input).some((key) => !allowed.includes(key)))
    invalid('Unknown filter field');
  const result: Record<string, any> = {};
  for (const [key, item] of Object.entries(input)) {
    if (item === undefined) continue;
    if (key === 'limit') {
      const limit = typeof item === 'string' && /^\d+$/.test(item) ? Number(item) : item;
      if (typeof limit !== 'number' || !Number.isInteger(limit) || limit < 1 || limit > 100)
        invalid('limit must be 1 to 100');
      result[key] = limit;
      continue;
    } else if (
      typeof item !== 'string' ||
      !item.trim() ||
      item.length > (key === 'cursor' ? 4096 : 255)
    )
      invalid(`Invalid ${key}`);
    if (
      (key === 'from' || key === 'to') &&
      (typeof item !== 'string' ||
        !item.includes('T') ||
        !isISO8601(item, { strict: true, strictSeparator: true }) ||
        !Number.isFinite(Date.parse(item)))
    )
      invalid(`Invalid ${key}`);
    if (
      key === 'status' &&
      !['parked', 'redriving', 'redriven', 'discarded', 'exhausted'].includes(
        String(item),
      )
    )
      invalid('Invalid status');
    result[key] = item;
  }
  if (
    result.from &&
    result.to &&
    Date.parse(result.from) > Date.parse(result.to)
  )
    invalid('from must precede to');
  return result as Filter;
}
