import { filterInput, ids, identifier } from './validation';
import { DlqError, requireParked } from '../domain/message';
import { rpcError } from '../presentation/dlq.controller';
import { parseGatewayInput } from '@lib-infrastructure/gateway-rpc/worker';
import { ListInput, MutationInput } from '../presentation/dlq.inputs';

describe('RPC input and filter validation', () => {
  it.each([
    null,
    [],
    { dlq: { $ne: null } },
    { unknown: 1 },
    { status: 'other' },
    { from: 'yesterday' },
    { from: '2026-02-31T00:00:00Z' },
    { from: '2026-02-01T00:00:00Z', to: '2026-01-01T00:00:00Z' },
    { limit: 101 },
    { limit: 0 },
    { cursor: 123 },
  ])('rejects malformed list input %j with 422', (input) => {
    expect(() => filterInput(input, true)).toThrow(DlqError);
    try {
      filterInput(input, true);
    } catch (error) {
      expect(rpcError(error).statusCode).toBe(422);
    }
  });
  it.each([1, 50, 100, '1', '50', '100'])('normalizes valid list limit %j', (limit) => {
    expect(filterInput({ limit }, true)).toEqual({ limit: Number(limit) });
  });
  it.each(['abc', '0', '101', '1.5', '', ' 50', '+1', '1e1'])('rejects invalid list limit %j', (limit) => {
    expect(() => filterInput({ limit }, true)).toThrow('limit must be 1 to 100');
  });
  it('normalizes a gateway query string through the RPC input', () => {
    expect(filterInput(parseGatewayInput(ListInput, { limit: '50' }), true)).toEqual({ limit: 50 });
  });
  it('allows only the fixed server-sort list contract and parked-only bulk filters', () => {
    expect(
      filterInput({ dlq: 'source.dlq', status: 'parked', limit: 10 }, true),
    ).toEqual({ dlq: 'source.dlq', status: 'parked', limit: 10 });
    expect(() => filterInput({ status: 'parked' })).toThrow();
    expect(() => filterInput({ sort: 'messageId' }, true)).toThrow();
  });
  it('rejects empty, oversized and malformed mutation IDs', () => {
    expect(() => ids([])).toThrow();
    expect(() => ids(Array(101).fill('a'.repeat(64)))).toThrow();
    expect(() => ids(['bad'])).toThrow();
    expect(() => identifier({ $ne: null })).toThrow();
    expect(ids(['a'.repeat(64), 'a'.repeat(64)])).toHaveLength(1);
  });
  it.each(['redriving', 'redriven', 'discarded'] as const)(
    'rejects mutation of %s with 409 INVALID_STATUS',
    (status) => {
      try {
        requireParked(status);
        throw new Error('expected rejection');
      } catch (error) {
        expect(rpcError(error)).toMatchObject({
          statusCode: 409,
          code: 'INVALID_STATUS',
        });
      }
    },
  );
  it('permits the parked transition and maps missing records to 404', () => {
    expect(() => requireParked('parked')).not.toThrow();
    expect(() => requireParked('exhausted')).not.toThrow();
    expect(filterInput({ status: 'exhausted' }, true)).toEqual({
      status: 'exhausted',
    });
    expect(
      rpcError(new DlqError(404, 'NOT_FOUND', 'Message not found')),
    ).toMatchObject({ statusCode: 404 });
  });
  it('handles gateway-reserved payload fields and rejects undeclared fields', () => {
    expect(
      parseGatewayInput(ListInput, {
        dlq: 'a.dlq',
        requestId: 'r',
        user: { sub: 'u', iss: 'test' },
      }),
    ).toMatchObject({ dlq: 'a.dlq' });
    expect(() =>
      parseGatewayInput(MutationInput, { ids: [], extra: 1 }),
    ).toThrow();
  });
});
