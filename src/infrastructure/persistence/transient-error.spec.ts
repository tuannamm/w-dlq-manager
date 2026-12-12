import { isTransient } from './transient-error';

describe('parking failure classification', () => {
  it.each([
    { code: 'ECONNRESET' },
    { code: 'ETIMEDOUT' },
    { name: 'MongoNetworkError' },
    { name: 'MongoOperationTimeoutError' },
    { code: 112 },
    ...[10107, 13435, 13436, 189, 91, 11600, 11602].map((code) => ({ code })),
    { code: 121, errorLabels: ['RetryableWriteError'] },
  ])('retries a transient error with a delayed nack: %j', (error) => {
    expect(isTransient(error)).toBe(true);
  });
  it.each([
    { code: 'ERR_OUT_OF_RANGE' },
    { code: 121 },
    { name: 'BSONError' },
    new TypeError('invalid metadata'),
  ])('parks permanent failures instead of requeueing: %j', (error) => {
    expect(isTransient(error)).toBe(false);
  });
});
