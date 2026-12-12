export function isTransient(error: unknown): boolean {
  const value = error as {
    name?: string;
    code?: string | number;
    errorLabels?: string[];
  };
  return (
    !!value?.errorLabels?.includes('RetryableWriteError') ||
    [
      'MongoNetworkError',
      'MongoNetworkTimeoutError',
      'MongoServerSelectionError',
      'MongoWriteConcernError',
      'MongoOperationTimeoutError',
      'MongoPoolClearedError',
    ].includes(value?.name ?? '') ||
    [
      'ECONNRESET',
      'ECONNREFUSED',
      'ETIMEDOUT',
      'EAI_AGAIN',
      'ENOTFOUND',
      6,
      7,
      50,
      64,
      89,
      91,
      112,
      189,
      262,
      9001,
      10107,
      11600,
      11602,
      13435,
      13436,
    ].includes(value?.code ?? '')
  );
}
