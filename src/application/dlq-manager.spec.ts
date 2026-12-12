import { DlqManager } from './dlq-manager';
import { DlqStore, RedrivePublisher } from './ports';
import { DlqError, type ParkedMessage } from '../domain/message';

describe('redrive status transitions', () => {
  const id = 'a'.repeat(64);
  let message: ParkedMessage;
  let store: DlqStore;
  let publisher: RedrivePublisher;
  let manager: DlqManager;
  beforeEach(() => {
    message = {
      id,
      status: 'parked',
      redriveCount: 0,
      history: [],
    } as unknown as ParkedMessage;
    store = {
      get: jest.fn(async () => ({ ...message })),
      claimRedrive: jest.fn(
        async (_id, from, before, token, leaseUntil, entries) => {
          if (
            message.status !== from ||
            (from === 'redriving' &&
              ((message.lastRedriveAttemptAt &&
                message.lastRedriveAttemptAt > before) ||
                (message.redriveLeaseUntil &&
                  message.redriveLeaseUntil > new Date())))
          )
            return null;
          message = {
            ...message,
            status: 'redriving',
            redriveClaim: token,
            redriveLeaseUntil: leaseUntil,
            lastRedriveAttemptAt: new Date(),
            history: [...message.history, ...entries],
          };
          return { ...message };
        },
      ),
      settleRedrive: jest.fn(async (_id, token, succeeded) => {
        if (message.redriveClaim !== token) return;
        delete message.redriveClaim;
        delete message.redriveLeaseUntil;
        if (succeeded)
          message = {
            ...message,
            status: 'redriven',
            resolvedAt: new Date(),
            redriveCount: message.redriveCount + 1,
          };
      }),
      recovering: async function* () {
        if (message.status === 'redriving') yield { ...message };
      },
      pendingJobs: jest.fn(async () => []),
      autoCandidates: async function* () {},
    } as unknown as DlqStore;
    publisher = { publish: jest.fn(async () => undefined) };
    manager = new DlqManager(store, publisher);
  });
  it('persists redriving before publish and resolves only after confirm', async () => {
    (publisher.publish as jest.Mock).mockImplementation(async () => {
      expect(message.status).toBe('redriving');
      expect(message.resolvedAt).toBeUndefined();
    });
    await manager.redrive(id, { userId: 'admin' });
    expect(message).toMatchObject({
      status: 'redriven',
      redriveCount: 1,
      resolvedAt: expect.any(Date),
    });
  });
  it('keeps uncertain publishes recoverable and retries them on startup', async () => {
    (publisher.publish as jest.Mock).mockRejectedValueOnce(
      new Error('confirm lost'),
    );
    await expect(manager.redrive(id)).rejects.toThrow('confirm lost');
    expect(message.status).toBe('redriving');
    message.lastRedriveAttemptAt = new Date(0);
    await manager.recover();
    expect(publisher.publish).toHaveBeenCalledTimes(2);
    expect(message.status).toBe('redriven');
  });
  it('rejects a lost status claim without publishing', async () => {
    (store.claimRedrive as jest.Mock).mockResolvedValueOnce(null);
    await expect(manager.redrive(id)).rejects.toMatchObject({
      statusCode: 409,
      code: 'INVALID_STATUS',
    });
    expect(publisher.publish).not.toHaveBeenCalled();
  });
  it('does not retry a recent failed attempt before grace expires', async () => {
    (publisher.publish as jest.Mock).mockRejectedValueOnce(
      new Error('confirm lost'),
    );
    await expect(manager.redrive(id)).rejects.toThrow('confirm lost');
    await manager.recover();
    expect(publisher.publish).toHaveBeenCalledTimes(1);
    expect(message.history.map((entry) => entry.action)).toEqual([
      'redrive',
      'redrive_attempt',
    ]);
  });
  it('returns a per-item 404 without abandoning other mutation results', async () => {
    (store.get as jest.Mock).mockResolvedValueOnce(null);
    expect(
      await manager.mutate('discard', [id], { userId: 'admin' }),
    ).toMatchObject({
      results: [{ id, status: 'failed', error: { statusCode: 404 } }],
    });
  });
  it('rejects malformed notes and IDs before touching storage', async () => {
    await expect(
      manager.mutate('discard', [id], { userId: 'admin' }, 123),
    ).rejects.toBeInstanceOf(DlqError);
    expect(store.get).not.toHaveBeenCalled();
  });
});
