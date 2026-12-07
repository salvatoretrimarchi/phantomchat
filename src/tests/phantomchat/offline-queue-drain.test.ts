/**
 * Offline queue drain: a text sent while no relay is reachable lands in the
 * OfflineQueue (persisted to IndexedDB). It has to reach its recipient once the
 * relays come back, whoever ChatAPI's active peer (the contact the app last
 * addressed, see ChatAPI.activePeer) is at that point, and also after a
 * reload, when there is none yet.
 *
 * Drives the REAL ChatAPI + OfflineQueue over a fake relay pool and
 * fake-indexeddb, so a "reload" is new instances over the same database.
 */

import '../setup';
import 'fake-indexeddb/auto';
import {describe, test, expect, vi, beforeEach, afterEach} from 'vitest';
import type {NostrRelayPool, PublishResult} from '@lib/phantomchat/nostr-relay-pool';

vi.mock('@lib/rootScope', () => ({
  default: {dispatchEvent: vi.fn(), addEventListener: vi.fn()}
}));

// The local history, as far as the queue looks into it: which outgoing
// message an app message id belongs to (see the ownership tests).
const history = vi.hoisted(() => ({
  rows: new Map<string, {appMessageId: string; senderPubkey: string}>(),
  unreadable: false
}));

// Message rows are not under test here; the queue's own IndexedDB is.
vi.mock('@lib/phantomchat/message-store', () => {
  const store = {
    saveMessage: async() => {},
    reKeyEventId: async() => true,
    getConversationId: (a: string, b: string) => [a, b].sort().join(':'),
    getMessages: async(): Promise<unknown[]> => [],
    getByEventId: async(): Promise<unknown> => null,
    getByAppMessageId: async(id: string): Promise<unknown> => {
      if(history.unreadable) throw new Error('history unreadable');
      return history.rows.get(id) ?? null;
    }
  };
  return {getMessageStore: () => store};
});

vi.mock('@lib/phantomchat/voice-upload-queue', () => ({
  getVoiceUploadQueue: () => ({awaitReady: async() => {}, size: 0})
}));

import {ChatAPI} from '@lib/phantomchat/chat-api';
import {OfflineQueue, closeOfflineQueues, loadAllQueuedMessages, saveQueuedMessage} from '@lib/phantomchat/offline-queue';

const OWN = 'a'.repeat(64);
const ALICE = 'b'.repeat(64);
const BOB = 'c'.repeat(64);
/** Another account that used this browser before. */
const OTHER_ACCOUNT = 'd'.repeat(64);

/**
 * Relay pool stand-in. Starts with every relay unreachable; goOnline() /
 * goOffline() flip connectivity and fire the pool's state notification, the
 * way a real reconnect does.
 */
class FakeRelayPool {
  online = false;
  /** Public key of the identity this pool signs with; '' before one is loaded. */
  signer = OWN;
  published: Array<{to: string; payload: string}> = [];
  private onStateChange: ((connected: number, total: number) => void) | null = null;
  private rumorSeq = 0;

  getPublicKey(): string {
    return this.signer;
  }

  setOnMessage(): void {}
  setOnStateChange(cb: (connected: number, total: number) => void): void {
    this.onStateChange = cb;
  }
  setOnReceipt(): void {}
  setOnRawEvent(): void {}
  setOnPresence(): void {}
  async initialize(): Promise<void> {}
  subscribeMessages(): void {}
  getPrivateKey(): undefined {
    return undefined;
  }
  isConnected(): boolean {
    return this.online;
  }
  disconnect(): void {
    this.online = false;
  }

  async publish(to: string, payload: string): Promise<PublishResult> {
    if(!this.online) return {successes: [], failures: [{url: 'wss://relay.test', error: 'offline'}]};
    this.published.push({to, payload});
    const rumorId = (++this.rumorSeq).toString(16).padStart(64, '0');
    return {
      successes: ['wrap-' + rumorId],
      failures: [],
      rumorId,
      rumor: {kind: 14, content: payload, pubkey: this.signer, created_at: 0, tags: [['p', to]], id: rumorId} as PublishResult['rumor']
    };
  }

  async rewrapAndPublish(to: string, rumor: NonNullable<PublishResult['rumor']>): Promise<PublishResult> {
    if(!this.online) return {successes: [], failures: [{url: 'wss://relay.test', error: 'offline'}]};
    this.published.push({to, payload: rumor.content});
    return {successes: ['rewrap-' + rumor.id], failures: [], rumorId: rumor.id, rumor};
  }

  goOnline(): void {
    this.online = true;
    this.onStateChange?.(1, 1);
  }

  goOffline(): void {
    this.online = false;
    this.onStateChange?.(0, 1);
  }
}

const apis: ChatAPI[] = [];

/** One app boot: a queue restored from IndexedDB and a ChatAPI on top of it. */
function boot(pool: FakeRelayPool): {api: ChatAPI; queue: OfflineQueue} {
  const queue = new OfflineQueue(pool as unknown as NostrRelayPool);
  const api = new ChatAPI(OWN, pool as unknown as NostrRelayPool, queue);
  apis.push(api);
  return {api, queue};
}

async function waitForPersisted(count: number): Promise<void> {
  await vi.waitFor(async() => {
    expect(await loadAllQueuedMessages()).toHaveLength(count);
  }, {timeout: 2000, interval: 10});
}

async function expectDelivered(pool: FakeRelayPool, to: string, payload: string): Promise<void> {
  await vi.waitFor(() => {
    expect(pool.published).toContainEqual({to, payload});
  }, {timeout: 1000, interval: 10});
}

function wipeQueueDb(): Promise<void> {
  return new Promise((resolve) => {
    const req = indexedDB.deleteDatabase('phantomchat-offline-queue');
    req.onsuccess = () => resolve();
    req.onerror = () => resolve();
  });
}

/**
 * One lock manager for every "tab" of a test, as the tabs of an origin share
 * one (jsdom has none). Grants requests one at a time, in order.
 */
function shareLocks(): () => void {
  let tail: Promise<unknown> = Promise.resolve();
  const locks = {
    request(_name: string, ...rest: unknown[]): Promise<unknown> {
      const granted = rest[rest.length - 1] as () => unknown;
      const run = tail.then(() => granted());
      tail = run.catch(() => {});
      return run;
    }
  };
  Object.defineProperty(navigator, 'locks', {value: locks, configurable: true});
  return () => {
    delete (navigator as {locks?: unknown}).locks;
  };
}

describe('offline queue drain', () => {
  let restoreBackfill: () => void;

  beforeEach(async() => {
    // Backfill pulls history; it has nothing to do with the outbound queue.
    const spy = vi.spyOn(ChatAPI.prototype, 'backfillConversations').mockResolvedValue(undefined);
    restoreBackfill = () => spy.mockRestore();
    history.rows.clear();
    history.unreadable = false;
    await wipeQueueDb();
  });

  afterEach(async() => {
    apis.splice(0).forEach((api) => api.destroy());
    restoreBackfill();
    // Let fire-and-forget IndexedDB writes land before the next wipe.
    await new Promise((r) => setTimeout(r, 20));
  });

  test('a message queued before a reload is sent when relays return, with no active peer', async() => {
    // Session 1: relays unreachable, the user writes to Alice.
    const pool1 = new FakeRelayPool();
    const {api: api1} = boot(pool1);
    await api1.connect(ALICE);
    await api1.sendText('hello Alice');
    await waitForPersisted(1);
    expect(pool1.published).toHaveLength(0);
    api1.destroy();

    // Reload: fresh instances over the same IndexedDB. Nothing is sent after
    // it, so ChatAPI has no active peer.
    const pool2 = new FakeRelayPool();
    const {api: api2} = boot(pool2);
    await api2.initGlobalSubscription();

    pool2.goOnline();

    await expectDelivered(pool2, ALICE, 'hello Alice');
  });

  test('a reload whose relays were already up before ChatAPI attached still sends the queue', async() => {
    const pool1 = new FakeRelayPool();
    const {api: api1} = boot(pool1);
    await api1.connect(ALICE);
    await api1.sendText('hello again');
    await waitForPersisted(1);
    api1.destroy();

    // The bridge initializes the shared pool before ChatAPI exists, so the
    // relays can be connected before ChatAPI registers its state listener. The
    // queue must go out at boot then, not at the pool's next state notification
    // (in the app, up to a latency probe later). This pool sends none here.
    const pool2 = new FakeRelayPool();
    pool2.online = true;
    const {api: api2} = boot(pool2);
    await api2.initGlobalSubscription();

    await expectDelivered(pool2, ALICE, 'hello again');
  });

  test('messages queued for two chats are both sent when relays return', async() => {
    const pool = new FakeRelayPool();
    const {api} = boot(pool);
    await api.connect(ALICE);
    await api.sendText('for Alice');
    // The user opens Bob's chat and writes there too (the send path connects to
    // the recipient first, which makes Bob the active peer).
    await api.connect(BOB);
    await api.sendText('for Bob');
    expect(pool.published).toHaveLength(0);

    pool.goOnline();

    await expectDelivered(pool, BOB, 'for Bob');
    await expectDelivered(pool, ALICE, 'for Alice');
  });

  test('a queued message keeps its recipient when another send switches the active peer mid-flight', async() => {
    const pool = new FakeRelayPool();
    const {api, queue} = boot(pool);
    await api.connect(ALICE);

    const toAlice = api.sendText('only for Alice');
    // A send to Bob starts before the one to Alice settles.
    await api.connect(BOB);
    await toAlice;

    expect(queue.getQueued(BOB).map((m) => m.payload)).not.toContain('only for Alice');
    expect(queue.getQueued(ALICE).map((m) => m.payload)).toContain('only for Alice');

    pool.goOnline();

    await expectDelivered(pool, ALICE, 'only for Alice');
    expect(pool.published).not.toContainEqual({to: BOB, payload: 'only for Alice'});
  });

  describe('OfflineQueue.flushAll', () => {
    test('sends the messages of every recipient', async() => {
      const pool = new FakeRelayPool();
      const queue = new OfflineQueue(pool as unknown as NostrRelayPool);
      await queue.queue(ALICE, 'a1');
      await queue.queue(BOB, 'b1');
      await queue.queue(ALICE, 'a2');
      pool.online = true;

      expect(await queue.flushAll()).toBe(3);

      expect(pool.published).toEqual([
        {to: ALICE, payload: 'a1'},
        {to: ALICE, payload: 'a2'},
        {to: BOB, payload: 'b1'}
      ]);
      expect(queue.getQueueSize()).toBe(0);
    });

    test('waits for the queue the last session persisted', async() => {
      const queue1 = new OfflineQueue(new FakeRelayPool() as unknown as NostrRelayPool);
      await queue1.queue(ALICE, 'from before');
      await waitForPersisted(1);

      // Right after construction: the IndexedDB restore has not landed yet.
      const pool = new FakeRelayPool();
      pool.online = true;
      const queue2 = new OfflineQueue(pool as unknown as NostrRelayPool);

      expect(await queue2.flushAll()).toBe(1);
      expect(pool.published).toEqual([{to: ALICE, payload: 'from before'}]);
    });

    test('a drain requested while one runs still covers its recipients', async() => {
      const pool = new FakeRelayPool();
      const queue = new OfflineQueue(pool as unknown as NostrRelayPool);
      await queue.queue(ALICE, 'for Alice');
      await queue.queue(BOB, 'for Bob');
      pool.online = true;

      // A drain for Alice only is running when a drain of everything is asked.
      const forAlice = queue.flush(ALICE);
      const forAll = queue.flushAll();

      expect(await forAll).toBe(2);
      expect(await forAlice).toBe(2);
      expect(pool.published).toEqual([
        {to: ALICE, payload: 'for Alice'},
        {to: BOB, payload: 'for Bob'}
      ]);
    });

    test('a recipient whose send fails does not hold back the others', async() => {
      const pool = new FakeRelayPool();
      const queue = new OfflineQueue(pool as unknown as NostrRelayPool);
      await queue.queue(ALICE, 'for Alice');
      await queue.queue(BOB, 'for Bob');
      pool.online = true;
      const publish = pool.publish.bind(pool);
      pool.publish = async(to: string, payload: string) => to === ALICE ?
        {successes: [], failures: [{url: 'wss://relay.test', error: 'rejected'}]} :
        publish(to, payload);

      expect(await queue.flushAll()).toBe(1);

      expect(pool.published).toEqual([{to: BOB, payload: 'for Bob'}]);
      expect(queue.getQueued(ALICE).map((m) => m.payload)).toEqual(['for Alice']);
    });
  });

  describe('who may send a queued message', () => {
    function rumorBy(pubkey: string, content: string, id: string): NonNullable<PublishResult['rumor']> {
      return {kind: 14, created_at: 0, tags: [['p', ALICE]], content, pubkey, id};
    }

    test('what one account left queued is never sent by the next one', async() => {
      // Account X queues for Alice, then logs out; a build that did not wipe
      // the queue at logout left the row behind.
      const poolX = new FakeRelayPool();
      poolX.signer = OTHER_ACCOUNT;
      await new OfflineQueue(poolX as unknown as NostrRelayPool).queue(ALICE, 'from the previous account');
      await waitForPersisted(1);
      const leftBehind = await loadAllQueuedMessages();

      // The next account boots with the relays up.
      const pool = new FakeRelayPool();
      pool.online = true;
      const queue = new OfflineQueue(pool as unknown as NostrRelayPool);

      expect(await queue.flushAll()).toBe(0);
      expect(pool.published).toEqual([]);
      await waitForPersisted(0);
      expect(leftBehind[0].from).toBe(OTHER_ACCOUNT);
    });

    test('a row from before owners were recorded goes out only if the local history has it as ours', async() => {
      // What an older build left: rows without an owner.
      await saveQueuedMessage({id: 'oq-1', to: ALICE, payload: 'mine', timestamp: 1, appMessageId: 'chat-1-0'});
      await saveQueuedMessage({id: 'oq-2', to: BOB, payload: 'from another account', timestamp: 2, appMessageId: 'chat-2-0'});
      await saveQueuedMessage({id: 'oq-3', to: BOB, payload: 'no trace', timestamp: 3});
      // Logout wiped the history but not the queue: of these, only this
      // account's own outgoing message is still in it.
      history.rows.set('chat-1-0', {appMessageId: 'chat-1-0', senderPubkey: OWN});

      const pool = new FakeRelayPool();
      pool.online = true;
      const queue = new OfflineQueue(pool as unknown as NostrRelayPool);

      expect(await queue.flushAll()).toBe(1);
      expect(pool.published).toEqual([{to: ALICE, payload: 'mine'}]);
      await waitForPersisted(0);
    });

    test('a row from before owners were recorded that carries a rumor belongs to the rumor\'s author', async() => {
      await saveQueuedMessage({id: 'oq-1', to: ALICE, payload: 'mine', timestamp: 1, rumor: rumorBy(OWN, 'mine', 'e'.repeat(64)), rumorId: 'e'.repeat(64)});
      await saveQueuedMessage({id: 'oq-2', to: ALICE, payload: 'someone else\'s', timestamp: 2, rumor: rumorBy(OTHER_ACCOUNT, 'someone else\'s', 'f'.repeat(64)), rumorId: 'f'.repeat(64)});

      const pool = new FakeRelayPool();
      pool.online = true;
      const queue = new OfflineQueue(pool as unknown as NostrRelayPool);

      expect(await queue.flushAll()).toBe(1);
      expect(pool.published).toEqual([{to: ALICE, payload: 'mine'}]);
      await waitForPersisted(0);
    });

    test('before an identity is loaded nothing is sent and nothing is dropped', async() => {
      await new OfflineQueue(new FakeRelayPool() as unknown as NostrRelayPool).queue(ALICE, 'waiting');
      await saveQueuedMessage({id: 'oq-legacy', to: BOB, payload: 'no owner', timestamp: 1, appMessageId: 'chat-9-0'});
      await waitForPersisted(2);

      const pool = new FakeRelayPool();
      pool.online = true;
      pool.signer = '';
      const queue = new OfflineQueue(pool as unknown as NostrRelayPool);

      expect(await queue.flushAll()).toBe(0);
      expect(pool.published).toEqual([]);
      expect(await loadAllQueuedMessages()).toHaveLength(2);
    });

    test('a row whose owner cannot be read yet waits for a later drain', async() => {
      await saveQueuedMessage({id: 'oq-1', to: ALICE, payload: 'mine', timestamp: 1, appMessageId: 'chat-1-0'});
      history.rows.set('chat-1-0', {appMessageId: 'chat-1-0', senderPubkey: OWN});
      history.unreadable = true;

      const pool = new FakeRelayPool();
      pool.online = true;
      const queue = new OfflineQueue(pool as unknown as NostrRelayPool);

      expect(await queue.flushAll()).toBe(0);
      expect(pool.published).toEqual([]);
      expect(await loadAllQueuedMessages()).toHaveLength(1);

      history.unreadable = false;
      expect(await queue.flushAll()).toBe(1);
      expect(pool.published).toEqual([{to: ALICE, payload: 'mine'}]);
    });
  });

  describe('tabs that share the queue', () => {
    // Every tab of the origin restores the persisted queue at boot, so two tabs
    // can hold the same row. It must go out once, whichever tab gets to it: a
    // row queued offline has no rumor yet, and copies minted apart would reach
    // the recipient as two messages.

    /** One more tab: its own pool and queue, over the same IndexedDB. */
    async function openTab(): Promise<{pool: FakeRelayPool; queue: OfflineQueue}> {
      const pool = new FakeRelayPool();
      const queue = new OfflineQueue(pool as unknown as NostrRelayPool);
      await queue.flushAll(); // offline: settles once the restore has landed
      return {pool, queue};
    }

    function sent(...pools: FakeRelayPool[]): Array<{to: string; payload: string}> {
      return pools.flatMap((pool) => pool.published);
    }

    test('a row another tab already sent is not sent again', async() => {
      const tab1 = await openTab();
      await tab1.queue.queue(ALICE, 'only once');
      await waitForPersisted(1);
      const tab2 = await openTab();

      tab1.pool.online = true;
      expect(await tab1.queue.flushAll()).toBe(1);
      tab2.pool.online = true;
      expect(await tab2.queue.flushAll()).toBe(0);

      expect(sent(tab1.pool, tab2.pool)).toEqual([{to: ALICE, payload: 'only once'}]);
      expect(tab2.queue.getQueueSize()).toBe(0);
    });

    test('the tab that queued a row does not send it after another tab did', async() => {
      const tab1 = await openTab();
      await tab1.queue.queue(ALICE, 'only once');
      await waitForPersisted(1);
      const tab2 = await openTab();

      tab2.pool.online = true;
      expect(await tab2.queue.flushAll()).toBe(1);
      tab1.pool.online = true;
      expect(await tab1.queue.flushAll()).toBe(0);

      expect(sent(tab1.pool, tab2.pool)).toEqual([{to: ALICE, payload: 'only once'}]);
      expect(tab1.queue.getQueueSize()).toBe(0);
    });

    test('tabs whose relays come back at once send a shared row once', async() => {
      const unshare = shareLocks();
      try {
        const tab1 = await openTab();
        await tab1.queue.queue(ALICE, 'only once');
        await waitForPersisted(1);
        const tab2 = await openTab();

        tab1.pool.online = true;
        tab2.pool.online = true;
        const [fromTab1, fromTab2] = await Promise.all([tab1.queue.flushAll(), tab2.queue.flushAll()]);

        expect(fromTab1 + fromTab2).toBe(1);
        expect(sent(tab1.pool, tab2.pool)).toEqual([{to: ALICE, payload: 'only once'}]);
      } finally {
        unshare();
      }
    });

    test('a resend from another tab reuses the rumor the first attempt minted', async() => {
      const tab1 = await openTab();
      await tab1.queue.queue(ALICE, 'same rumor');
      await waitForPersisted(1);
      const tab2 = await openTab();

      // Tab 1's attempt mints the rumor, but no relay takes the wrap.
      let minted = '';
      const publish = tab1.pool.publish.bind(tab1.pool);
      tab1.pool.publish = async(to: string, payload: string) => {
        const result = await publish(to, payload);
        tab1.pool.published.pop();
        minted = result.rumorId;
        return {...result, successes: [], failures: [{url: 'wss://relay.test', error: 'rejected'}]};
      };
      tab1.pool.online = true;
      expect(await tab1.queue.flushAll()).toBe(0);

      tab2.pool.online = true;
      const rewrap = vi.spyOn(tab2.pool, 'rewrapAndPublish');
      expect(await tab2.queue.flushAll()).toBe(1);
      expect(rewrap).toHaveBeenCalledTimes(1);
      expect(rewrap.mock.calls[0][1].id).toBe(minted);
      expect(sent(tab1.pool, tab2.pool)).toEqual([{to: ALICE, payload: 'same rumor'}]);
    });

    test('messages two tabs queue in the same millisecond are both kept and both sent', async() => {
      // Rows are keyed by message id in the one store the tabs share, and a
      // drain takes "no row under this id" for "another tab sent it": two tabs
      // must never give different messages the same id.
      const tab1 = await openTab();
      const tab2 = await openTab();
      const now = vi.spyOn(Date, 'now').mockReturnValue(1_700_000_000_000);
      try {
        await tab1.queue.queue(ALICE, 'from tab 1');
        await tab2.queue.queue(ALICE, 'from tab 2');
      } finally {
        now.mockRestore();
      }
      await waitForPersisted(2);

      tab1.pool.online = true;
      expect(await tab1.queue.flushAll()).toBe(1);
      tab2.pool.online = true;
      expect(await tab2.queue.flushAll()).toBe(1);

      expect(sent(tab1.pool, tab2.pool)).toEqual([
        {to: ALICE, payload: 'from tab 1'},
        {to: ALICE, payload: 'from tab 2'}
      ]);
    });
  });

  describe('a data wipe while a drain is mid-send', () => {
    // Logout, Reset Local Data and Delete Account close the queues, then delete
    // the database (phantomchat-cleanup). The send in flight settles after that.

    /** A queue whose one row is being sent: resolves once publish() is waiting. */
    async function midSend(): Promise<{queue: OfflineQueue; draining: Promise<number>; settle: (delivered: boolean) => void}> {
      const pool = new FakeRelayPool();
      const queue = new OfflineQueue(pool as unknown as NostrRelayPool);
      await queue.queue(ALICE, 'pending');
      await queue.queue(ALICE, 'the next one');
      await waitForPersisted(2);

      let settle: (delivered: boolean) => void;
      const outcome = new Promise<boolean>((resolve) => { settle = resolve; });
      let reached: () => void;
      const waiting = new Promise<void>((resolve) => { reached = resolve; });
      const publish = pool.publish.bind(pool);
      pool.publish = async(to: string, payload: string) => {
        reached();
        return await outcome ?
          publish(to, payload) :
          {successes: [], failures: [{url: 'wss://relay.test', error: 'rejected'}]};
      };
      pool.online = true;
      const draining = queue.flushAll();
      await waiting;
      return {queue, draining, settle};
    }

    test('a send that fails after the wipe does not write its row back', async() => {
      const {draining, settle} = await midSend();

      closeOfflineQueues();
      await wipeQueueDb();
      settle(false);

      expect(await draining).toBe(0);
      await new Promise((r) => setTimeout(r, 20));
      expect(await loadAllQueuedMessages()).toEqual([]);
    });

    test('nothing more is sent once the queue is closed', async() => {
      const {queue, draining, settle} = await midSend();
      const pool = (queue as unknown as {relayPool: FakeRelayPool}).relayPool;

      closeOfflineQueues();
      await wipeQueueDb();
      settle(true);

      // The send in flight went out; the row after it stays unsent.
      expect(await draining).toBe(1);
      expect(pool.published).toEqual([{to: ALICE, payload: 'pending'}]);
      expect(await queue.flushAll()).toBe(0);
      expect(pool.published).toHaveLength(1);
      await new Promise((r) => setTimeout(r, 20));
      expect(await loadAllQueuedMessages()).toEqual([]);
    });
  });
});
