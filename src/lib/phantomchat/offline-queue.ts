/**
 * Offline Queue - Encrypted offline message queue with IndexedDB persistence
 *
 * Composes NostrRelayPool to provide offline-first messaging.
 * When the relay pool is disconnected, messages are queued locally
 * and persisted to IndexedDB. When connectivity returns, queued
 * messages are flushed via relayPool.publish().
 *
 * Queued messages are also persisted to IndexedDB so they survive browser
 * restarts (per D029).
 *
 * Usage pattern:
 * ```ts
 * const queue = new OfflineQueue(relayPool);
 * // On send:
 * if (!relayPool.isConnected()) {
 *   queue.queue(recipientPubkey, payload);
 * } else {
 *   relayPool.publish(recipientPubkey, payload);
 * }
 * ```
 */

import {Logger, logger} from '@lib/logger';
import {NostrRelayPool, type PublishResult} from './nostr-relay-pool';
import {UnsignedEvent} from './nostr-crypto';
import {closeOnVersionChange} from './idb-close-on-versionchange';

/**
 * Queued message structure
 */
export interface QueuedMessage {
  /** Unique message identifier */
  id: string;
  /** Recipient's public key */
  to: string;
  /** Plaintext message content */
  payload: string;
  /** Unix timestamp when queued */
  timestamp: number;
  /** Relay event ID -- set after successful relay publish */
  relayEventId?: string;
  /** Retry count for exponential backoff */
  retryCount?: number;
  /**
   * App message id (`chat-…`) of the local outgoing row this payload belongs
   * to. Threaded through so that after a flush we can migrate that row + the
   * delivery tracker from the app id to the canonical rumor id the publish
   * returns. Absent for callers that don't track a local row.
   */
  appMessageId?: string;
  /**
   * True while a PREBUILT rumor (one that already went out over a direct P2P
   * channel, phantomchat#143) has not yet reached any relay. Its first relay
   * publish must also emit the self-addressed copy for our own other devices —
   * a plain re-wrap only addresses the recipient (review on #144). Cleared by
   * the first successful relay publish.
   */
  selfCopyPending?: boolean;
  /**
   * The immutable inner rumor (kind 14) produced on the first wrap attempt.
   * Stored so that retry flushes can re-wrap the SAME rumor — preserving its
   * id so the receiver dedups — rather than minting a new one each time.
   * (GitHub issue #84)
   */
  rumor?: UnsignedEvent;
  /** Canonical 64-hex rumor id, paired with `rumor`. */
  rumorId?: string;
  /**
   * Public key of the identity that queued the message. A drain sends it only
   * while that same identity signs, so what one account left queued never goes
   * out under another. Rows written before this field existed have none until
   * a drain works out their owner (see resolveOwner()).
   */
  from?: string;
}

/** Emitted for each queued message that successfully flushes to a relay. */
export interface FlushedMessage {
  /** App message id the queued payload belonged to (if any). */
  appMessageId?: string;
  /** Recipient pubkey. */
  to: string;
  /** Canonical 64-hex rumor id the publish produced (if available). */
  rumorId?: string;
  /** The rumor, so callers can register a re-wrap retry closure. */
  rumor?: unknown;
}

// ─── Exponential Backoff Constants ────────────────────────────────────────
const BACKOFF_BASE_MS = 2000;
const BACKOFF_MULTIPLIER = 2;
const BACKOFF_MAX_MS = 300_000; // 5 minutes
const MAX_RETRY_ATTEMPTS = 20;

// ─── IndexedDB persistence (per D029) ───────────────────────────────────────

const DB_NAME = 'phantomchat-offline-queue';
const DB_VERSION = 1;
const STORE_NAME = 'offline-messages';

let _dbPromise: Promise<IDBDatabase> | null = null;

/**
 * Get or create the offline-queue IndexedDB singleton.
 */
function getDB(): Promise<IDBDatabase> {
  if(!_dbPromise) {
    _dbPromise = initDB();
  }
  return _dbPromise;
}

/**
 * Initialize the offline-queue IndexedDB and object store.
 */
function initDB(): Promise<IDBDatabase> {
  return new Promise((resolve, reject) => {
    const request = indexedDB.open(DB_NAME, DB_VERSION);

    request.onerror = () => reject(request.error);

    request.onsuccess = () => resolve(closeOnVersionChange(request.result, () => { _dbPromise = null; }));

    request.onupgradeneeded = (event) => {
      const db = (event.target as IDBOpenDBRequest).result;
      if(!db.objectStoreNames.contains(STORE_NAME)) {
        // Key path: id
        const store = db.createObjectStore(STORE_NAME, {keyPath: 'id'});
        // Index on recipient pubkey for efficient per-peer queries
        store.createIndex('to', 'to', {unique: false});
        // Index on timestamp for ordering
        store.createIndex('timestamp', 'timestamp', {unique: false});
      }
    };
  });
}

/**
 * Load all queued messages from IndexedDB.
 * Exported for migration module access.
 */
export async function loadAllQueuedMessages(): Promise<QueuedMessage[]> {
  return loadFromIndexedDB();
}

/**
 * Save (upsert) a queued message to IndexedDB.
 * Exported for migration module access.
 */
export async function saveQueuedMessage(message: QueuedMessage): Promise<void> {
  return saveToIndexedDB(message);
}

/**
 * Save (upsert) a queued message to IndexedDB.
 */
async function saveToIndexedDB(message: QueuedMessage): Promise<void> {
  const db = await getDB();
  return new Promise((resolve, reject) => {
    const tx = db.transaction(STORE_NAME, 'readwrite');
    const store = tx.objectStore(STORE_NAME);
    const request = store.put(message);
    request.onerror = () => reject(request.error);
    request.onsuccess = () => resolve();
  });
}

/**
 * Delete a queued message from IndexedDB by ID.
 */
async function deleteFromIndexedDB(messageId: string): Promise<void> {
  const db = await getDB();
  return new Promise((resolve, reject) => {
    const tx = db.transaction(STORE_NAME, 'readwrite');
    const store = tx.objectStore(STORE_NAME);
    const request = store.delete(messageId);
    request.onerror = () => reject(request.error);
    request.onsuccess = () => resolve();
  });
}

/**
 * Read one queued message from IndexedDB by ID. Resolves undefined when it is
 * not stored (any more).
 */
async function getFromIndexedDB(messageId: string): Promise<QueuedMessage | undefined> {
  const db = await getDB();
  return new Promise((resolve, reject) => {
    const tx = db.transaction(STORE_NAME, 'readonly');
    const store = tx.objectStore(STORE_NAME);
    const request = store.get(messageId);
    request.onerror = () => reject(request.error);
    request.onsuccess = () => resolve(request.result);
  });
}

/**
 * Delete all queued messages for a specific peer (or all messages if no peer given).
 * Returns the number of deleted entries.
 */
async function deleteFromIndexedDBByPeer(peerPubkey?: string): Promise<number> {
  const db = await getDB();
  return new Promise((resolve, reject) => {
    const tx = db.transaction(STORE_NAME, 'readwrite');
    const store = tx.objectStore(STORE_NAME);

    if(peerPubkey) {
      const index = store.index('to');
      const request = index.openCursor(IDBKeyRange.only(peerPubkey));
      let deleted = 0;
      request.onerror = () => reject(request.error);
      request.onsuccess = (event) => {
        const cursor = (event.target as IDBRequest<IDBCursorWithValue>).result;
        if(cursor) {
          cursor.delete();
          deleted++;
          cursor.continue();
        } else {
          resolve(deleted);
        }
      };
    } else {
      const request = store.clear();
      request.onerror = () => reject(request.error);
      request.onsuccess = () => resolve(1);
    }
  });
}

/**
 * Load all queued messages from IndexedDB.
 * Called on OfflineQueue construction to restore persisted messages.
 */
async function loadFromIndexedDB(): Promise<QueuedMessage[]> {
  const db = await getDB();
  return new Promise((resolve, reject) => {
    const tx = db.transaction(STORE_NAME, 'readonly');
    const store = tx.objectStore(STORE_NAME);
    const request = store.getAll();
    request.onerror = () => reject(request.error);
    request.onsuccess = () => resolve(request.result ?? []);
  });
}

// ─── Cross-tab drain lock ───────────────────────────────────────────────────

/**
 * Every tab of this origin restores the same persisted queue at boot, so two
 * tabs can hold the same row. Their drain passes take this lock in turn: what
 * one sends it deletes before it lets go, and the next finds the row gone (see
 * doFlush) instead of sending it again.
 */
const DRAIN_LOCK_NAME = 'phantomchat-offline-queue-drain';
/** How long a pass waits for another tab's before it runs without the lock. */
const DRAIN_LOCK_WAIT_MS = 20_000;

async function withDrainLock<T>(run: () => Promise<T>): Promise<T> {
  const locks = typeof navigator !== 'undefined' ? navigator.locks : undefined;
  if(!locks?.request) return run();
  const wait = new AbortController();
  const timer = setTimeout(() => wait.abort(), DRAIN_LOCK_WAIT_MS);
  let granted = false;
  try {
    return await locks.request(DRAIN_LOCK_NAME, {signal: wait.signal}, () => {
      granted = true;
      clearTimeout(timer);
      return run();
    });
  } catch(err) {
    // The pass itself failed: report it. Otherwise the lock never came (another
    // tab's pass outlasted the wait, or the lock manager refused the request):
    // run without it.
    if(granted) throw err;
    return run();
  } finally {
    clearTimeout(timer);
  }
}

// ─── Closing the queues before a data wipe ──────────────────────────────────

/** The queues of this context that destroy() has not closed yet. */
const openQueues = new Set<OfflineQueue>();

/**
 * Close every OfflineQueue of this context (see OfflineQueue.destroy()). A data
 * wipe (logout, Reset Local Data, Delete Account) calls this before it deletes
 * the database: a drain caught mid-send would otherwise save its row again once
 * the send settles, after the delete, and bring the database back with that row
 * in it. Each of those flows reloads the page afterwards, so a closed queue is
 * never left running the app.
 */
export function closeOfflineQueues(): void {
  for(const queue of [...openQueues]) queue.destroy();
}

// ─── OfflineQueue ────────────────────────────────────────────────────────────

/**
 * OfflineQueue - Uses NostrRelayPool for offline-first messaging
 *
 * Publishes queued messages via relayPool.publish() when connectivity
 * is available. Messages are persisted to IndexedDB for browser restart
 * survival.
 */
export class OfflineQueue {
  private relayPool: NostrRelayPool;
  private log: Logger;

  /** Queue keyed by recipient pubkey */
  private _queue: Map<string, QueuedMessage[]> = new Map();
  /** The drain running now. Overlapping requests share it (see drain()). */
  private flushInFlight: Promise<number> | null = null;
  /** Set when a drain is requested while one runs: that run makes one more pass. */
  private drainAgain = false;
  /** Settles once the IndexedDB restore started by the constructor is over. */
  private restored: Promise<void>;
  /**
   * Ids of the messages known to be stored in IndexedDB: restored at boot, or
   * queued here and saved. Only such a row can also be held by another tab.
   */
  private persisted = new Set<string>();

  /** Track which relay messages have been acknowledged (already delivered) */
  private _acknowledged: Set<string> = new Set();

  /** Counter for generating message IDs */
  private messageIdCounter = 0;
  /**
   * Sets this queue's message IDs apart from those of another tab's queue. Both
   * write to the same IndexedDB store, keyed by ID, and a drain reads "no row
   * under this ID any more" as "another tab sent it" (see doFlush).
   */
  private idTag = Math.random().toString(36).slice(2, 8).padEnd(6, '0');
  /** Set by destroy(): no more sends, no more rows saved to IndexedDB. */
  private closed = false;

  /** True once IndexedDB restore has completed in constructor */
  private _initialized = false;

  /** Called for each queued message that successfully flushes to a relay. */
  private _onFlushed: ((info: FlushedMessage) => void) | null = null;

  /**
   * Register a handler invoked once per queued message that flushes
   * successfully — used by ChatAPI to migrate the local row + delivery tracker
   * from the app message id to the canonical rumor id the publish produced.
   */
  setOnFlushed(cb: ((info: FlushedMessage) => void) | null): void {
    this._onFlushed = cb;
  }

  /**
   * Create a new OfflineQueue
   * @param relayPool - NostrRelayPool instance to use for publishing
   */
  constructor(relayPool: NostrRelayPool) {
    this.relayPool = relayPool;
    this.log = logger('OfflineQueue');
    openQueues.add(this);

    // Expose for debug inspection
    if(typeof window !== 'undefined') {
      (window as any).__phantomchatOfflineQueue = this;
    }

    // Restore queued messages from IndexedDB (per D029). Drains wait for this,
    // so a drain at boot sees what the previous session left queued.
    this.restored = loadFromIndexedDB()
    .then(messages => {
      for(const msg of messages) {
        const peerQueue = this._queue.get(msg.to) || [];
        peerQueue.push(msg);
        this._queue.set(msg.to, peerQueue);
        this.persisted.add(msg.id);
      }
      this._initialized = true;
      if(messages.length > 0) {
        this.log('[OfflineQueue] restored', messages.length, 'queued message(s) from IndexedDB');
      } else {
        this.log('[OfflineQueue] initialized (no persisted messages)');
      }
    })
    .catch(err => {
      this._initialized = true;
      this.log.warn('[OfflineQueue] failed to restore from IndexedDB:', err, '- continuing with empty queue');
    });

    this.log('[OfflineQueue] initializing…');
  }

  /** Save (upsert) a queued message to IndexedDB, unless this queue is closed. */
  private persist(message: QueuedMessage): Promise<void> {
    return this.closed ? Promise.resolve() : saveToIndexedDB(message);
  }

  /**
   * Queue a message for offline delivery
   *
   * Stores the message locally and persists to IndexedDB (per D029).
   * If the relay pool is connected, also publishes via relayPool.publish().
   *
   * @param recipientPubkey - Recipient's public key
   * @param payload - Plaintext message content
   * @param appMessageId - Optional app message id (`chat-…`) of the local row
   *        this payload belongs to, so a later flush can re-key it to the
   *        canonical rumor id.
   * @param prebuilt - The rumor this message ALREADY went out under (e.g. over a
   *        direct P2P channel, phantomchat#143). When given, every relay attempt
   *        re-wraps THIS rumor instead of minting a new one, so the receiver
   *        dedups the relay copy against the direct copy by rumor id.
   * @returns Generated message ID
   */
  async queue(
    recipientPubkey: string,
    payload: string,
    appMessageId?: string,
    prebuilt?: {rumor: UnsignedEvent; rumorId: string}
  ): Promise<string> {
    const messageId = this.generateMessageId();
    const timestamp = Date.now();
    // The identity writing this message: only it may send it later.
    const from = this.relayPool.getPublicKey();

    this.log('[OfflineQueue] queuing message for:', recipientPubkey.slice(0, 8) + '…', 'id:', messageId);

    let relayEventId: string | undefined;
    // A prebuilt rumor has never touched a relay: its self copy is owed until a
    // relay publish succeeds.
    let selfCopyPending = !!prebuilt;

    // Attempt to publish via relay pool if connected
    let publishResult: { rumor?: UnsignedEvent; rumorId?: string } | undefined =
      prebuilt ? {rumor: prebuilt.rumor, rumorId: prebuilt.rumorId} : undefined;
    try {
      if(this.relayPool.isConnected()) {
        const result = prebuilt ?
          await this.relayPool.rewrapAndPublish(recipientPubkey, prebuilt.rumor, {includeSelf: true}) :
          await this.relayPool.publish(recipientPubkey, payload);
        if(result.successes.length > 0) {
          selfCopyPending = false;
          relayEventId = result.successes[0];
          this.log('[OfflineQueue] published to relay pool, event ID:', relayEventId.slice(0, 8) + '…');
        } else {
          this.log('[OfflineQueue] relay pool publish had no successes, message stored locally');
        }
        // Capture the rumor even on partial failure so retries don't mint a
        // new rumor id each time (GitHub issue #84).
        if(result.rumor) {
          publishResult = {rumor: result.rumor, rumorId: result.rumorId};
        }
      } else {
        this.log('[OfflineQueue] relay pool not connected, message stored locally only');
      }
    } catch(err) {
      this.log.warn('[OfflineQueue] relay pool publish failed:', err, '- message stored locally only');
    }

    // Store in local queue
    const message: QueuedMessage = {
      id: messageId,
      to: recipientPubkey,
      payload,
      timestamp,
      relayEventId,
      ...(publishResult ? publishResult : {}),
      ...(appMessageId ? {appMessageId} : {}),
      ...(selfCopyPending ? {selfCopyPending: true} : {}),
      ...(from ? {from} : {})
    };

    const peerQueue = this._queue.get(recipientPubkey) || [];
    peerQueue.push(message);
    this._queue.set(recipientPubkey, peerQueue);

    // Persist to IndexedDB (per D029) — fire and forget; failures are non-fatal
    this.persist(message).then(() => {
      if(!this.closed) this.persisted.add(message.id);
    }, err => {
      this.log.warn('[OfflineQueue] failed to persist to IndexedDB:', err);
    });

    return messageId;
  }

  /**
   * Flush queued messages for a peer via the relay pool
   *
   * Publishes all queued messages for the specified peer through
   * relayPool.publish() and marks them as acknowledged. Only publishes
   * if the relay pool is connected.
   *
   * @param recipientPubkey - Recipient's public key
   * @returns Number of messages flushed
   */
  flush(recipientPubkey: string): Promise<number> {
    return this.drain([recipientPubkey]);
  }

  /**
   * Flush the queued messages of every recipient. The queue holds messages for
   * any contact, so when the relays come back they all go out, not only those
   * for ChatAPI's active peer (the contact the app last addressed, see
   * ChatAPI.activePeer), and also when there is none yet (after a reload).
   *
   * @returns Number of messages flushed
   */
  flushAll(): Promise<number> {
    return this.drain(null);
  }

  /**
   * One drain at a time. Reconnect flap storms can trigger many
   * near-simultaneous requests, each re-wrapping and re-publishing the same
   * rumors (pure-JS crypto on the main thread), so a request made while a
   * drain runs shares that run. It may concern a recipient the run already
   * passed, or one it never covers, so the run then makes one more pass over
   * everything still queued before it settles.
   *
   * @param recipients - Recipients to flush; null for all of them
   */
  private drain(recipients: string[] | null): Promise<number> {
    if(this.flushInFlight) {
      this.drainAgain = true;
      return this.flushInFlight;
    }
    this.flushInFlight = this.runDrain(recipients);
    return this.flushInFlight;
  }

  private async runDrain(recipients: string[] | null): Promise<number> {
    try {
      await this.restored;
      let flushed = 0;
      let targets = recipients;
      let again: boolean;
      do {
        // One pass at a time across the tabs of this origin (see withDrainLock).
        const only = targets;
        flushed += await withDrainLock(async() => {
          let sent = 0;
          for(const recipient of only ?? [...this._queue.keys()]) {
            sent += await this.doFlush(recipient);
          }
          return sent;
        });
        again = this.drainAgain;
        this.drainAgain = false;
        targets = null;
      } while(again);
      return flushed;
    } finally {
      // Same tick as the last drainAgain check: a request made after it starts
      // a new run instead of joining one that is about to settle.
      this.flushInFlight = null;
    }
  }

  /**
   * Re-wrap a queued message's rumor for the relays. Adds the self-addressed
   * copy only while one is still owed (see QueuedMessage.selfCopyPending); a
   * plain retry stays recipient-only, as before.
   */
  private rewrapQueued(msg: QueuedMessage, rumor: UnsignedEvent): Promise<PublishResult> {
    return msg.selfCopyPending ?
      this.relayPool.rewrapAndPublish(msg.to, rumor, {includeSelf: true}) :
      this.relayPool.rewrapAndPublish(msg.to, rumor);
  }

  private async doFlush(recipientPubkey: string): Promise<number> {
    if(!this.relayPool.isConnected()) {
      this.log.debug('[OfflineQueue] flush skipped: relay pool not connected');
      return 0;
    }

    // The identity whose key signs what goes out now. Without one nothing can
    // be sent, and no message can be matched to its owner: leave them all.
    const signer = this.relayPool.getPublicKey();
    if(!signer) {
      this.log.debug('[OfflineQueue] flush skipped: no identity loaded');
      return 0;
    }

    const peerQueue = this._queue.get(recipientPubkey);
    if(!peerQueue || peerQueue.length === 0) {
      this.log.debug('[OfflineQueue] flush: no messages queued for peer');
      return 0;
    }

    this.log('[OfflineQueue] flushing', peerQueue.length, 'messages for:', recipientPubkey.slice(0, 8) + '…');

    let flushed = 0;
    const removed = new Set<string>();

    for(const msg of peerQueue) {
      // Closed while a send was in flight (see destroy()): stop here.
      if(this.closed) return flushed;

      // Another tab may hold this same row (see withDrainLock). No longer
      // stored means that tab sent it, or a logout wiped the queue: don't send
      // it again. A rumor that tab stored is reused, so a resend dedups at the
      // receiver. Checked first: what follows may write the row back.
      if(this.persisted.has(msg.id)) {
        const stored = await getFromIndexedDB(msg.id).catch((): null => null);
        if(stored === undefined) {
          this.log('[OfflineQueue] already sent or removed elsewhere:', msg.id);
          removed.add(msg.id);
          this.persisted.delete(msg.id);
          continue;
        }
        if(stored?.rumor && !msg.rumor) {
          msg.rumor = stored.rumor;
          msg.rumorId = stored.rumorId;
        }
      }

      // Only the identity that queued a message may send it.
      const owner = msg.from || await this.resolveOwner(msg, signer);
      if(owner === null) continue; // can't tell yet: a later drain asks again
      if(owner !== signer) {
        // Logout wipes this queue, so this is a row an older build left behind:
        // another account's, or one resolveOwner() could place with nobody.
        // It is not ours to send: drop it.
        this.log.warn('[OfflineQueue] dropping a queued message that is not this identity\'s:', msg.id);
        removed.add(msg.id);
        this.persisted.delete(msg.id);
        deleteFromIndexedDB(msg.id).catch(err => {
          this.log.warn('[OfflineQueue] failed to delete from IndexedDB:', err);
        });
        continue;
      }

      // Check if message has exceeded max retries
      const retryCount = msg.retryCount || 0;
      if(retryCount >= MAX_RETRY_ATTEMPTS) {
        this.log.warn('[OfflineQueue] message exceeded max retries, marking as failed:', msg.id);
        // Keep in queue for manual retry via retryMessage()
        continue;
      }

      try {
        let successes: string[] = [];
        let rumorId: string | undefined;
        let rumor: UnsignedEvent | undefined;

        if(msg.rumor) {
          // Retry with re-wrap: fresh outer gift-wrap, same inner rumor id
          // so the receiver dedups. (GitHub issue #84)
          const result = await this.rewrapQueued(msg, msg.rumor);
          if(result.successes.length > 0) {
            successes = result.successes;
            rumorId = msg.rumorId;
            rumor = msg.rumor;
          }
        } else {
          // First wrap attempt: mint the rumor from plaintext
          const result = await this.relayPool.publish(msg.to, msg.payload);
          successes = result.successes;
          rumorId = result.rumorId;
          rumor = result.rumor;

          // Persist the rumor for future retries so we don't mint a new id
          // on every flush attempt.
          if(rumor) {
            msg.rumor = rumor;
            msg.rumorId = rumorId;
            this.persist(msg).catch((e) =>
              console.debug('[OfflineQueue] IndexedDB rumor persist failed:', e?.message)
            );
          }
        }

        if(successes.length > 0) {
          // Mark as acknowledged so we don't deliver it again
          this.acknowledge(msg.id);
          // Remove from IndexedDB (per D029). Awaited after the handler below,
          // so the row is gone before this pass lets another tab's run.
          const deleted = deleteFromIndexedDB(msg.id).then(() => {
            this.persisted.delete(msg.id);
          }, err => {
            this.log.warn('[OfflineQueue] failed to delete from IndexedDB:', err);
          });
          if(this._onFlushed) {
            try {
              this._onFlushed({appMessageId: msg.appMessageId, to: msg.to, rumorId, rumor});
            } catch(e: any) {
              this.log.warn('[OfflineQueue] onFlushed handler threw:', e?.message);
            }
          }
          flushed++;
          await deleted;
        } else {
          // All relays failed -- increment retry count with exponential backoff
          msg.retryCount = retryCount + 1;
          const delay = Math.min(BACKOFF_BASE_MS * Math.pow(BACKOFF_MULTIPLIER, msg.retryCount), BACKOFF_MAX_MS);
          this.log.debug('[OfflineQueue] publish failed, retry', msg.retryCount, 'next in', delay, 'ms');
          // Persist updated retry count (and a rumor minted above) before
          // another tab's pass can read the row.
          await this.persist(msg).catch((e) => console.debug('[OfflineQueue] IndexedDB persist failed:', e?.message));
          break;
        }
      } catch(err) {
        // Increment retry count on error
        msg.retryCount = retryCount + 1;
        this.log.error('[OfflineQueue] failed to publish queued message:', err);
        // Persist updated retry count
        await this.persist(msg).catch((e) => console.debug('[OfflineQueue] IndexedDB persist failed:', e?.message));
        break;
      }
    }

    this.log('[OfflineQueue] flushed', flushed, 'messages');

    // Remove flushed, dropped and already-sent messages from queue (a queue
    // closed meanwhile is already empty: leave it so)
    if(!this.closed && (flushed > 0 || removed.size > 0)) {
      const remaining = peerQueue.filter(msg => !this._acknowledged.has(msg.id) && !removed.has(msg.id));
      if(remaining.length === 0) {
        this._queue.delete(recipientPubkey);
      } else {
        this._queue.set(recipientPubkey, remaining);
      }
    }

    return flushed;
  }

  /**
   * Who queued a message written before QueuedMessage.from existed. A rumor
   * names its author. Without one, the row's outgoing message (appMessageId)
   * has to be in the local history, which names its sender: logout wiped that
   * history but, in those builds, not this queue, so a row left by an account
   * that logged out has no message there. Neither has one whose message was
   * deleted or lost to a local-data reset, nor a row that never had an
   * appMessageId or a history entry: all of these resolve to '', nobody's, and
   * the drain drops them. Resolves null when the history can't be read right
   * now.
   */
  private async resolveOwner(msg: QueuedMessage, signer: string): Promise<string | null> {
    let owner = msg.rumor?.pubkey || '';
    if(!owner && msg.appMessageId) {
      try {
        const {getMessageStore} = await import('./message-store');
        const row = await getMessageStore().getByAppMessageId(msg.appMessageId);
        owner = row?.senderPubkey || '';
      } catch(err) {
        this.log.warn('[OfflineQueue] could not read history to place queued message:', msg.id, err);
        return null;
      }
    }
    if(owner === signer) {
      msg.from = owner;
      this.persist(msg).catch((e) => console.debug('[OfflineQueue] IndexedDB persist failed:', e?.message));
    }
    return owner;
  }

  /**
   * Get queued messages, optionally filtered by peer
   *
   * @param recipientPubkey - Optional recipient pubkey to filter by
   * @returns Array of queued messages
   */
  getQueued(recipientPubkey?: string): QueuedMessage[] {
    if(recipientPubkey) {
      const queue = this._queue.get(recipientPubkey);
      if(!queue) return [];
      // Only return unacknowledged messages
      return queue.filter(msg => !this._acknowledged.has(msg.id));
    }

    // Return all unacknowledged messages
    const all: QueuedMessage[] = [];
    for(const [, messages] of this._queue) {
      for(const msg of messages) {
        if(!this._acknowledged.has(msg.id)) {
          all.push(msg);
        }
      }
    }
    return all;
  }

  /**
   * Return the number of unacknowledged queued messages.
   *
   * @param recipientPubkey - Optional recipient pubkey to filter by
   * @returns Count of unacknowledged messages
   */
  getQueueSize(recipientPubkey?: string): number {
    return this.getQueued(recipientPubkey).length;
  }

  /**
   * Clear queued messages from memory and IndexedDB.
   *
   * @param recipientPubkey - Optional recipient pubkey to filter by. If omitted,
   *                          clears all queued messages.
   */
  async clearQueue(recipientPubkey?: string): Promise<void> {
    if(recipientPubkey) {
      const count = this.getQueueSize(recipientPubkey);
      for(const msg of this._queue.get(recipientPubkey) || []) this.persisted.delete(msg.id);
      this._queue.delete(recipientPubkey);
      await deleteFromIndexedDBByPeer(recipientPubkey);
      this.log('[OfflineQueue] cleared', count, 'message(s) for peer:', recipientPubkey.slice(0, 8) + '…');
    } else {
      const total = this.getQueueSize();
      this._queue.clear();
      this.persisted.clear();
      await deleteFromIndexedDBByPeer();
      this.log('[OfflineQueue] cleared all', total, 'queued message(s)');
    }
  }

  /**
   * Retry a specific message that has exceeded max retries.
   * Resets the retry count and drains its recipient right away, through the
   * same checks as any drain (only the identity that queued it may send it).
   *
   * @param messageId - The message ID to retry
   * @returns true if the message was found and retried
   */
  async retryMessage(messageId: string): Promise<boolean> {
    for(const [, messages] of this._queue) {
      const msg = messages.find(m => m.id === messageId);
      if(msg) {
        msg.retryCount = 0;
        // Persist reset
        this.persist(msg).catch((e) => console.debug('[OfflineQueue] IndexedDB persist failed:', e?.message));

        try {
          await this.flush(msg.to);
        } catch{
          // Will be retried on next flush
        }
        return true;
      }
    }
    return false;
  }

  /**
   * Mark a relay message as acknowledged (already delivered)
   *
   * @param messageId - The message ID to acknowledge
   */
  acknowledge(messageId: string): void {
    this._acknowledged.add(messageId);
    this.log.debug('[OfflineQueue] acknowledged message:', messageId);
  }

  /**
   * Generate a unique message ID
   */
  private generateMessageId(): string {
    return `oq-${Date.now()}-${this.idTag}-${this.messageIdCounter++}`;
  }

  /**
   * Close this queue and clear its internal state. From here on it starts no
   * send and saves no row to IndexedDB: a drain caught mid-send stops after
   * that send, and if the send failed it does not save the row again (if it
   * went out, its row is still deleted). What is persisted stays for the next
   * instance to restore, unless a wipe deletes it.
   */
  destroy(): void {
    this.closed = true;
    openQueues.delete(this);
    this._queue.clear();
    this._acknowledged.clear();
    this.persisted.clear();
  }
}

/**
 * Create an OfflineQueue instance with a NostrRelayPool
 *
 * @param relayPool - NostrRelayPool instance
 */
export function createOfflineQueue(relayPool: NostrRelayPool): OfflineQueue {
  return new OfflineQueue(relayPool);
}
