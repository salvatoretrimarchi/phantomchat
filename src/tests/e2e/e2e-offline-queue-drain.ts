// @ts-nocheck
/**
 * Offline queue drain, end to end: two real app instances over a local relay.
 *
 * Scenario "two chats": with A's relay unreachable, A writes to B, then to a
 * third contact C. The relay comes back.
 * Scenario "reload": with A's relay unreachable, A writes to B and reloads. The
 * relay comes back; nothing opens a chat after the reload.
 * In both, B must end up with A's message.
 * Scenario "leftovers": A's queue holds rows the way an older build left them,
 * without an owner: one of A's own, one left by another account that used the
 * browser before. After a reload, B must get A's own and never the other.
 * Last, the logout wipe must delete the queue database.
 *
 * The relay runs in this process and can refuse one user's connections, so only
 * A goes offline while B stays connected. Every other host is unresolvable in
 * the browser, so nothing leaves this machine. Run against Vite (`pnpm start`):
 *   npx tsx src/tests/e2e/e2e-offline-queue-drain.ts
 * CHROMIUM_PATH=/path/to/chrome runs an installed browser instead of
 * Playwright's own; E2E_SHOTS_DIR=/some/dir saves screenshots and both users'
 * console logs there.
 *
 * Exit code: 0 both scenarios delivered, 1 a queued message never reached B,
 * 2 the run itself broke. On a cold Vite cache the first run can break with
 * "Execution context was destroyed": Vite reloads every page when it
 * discovers a dependency mid-run. Run it again.
 */
import {chromium} from 'playwright';
import {WebSocketServer} from 'ws';
import {matchFilters, generateSecretKey, getPublicKey, nip19} from 'nostr-tools';
import {launchOptions} from './helpers/launch-options';
import {createUser, linkContacts, sendTextViaUI} from '../fuzz/harness';

const DELIVERY_TIMEOUT_MS = Number(process.env.E2E_DELIVERY_TIMEOUT_MS || 90_000);
const SHOTS_DIR = process.env.E2E_SHOTS_DIR || '';

const log = (m: string) => console.log(`[offline-queue-drain] ${m}`);

/** Which test user opened a socket, from the marker added to its User-Agent. */
function userOf(ua?: string): string {
  return /phantomchat-e2e\/(\w+)/.exec(ua || '')?.[1] || '';
}

/** NIP-01 relay that can be unreachable for one user while serving the others. */
class GatedRelay {
  url = '';
  refused: Record<string, number> = {};
  private server: WebSocketServer;
  private down = new Set<string>();
  private owners = new Map<any, string>();
  private subs = new Map<any, Map<string, any[]>>();
  private events = new Map<string, any>();

  async start(): Promise<void> {
    this.server = new WebSocketServer({
      host: '127.0.0.1',
      port: 0,
      verifyClient: (info, done) => {
        const who = userOf(info.req.headers['user-agent']);
        if(who && this.down.has(who)) {
          this.refused[who] = (this.refused[who] || 0) + 1;
          done(false, 503, 'relay unreachable');
          return;
        }
        done(true);
      }
    });
    await new Promise<void>((resolve) => this.server.once('listening', resolve));
    this.url = `ws://127.0.0.1:${this.server.address().port}`;
    this.server.on('connection', (socket, req) => {
      this.owners.set(socket, userOf(req.headers['user-agent']));
      this.subs.set(socket, new Map());
      socket.on('close', () => {
        this.owners.delete(socket);
        this.subs.delete(socket);
      });
      socket.on('message', (raw) => this.onMessage(socket, raw));
    });
  }

  /** What each user did on the relay, for the failure report. */
  stats(): Record<string, any> {
    const byOwner: Record<string, any> = {};
    for(const [socket, owner] of this.owners) {
      const o = byOwner[owner || '?'] ||= {sockets: 0, subs: 0};
      o.sockets++;
      o.subs += this.subs.get(socket)?.size || 0;
    }
    const kinds: Record<number, number> = {};
    for(const event of this.events.values()) kinds[event.kind] = (kinds[event.kind] || 0) + 1;
    return {byOwner, eventsByKind: kinds, published: this.published};
  }

  published: Record<string, number> = {};

  private onMessage(socket, raw): void {
    let msg;
    try { msg = JSON.parse(String(raw)); } catch{ return; }
    const [kind, id, ...rest] = msg;
    const send = (s, m) => s.readyState === 1 && s.send(JSON.stringify(m));
    if(kind === 'EVENT') {
      const event = id;
      const owner = this.owners.get(socket) || '?';
      this.published[owner] = (this.published[owner] || 0) + 1;
      this.events.set(event.id, event);
      send(socket, ['OK', event.id, true, '']);
      for(const [client, subs] of this.subs) {
        for(const [sub, filters] of subs) {
          if(matchFilters(filters, event)) send(client, ['EVENT', sub, event]);
        }
      }
    } else if(kind === 'REQ') {
      this.subs.get(socket)?.set(id, rest);
      for(const event of this.events.values()) {
        if(matchFilters(rest, event)) send(socket, ['EVENT', id, event]);
      }
      send(socket, ['EOSE', id]);
    } else if(kind === 'CLOSE') {
      this.subs.get(socket)?.delete(id);
    }
  }

  async injectInto(ctx): Promise<void> {
    await ctx.addInitScript(`window.__phantomchatTestRelays = ${JSON.stringify([{url: this.url, read: true, write: true}])};`);
  }

  /** Relay unreachable for `who`: drop its sockets and refuse new handshakes. */
  goDownFor(who: string): void {
    this.down.add(who);
    for(const [socket, owner] of this.owners) {
      if(owner === who) socket.terminate();
    }
  }

  comeBackFor(who: string): void {
    this.down.delete(who);
  }

  socketsOf(who: string): number {
    return [...this.owners.values()].filter((owner) => owner === who).length;
  }

  async stop(): Promise<void> {
    for(const client of this.server.clients) client.terminate();
    await new Promise<void>((resolve) => this.server.close(() => resolve()));
  }
}

async function waitFor(check: () => Promise<boolean>, timeoutMs: number, stepMs = 500): Promise<number | null> {
  const t0 = Date.now();
  while(Date.now() - t0 < timeoutMs) {
    if(await check().catch(() => false)) return Date.now() - t0;
    await new Promise((r) => setTimeout(r, stepMs));
  }
  return null;
}

/** Whether `user`'s local store holds a message with this text from `otherHex`. */
function storeHas(user, otherHex: string, text: string): Promise<boolean> {
  return user.page.evaluate(async({own, other, needle}) => {
    const {getMessageStore} = await import('/src/lib/phantomchat/message-store.ts');
    const store = getMessageStore();
    const rows = await store.getMessages(store.getConversationId(own, other), 200);
    return rows.some((r) => r.content === needle);
  }, {own: user.pubkeyHex, other: otherHex, needle: text});
}

/** The persisted offline queue (what survives a reload). */
function queuedRows(user): Promise<Array<{to: string; payload: string; retryCount: number}>> {
  return user.page.evaluate(async() => {
    const names = (await indexedDB.databases()).map((d) => d.name);
    if(!names.includes('phantomchat-offline-queue')) return [];
    const db: IDBDatabase = await new Promise((resolve, reject) => {
      const req = indexedDB.open('phantomchat-offline-queue');
      req.onsuccess = () => resolve(req.result);
      req.onerror = () => reject(req.error);
    });
    try {
      if(!db.objectStoreNames.contains('offline-messages')) return [];
      const rows: any[] = await new Promise((resolve, reject) => {
        const req = db.transaction('offline-messages').objectStore('offline-messages').getAll();
        req.onsuccess = () => resolve(req.result);
        req.onerror = () => reject(req.error);
      });
      return rows.map((m) => ({to: m.to, payload: m.payload, retryCount: m.retryCount || 0}));
    } finally {
      db.close();
    }
  });
}

/**
 * Make the persisted queue look like an older build left it: rows carry no
 * owner. `stripOwnerOf` drops the owner from the rows with those payloads;
 * `inject` adds raw rows.
 */
function rewriteQueue(user, {inject = [], stripOwnerOf = []}: {inject?: any[]; stripOwnerOf?: string[]}): Promise<void> {
  return user.page.evaluate(async({inject, stripOwnerOf}) => {
    const db: IDBDatabase = await new Promise((resolve, reject) => {
      const req = indexedDB.open('phantomchat-offline-queue');
      req.onsuccess = () => resolve(req.result);
      req.onerror = () => reject(req.error);
    });
    try {
      await new Promise<void>((resolve, reject) => {
        const tx = db.transaction('offline-messages', 'readwrite');
        const store = tx.objectStore('offline-messages');
        for(const row of inject) store.put(row);
        const all = store.getAll();
        all.onsuccess = () => {
          for(const row of all.result) {
            if(stripOwnerOf.includes(row.payload)) {
              delete row.from;
              store.put(row);
            }
          }
        };
        tx.oncomplete = () => resolve();
        tx.onerror = () => reject(tx.error);
      });
    } finally {
      db.close();
    }
  }, {inject, stripOwnerOf});
}

function databaseNames(user): Promise<string[]> {
  return user.page.evaluate(async() => (await indexedDB.databases()).map((d) => d.name));
}

function relayConnected(user): Promise<boolean> {
  return user.page.evaluate(() => !!(window as any).__phantomchatChatAPI?.relayPool?.isConnected?.());
}

async function shot(user, name: string): Promise<void> {
  if(!SHOTS_DIR) return;
  await user.page.screenshot({path: `${SHOTS_DIR}/${name}.png`}).catch(() => {});
}

async function main() {
  const relay = new GatedRelay();
  await relay.start();
  log(`relay ${relay.url}`);

  const browser = await chromium.launch({
    ...launchOptions,
    ...(process.env.CHROMIUM_PATH ? {executablePath: process.env.CHROMIUM_PATH} : {}),
    // Loopback must be excluded by name AND address: the rule also catches IP literals.
    args: ['--host-resolver-rules=MAP * ~NOTFOUND, EXCLUDE localhost, EXCLUDE 127.0.0.1']
  });

  // Tag each user's User-Agent so the relay can tell their sockets apart.
  const probe = await browser.newContext();
  const baseUA = await (await probe.newPage()).evaluate(() => navigator.userAgent);
  await probe.close();
  const newContext = browser.newContext.bind(browser);
  let nextUser = '';
  browser.newContext = (options = {}) => newContext({...options, userAgent: `${baseUA} phantomchat-e2e/${nextUser}`});

  const results: Record<string, any> = {};
  let A;
  let B;
  try {
    nextUser = 'A';
    A = await createUser(browser, 'userA', 'Alice-OQ', relay, {});
    nextUser = 'B';
    B = await createUser(browser, 'userB', 'Bob-OQ', relay, {});
    await linkContacts(A, B);
    // B decrypts A's (v2) wraps only with a key it derived for A, and those keys
    // are pre-derived at pool start from the stored conversations. A contact
    // added after start is not among them, so B restarts once to pick A up.
    await B.page.reload({waitUntil: 'load', timeout: 60_000});
    await B.page.waitForFunction(() => !!(window as any).__phantomchatChatAPI && !!(window as any).appImManager?.setPeer, null, {timeout: 60_000});
    await B.page.waitForTimeout(5000);
    if(!relay.socketsOf('A') || !relay.socketsOf('B')) {
      throw new Error(`relay cannot tell the users apart (A=${relay.socketsOf('A')}, B=${relay.socketsOf('B')} sockets)`);
    }

    // Baseline: with everything up, B gets A's message.
    const warm = `oq-warm-${Date.now()}`;
    await sendTextViaUI(A, warm);
    const warmMs = await waitFor(() => storeHas(B, A.pubkeyHex, warm), 30_000);
    if(warmMs === null) throw new Error('baseline failed: B never got a message sent while online');
    log(`baseline: delivered online in ${(warmMs / 1000).toFixed(1)}s`);

    // ── Scenario "two chats" ──────────────────────────────────────────
    const carolNpub = nip19.npubEncode(getPublicKey(generateSecretKey()));
    const carolPeerId = await A.page.evaluate(async(npub) => {
      const {addP2PContact} = await import('/src/lib/phantomchat/add-p2p-contact.ts');
      return (await addP2PContact({pubkey: npub, nickname: 'Carol-OQ', source: 'e2e-offline-queue'})).peerId;
    }, carolNpub);

    const toBob = `oq-twochats-bob-${Date.now()}`;
    const toCarol = `oq-twochats-carol-${Date.now()}`;
    relay.goDownFor('A');
    if(await waitFor(async() => !(await relayConnected(A)), 15_000) === null) throw new Error('A never noticed its relay went down');
    await sendTextViaUI(A, toBob);
    await sendTextViaUI({...A, remotePeerId: carolPeerId}, toCarol);
    await waitFor(async() => (await queuedRows(A)).filter((r) => r.payload === toBob || r.payload === toCarol).length === 2, 10_000);
    const queuedTwoChats = (await queuedRows(A)).map((r) => r.payload);
    log(`two chats: queued while down: ${JSON.stringify(queuedTwoChats)}`);
    relay.comeBackFor('A');
    const twoChatsMs = await waitFor(() => storeHas(B, A.pubkeyHex, toBob), DELIVERY_TIMEOUT_MS);
    results.twoChats = {
      queuedWhileDown: queuedTwoChats.includes(toBob) && queuedTwoChats.includes(toCarol),
      bobReceived: twoChatsMs !== null,
      seconds: twoChatsMs === null ? null : +(twoChatsMs / 1000).toFixed(1),
      stillQueuedOnA: (await queuedRows(A)).map((r) => r.payload)
    };
    log(`two chats: ${JSON.stringify(results.twoChats)}`);

    // ── Scenario "reload" ─────────────────────────────────────────────
    const afterReload = `oq-reload-${Date.now()}`;
    relay.goDownFor('A');
    if(await waitFor(async() => !(await relayConnected(A)), 15_000) === null) throw new Error('A never noticed its relay went down');
    await sendTextViaUI(A, afterReload);
    await waitFor(async() => (await queuedRows(A)).some((r) => r.payload === afterReload), 10_000);
    await A.page.waitForTimeout(1500);
    await shot(A, 'a-offline-send');

    await A.page.reload({waitUntil: 'load', timeout: 60_000});
    await A.page.waitForFunction(() => !!(window as any).__phantomchatChatAPI && !!(window as any).appImManager?.setPeer, null, {timeout: 60_000});
    await A.page.waitForTimeout(3000);
    const activePeerAfterReload = await A.page.evaluate(() => (window as any).__phantomchatChatAPI.getActivePeer());
    const persisted = (await queuedRows(A)).map((r) => r.payload);
    log(`reload: active peer after reload=${activePeerAfterReload}, persisted queue: ${JSON.stringify(persisted)}`);
    relay.comeBackFor('A');
    const reconnectMs = await waitFor(() => relayConnected(A), DELIVERY_TIMEOUT_MS);
    const reloadMs = await waitFor(() => storeHas(B, A.pubkeyHex, afterReload), DELIVERY_TIMEOUT_MS);
    results.reload = {
      persistedAcrossReload: persisted.includes(afterReload),
      activePeerAfterReload,
      relayBackAfterSeconds: reconnectMs === null ? null : +(reconnectMs / 1000).toFixed(1),
      bobReceived: reloadMs !== null,
      seconds: reloadMs === null ? null : +(reloadMs / 1000).toFixed(1),
      stillQueuedOnA: (await queuedRows(A)).map((r) => r.payload)
    };
    log(`reload: ${JSON.stringify(results.reload)}`);

    // ── Scenario "leftovers" ──────────────────────────────────────────
    // What an older build left in the queue: rows with no owner. One is A's
    // own (its message is in A's history). The other was left by an account
    // that used this browser before A and logged out: nothing in A's history
    // matches it. Only A's own may go out, signed by A.
    const ownLeft = `oq-own-left-${Date.now()}`;
    const foreignLeft = `oq-foreign-left-${Date.now()}`;
    relay.goDownFor('A');
    if(await waitFor(async() => !(await relayConnected(A)), 15_000) === null) throw new Error('A never noticed its relay went down');
    await sendTextViaUI(A, ownLeft);
    await waitFor(async() => (await queuedRows(A)).some((r) => r.payload === ownLeft), 10_000);
    await A.page.waitForTimeout(1500);
    await rewriteQueue(A, {
      stripOwnerOf: [ownLeft],
      inject: [{id: 'oq-0-left-behind', to: B.pubkeyHex, payload: foreignLeft, timestamp: Date.now(), appMessageId: 'chat-0-0'}]
    });
    await A.page.reload({waitUntil: 'load', timeout: 60_000});
    await A.page.waitForFunction(() => !!(window as any).__phantomchatChatAPI && !!(window as any).appImManager?.setPeer, null, {timeout: 60_000});
    await A.page.waitForTimeout(3000);
    relay.comeBackFor('A');
    const ownMs = await waitFor(() => storeHas(B, A.pubkeyHex, ownLeft), DELIVERY_TIMEOUT_MS);
    // Both rows go to B in the same drain: a margin past the own one is
    // enough for the other to have landed if it was sent.
    await B.page.waitForTimeout(10_000);
    results.leftovers = {
      ownDelivered: ownMs !== null,
      foreignDelivered: await storeHas(B, A.pubkeyHex, foreignLeft),
      stillQueuedOnA: (await queuedRows(A)).map((r) => r.payload)
    };
    log(`leftovers: ${JSON.stringify(results.leftovers)}`);

    await B.page.evaluate((peerId) => (window as any).appImManager?.setPeer?.({peerId}), B.remotePeerId);
    await B.page.waitForTimeout(2000);
    await shot(B, 'b-chat-with-a');
    await shot(A, 'a-after-relay-back');

    // ── Logout leaves no queue behind ─────────────────────────────────
    // Last: the wipe takes A's data with it.
    const namesBefore = await databaseNames(A);
    const failedWipes = await A.page.evaluate(async() => {
      const {clearAllPhantomChatData} = await import('/src/lib/phantomchat/phantomchat-cleanup.ts');
      return clearAllPhantomChatData();
    });
    const namesAfter = await databaseNames(A);
    results.logoutWipe = {
      queueBefore: namesBefore.includes('phantomchat-offline-queue'),
      queueAfter: namesAfter.includes('phantomchat-offline-queue'),
      failedWipes
    };
    log(`logout wipe: ${JSON.stringify(results.logoutWipe)}`);
  } catch(err) {
    results.error = String(err?.message || err);
    throw err;
  } finally {
    results.refusedHandshakes = relay.refused;
    results.relay = relay.stats();
    console.log('RESULT ' + JSON.stringify(results));
    if(SHOTS_DIR && A && B) {
      const fs = await import('node:fs');
      for(const user of [A, B]) {
        fs.writeFileSync(`${SHOTS_DIR}/${user.id}-console.log`, user.consoleLog.join('\n'));
        await shot(user, `${user.id}-final`);
      }
    }
    await A?.context.close().catch(() => {});
    await B?.context.close().catch(() => {});
    await browser.close().catch(() => {});
    await relay.stop().catch(() => {});
  }

  const failures = [
    !results.twoChats?.bobReceived && 'two chats: B never got the message',
    !results.reload?.bobReceived && 'reload: B never got the message',
    !results.leftovers?.ownDelivered && 'leftovers: A\'s own message never reached B',
    results.leftovers?.foreignDelivered && 'leftovers: A sent a message another account had queued',
    !(results.logoutWipe?.queueBefore && !results.logoutWipe?.queueAfter) && 'logout wipe: the queue database survived'
  ].filter(Boolean);
  log(failures.length ? `FAIL: ${failures.join('; ')}` : 'PASS');
  process.exit(failures.length ? 1 : 0);
}

main().catch((err) => {
  console.error('[offline-queue-drain] ERROR', err);
  process.exit(2);
});
