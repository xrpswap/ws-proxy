import assert from 'node:assert/strict';
import test from 'node:test';
import WebSocket from 'ws';
import { createConfig } from '../src/config.js';
import { MockXrpldNode } from '../src/mockXrpld.js';
import { ProxyServer } from '../src/proxyServer.js';
import {
  decodeXrplClassicAddressToHex,
  encodeXrplAccountIdHexToClassic,
  extractAccountFromTxBlob,
} from '../src/xrplCodec.js';

function connectClient(url) {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(url);
    ws.once('open', () => resolve(ws));
    ws.once('error', reject);
  });
}

function sendAndWait(ws, payload, timeoutMs = 4000) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      ws.off('message', onMsg);
      reject(new Error(`Timed out waiting for response to ${JSON.stringify(payload)}`));
    }, timeoutMs);

    const onMsg = (raw) => {
      const data = JSON.parse(raw.toString('utf8'));
      if (data.type === 'response') {
        clearTimeout(timer);
        ws.off('message', onMsg);
        resolve(data);
      }
    };

    ws.on('message', onMsg);
    ws.send(JSON.stringify(payload));
  });
}

async function setupCluster(nodeSpecs, overrides = {}) {
  const mocks = {};
  const nodes = [];
  for (const spec of nodeSpecs) {
    const mock = new MockXrpldNode({
      id: spec.id,
      roles: spec.roles,
      ledgerIndex: spec.ledgerIndex,
      clioMode: spec.clioMode,
      strictLedgerCheck: spec.strictLedgerCheck,
      rejectSubscribe: spec.rejectSubscribe,
      blacklistedAddresses: spec.blacklistedAddresses,
      blacklistResponseStyle: spec.blacklistResponseStyle,
      submitResponder: spec.submitResponder,
    });
    const wsUrl = await mock.start(0);
    mocks[spec.id] = mock;
    nodes.push({
      poolSize: 1,
      maxPathConns: 5,
      maxSubscribeConns: 5,
      rateLimit: { ratePerSec: 50, burst: 50 },
      ...spec,
      wsUrl,
    });
  }

  const cfg = createConfig({
    server: { host: '127.0.0.1', port: 0, heartbeatIntervalMs: 0, statsLogIntervalMs: 0 },
    ledgerStream: { enabled: false, shareWithClients: false },
    ...overrides,
    nodes,
  });

  const proxy = new ProxyServer(cfg);
  const addr = await proxy.start();
  const proxyUrl = `ws://127.0.0.1:${addr.port}/`;

  return {
    mocks,
    proxy,
    proxyUrl,
    async teardown() {
      await proxy.shutdown();
      await Promise.all(Object.values(mocks).map((m) => m.stop()));
    },
  };
}

test('10. Failover & circuit breaker: stopping a node routes traffic to healthy peer and trips circuit to OPEN', async () => {
  const env = await setupCluster(
    [
      { id: 'n-primary', roles: ['normal'], poolSize: 2, rateLimit: { ratePerSec: 20, burst: 40 } },
      { id: 'n-backup', roles: ['normal'], poolSize: 1, rateLimit: { ratePerSec: 20, burst: 10 } },
    ],
    {
      limits: {
        circuitBreakerThreshold: 3,
        nodeCooldownMs: 5000,
        reconnectBaseDelayMs: 80,
        reconnectMaxDelayMs: 200,
      },
    },
  );

  try {
    const client = await connectClient(env.proxyUrl);

    // Stop n-primary -> 2 pool sockets close (2 failures) + 1 reconnect attempt fails (3rd failure) => OPEN
    await env.mocks['n-primary'].stop();

    await new Promise((r) => setTimeout(r, 250));

    const stats = env.proxy.getStats();
    const primaryNode = stats.nodes.find((n) => n.id === 'n-primary');
    assert.equal(primaryNode.circuitState, 'OPEN');

    const resp = await sendAndWait(client, { id: 'failover-1', command: 'account_info' });
    assert.equal(resp.status, 'success');
    assert.equal(resp._mockNode, 'n-backup');

    client.close();
  } finally {
    await env.teardown();
  }
});

test('11. ReadCache Singleflight coalesces concurrent fee requests and restores each caller ID', async () => {
  const env = await setupCluster([{ id: 'n-cache', roles: ['normal'], poolSize: 1 }]);

  try {
    const [c1, c2, c3] = await Promise.all([
      connectClient(env.proxyUrl),
      connectClient(env.proxyUrl),
      connectClient(env.proxyUrl),
    ]);

    const [r1, r2, r3] = await Promise.all([
      sendAndWait(c1, { id: 0, command: 'fee' }),
      sendAndWait(c2, { id: 'fee-str', command: 'fee' }),
      sendAndWait(c3, { command: 'fee' }),
    ]);

    assert.equal(r1.id, 0);
    assert.equal(r2.id, 'fee-str');
    assert.equal('id' in r3, false);

    // Only 1 upstream fee request was sent due to Singleflight coalescing
    const feeCalls = env.mocks['n-cache'].receivedCommands.filter((c) => c.command === 'fee');
    assert.equal(feeCalls.length, 1);

    const cacheStats = env.proxy.getStats().cache;
    assert.equal(cacheStats.coalesced, 2);

    // Subsequent call within 1500ms hits cache
    const r4 = await sendAndWait(c1, { id: 99, command: 'fee' });
    assert.equal(r4.id, 99);
    assert.equal(env.proxy.getStats().cache.hits, 1);

    c1.close();
    c2.close();
    c3.close();
  } finally {
    await env.teardown();
  }
});

test('12. Adaptive backpressure halves token refill rate when upstream returns warning: "load"', async () => {
  const env = await setupCluster(
    [{ id: 'n-load', roles: ['normal'], rateLimit: { ratePerSec: 20, burst: 40 } }],
    {
      limits: {
        slowDownRecoveryMs: 2000,
      },
    },
  );

  try {
    const client = await connectClient(env.proxyUrl);
    env.mocks['n-load'].armLoadWarning();

    const resp = await sendAndWait(client, { id: 'lw-1', command: 'account_info' });
    assert.equal(resp.warning, 'load');

    const nodeStats = env.proxy.getStats().nodes[0];
    assert.equal(nodeStats.rateMultiplier, 0.5);
    assert.equal(nodeStats.effectiveRatePerSec, 10);
    assert.equal(nodeStats.isSlowedDown, true);

    client.close();
  } finally {
    await env.teardown();
  }
});

test('13. Unexpected disconnect of active subscribe upstream sends WS close code 1011 to client', async () => {
  const env = await setupCluster([
    { id: 'n-sub', roles: ['normal'], poolSize: 1, maxSubscribeConns: 5 },
  ]);

  try {
    const client = await connectClient(env.proxyUrl);

    const subResp = await sendAndWait(client, {
      id: 'sub-1',
      command: 'subscribe',
      streams: ['ledger'],
    });
    assert.equal(subResp.status, 'success');

    const closeCodePromise = new Promise((resolve) => {
      client.once('close', (code) => resolve(code));
    });

    // Abruptly terminate upstream node while subscription is active
    await env.mocks['n-sub'].stop();

    const closeCode = await closeCodePromise;
    assert.equal(closeCode, 1011);
  } finally {
    await env.teardown();
  }
});

test('14. Request timeout triggers upstreamTimeout and graceful shutdown sends 1001 to clients', async () => {
  // Custom slow mock server that never responds to simulate timeout
  const http = await import('node:http');
  const { WebSocketServer } = await import('ws');

  const slowHttp = http.createServer();
  const slowWss = new WebSocketServer({ server: slowHttp });
  slowWss.on('connection', () => {
    // Intentionally ignore messages to trigger upstreamTimeout
  });
  await new Promise((r) => slowHttp.listen(0, '127.0.0.1', r));
  const slowPort = slowHttp.address().port;

  const cfg = createConfig({
    server: { host: '127.0.0.1', port: 0, heartbeatIntervalMs: 0, statsLogIntervalMs: 0 },
    ledgerStream: { enabled: false, shareWithClients: false },
    limits: {
      requestTimeoutMs: 120,
      circuitBreakerThreshold: 5,
    },
    nodes: [
      {
        id: 'n-slow',
        wsUrl: `ws://127.0.0.1:${slowPort}/`,
        roles: ['normal'],
        poolSize: 1,
        maxPathConns: 0,
        maxSubscribeConns: 0,
        rateLimit: { ratePerSec: 20, burst: 20 },
      },
    ],
  });

  const proxy = new ProxyServer(cfg);
  const addr = await proxy.start();
  const proxyUrl = `ws://127.0.0.1:${addr.port}/`;

  try {
    const client = await connectClient(proxyUrl);
    const timeoutResp = await sendAndWait(client, { id: 't1', command: 'account_info' });
    assert.equal(timeoutResp.status, 'error');
    assert.equal(timeoutResp.error, 'upstreamTimeout');
    assert.equal(timeoutResp.id, 't1');

    const closePromise = new Promise((resolve) => {
      client.once('close', (code) => resolve(code));
    });

    await proxy.shutdown();
    const closeCode = await closePromise;
    assert.equal(closeCode, 1001);
  } finally {
    await proxy.shutdown();
    slowWss.clients.forEach((ws) => ws.terminate());
    await new Promise((r) => slowWss.close(() => r()));
    await new Promise((r) => slowHttp.close(() => r()));
  }
});

test('15. Clio auto-detection & non-mutating recovery: retries unmodified current request on rippled and cools down Clio node', async () => {
  const env = await setupCluster(
    [
      {
        id: 'n-clio-s2',
        roles: ['normal'],
        clioMode: true,
        rateLimit: { ratePerSec: 30, burst: 50 },
      },
      {
        id: 'n-rippled',
        roles: ['normal'],
        clioMode: false,
        rateLimit: { ratePerSec: 30, burst: 10 },
      },
    ],
    {
      limits: {
        clioCooldownMs: 5000,
        circuitBreakerThreshold: 2,
      },
    },
  );

  try {
    const client = await connectClient(env.proxyUrl);

    // First request lands on n-clio-s2 (highest tokens=50), gets Clio rejection,
    // transparently retries unmodified request on n-rippled and succeeds
    const r1 = await sendAndWait(client, {
      id: 'cur-1',
      command: 'account_lines',
      account: 'rTest',
      ledger_index: 'current',
    });
    assert.equal(r1.status, 'success');
    assert.equal(r1._mockNode, 'n-rippled');
    assert.equal(r1.id, 'cur-1');

    // Verify request payload forwarded to n-rippled was NOT mutated
    const rippledReq = env.mocks['n-rippled'].receivedCommands.find(
      (c) => c.command === 'account_lines',
    );
    assert.equal(rippledReq.ledger_index, 'current');

    // Verify Clio node was NOT tripped to OPEN circuit, only marked with current cooldown
    const clioStats = env.proxy.getStats().nodes.find((n) => n.id === 'n-clio-s2');
    assert.equal(clioStats.circuitState, 'CLOSED');
    assert.ok(clioStats.currentRejectedCooldownSec > 0);

    // Next ledger_index: "current" skips n-clio-s2 immediately without hitting Clio
    const clioCallsBefore = env.mocks['n-clio-s2'].receivedCommands.length;
    const r2 = await sendAndWait(client, {
      id: 'cur-2',
      command: 'account_lines',
      account: 'rTest',
      ledger_index: 'current',
    });
    assert.equal(r2.status, 'success');
    assert.equal(r2._mockNode, 'n-rippled');
    assert.equal(env.mocks['n-clio-s2'].receivedCommands.length, clioCallsBefore);

    // Validated queries still use high-capacity n-clio-s2
    const rVal = await sendAndWait(client, {
      id: 'val-1',
      command: 'account_lines',
      account: 'rTest',
      ledger_index: 'validated',
    });
    assert.equal(rVal.status, 'success');
    assert.equal(rVal._mockNode, 'n-clio-s2');

    client.close();
  } finally {
    await env.teardown();
  }
});

test('16. Strategy B: lgrNotFound triggers transparent retry on synced node and learns lastValidatedSeq filtering', async () => {
  const env = await setupCluster(
    [
      {
        id: 'n-lagging-s2',
        roles: ['normal', 'history'],
        ledgerIndex: 92450098,
        strictLedgerCheck: true,
        rateLimit: { ratePerSec: 30, burst: 50 },
      },
      {
        id: 'n-synced',
        roles: ['normal', 'history'],
        ledgerIndex: 92450100,
        strictLedgerCheck: true,
        rateLimit: { ratePerSec: 30, burst: 15 },
      },
    ],
    {
      cache: { enabled: false },
    },
  );

  try {
    const client = await connectClient(env.proxyUrl);

    // Client requests ledger 92450100: n-lagging-s2 has more tokens so tries first -> lgrNotFound,
    // proxy transparently retries exact payload on n-synced and succeeds!
    const r1 = await sendAndWait(client, {
      id: 'lgr-1',
      command: 'account_lines',
      account: 'rTest',
      ledger_index: 92450100,
    });
    assert.equal(r1.status, 'success');
    assert.equal(r1._mockNode, 'n-synced');
    assert.equal(r1.result.ledger_index, 92450100);

    // Refresh n-lagging-s2 telemetry via account_info at validated (92450098)
    const rLagInfo = await sendAndWait(client, {
      id: 'lag-info',
      command: 'account_info',
      account: 'rTest',
    });
    assert.equal(rLagInfo._mockNode, 'n-lagging-s2');

    const stats = env.proxy.getStats();
    assert.equal(
      stats.nodes.find((n) => n.id === 'n-lagging-s2').lastValidatedSeq,
      92450098,
    );
    assert.equal(
      stats.nodes.find((n) => n.id === 'n-synced').lastValidatedSeq,
      92450100,
    );

    // Now requesting 92450100 directly filters out n-lagging-s2 (92450098 < 92450100)
    const lagCallsBefore = env.mocks['n-lagging-s2'].receivedCommands.length;
    const r2 = await sendAndWait(client, {
      id: 'lgr-2',
      command: 'account_lines',
      account: 'rTest',
      ledger_index: 92450100,
    });
    assert.equal(r2.status, 'success');
    assert.equal(r2._mockNode, 'n-synced');
    assert.equal(env.mocks['n-lagging-s2'].receivedCommands.length, lagCallsBefore);

    client.close();
  } finally {
    await env.teardown();
  }
});

test('17. Strategy B safe-lag: ledger_closed prefers safe lagging node so subsequent requests succeed on all nodes', async () => {
  const env = await setupCluster(
    [
      {
        id: 'n-fast',
        roles: ['normal'],
        ledgerIndex: 92450105,
        strictLedgerCheck: true,
        rateLimit: { ratePerSec: 30, burst: 50 },
      },
      {
        id: 'n-s2-safe',
        roles: ['normal'],
        ledgerIndex: 92450102,
        strictLedgerCheck: true,
        rateLimit: { ratePerSec: 30, burst: 15 },
      },
    ],
    {
      cache: { enabled: false },
      routing: { preferSafeLagForLedgerClosed: true },
    },
  );

  try {
    const client = await connectClient(env.proxyUrl);

    // Seed node heights passively
    await sendAndWait(client, { id: 's1', command: 'account_info' }); // hits n-fast (105)
    await sendAndWait(client, { id: 's2', command: 'ledger_closed' }); // hits n-s2-safe (102)

    // Subsequent ledger_closed prefers n-s2-safe (102 <= 105, within maxSafeLedgerLag=15)
    // even when n-fast has more tokens!
    const lc = await sendAndWait(client, { id: 'lc-safe', command: 'ledger_closed' });
    assert.equal(lc.status, 'success');
    assert.equal(lc._mockNode, 'n-s2-safe');
    assert.equal(lc.result.ledger_index, 92450102);

    // Client queries account_lines with 92450102 -> succeeds on n-fast too!
    const al = await sendAndWait(client, {
      id: 'al-safe',
      command: 'account_lines',
      ledger_index: lc.result.ledger_index,
    });
    assert.equal(al.status, 'success');
    assert.equal(al.result.ledger_index, 92450102);

    client.close();
  } finally {
    await env.teardown();
  }
});

test('18. Upstream ledger stream pre-populates node heights so explicit ledger_index hits zero lgrNotFound', async () => {
  const env = await setupCluster(
    [
      {
        id: 'n-lag',
        roles: ['normal'],
        ledgerIndex: 92450098,
        strictLedgerCheck: true,
        rateLimit: { ratePerSec: 30, burst: 50 },
      },
      {
        id: 'n-synced',
        roles: ['normal'],
        ledgerIndex: 92450100,
        strictLedgerCheck: true,
        rateLimit: { ratePerSec: 30, burst: 15 },
      },
    ],
    {
      cache: { enabled: false },
      ledgerStream: { enabled: true, shareWithClients: true },
    },
  );

  try {
    // Wait briefly for pool[0] background ledger subscribe to populate initial heights
    await new Promise((r) => setTimeout(r, 80));

    const stats = env.proxy.getStats();
    assert.equal(stats.nodes.find((n) => n.id === 'n-lag').lastValidatedSeq, 92450098);
    assert.equal(stats.nodes.find((n) => n.id === 'n-synced').lastValidatedSeq, 92450100);

    const lagCommandsBefore = env.mocks['n-lag'].receivedCommands.length;
    const client = await connectClient(env.proxyUrl);

    // Even on the very first client request, n-lag is skipped -> 0 lgrNotFound!
    const res = await sendAndWait(client, {
      id: 'zero-lgr',
      command: 'account_lines',
      account: 'rTest',
      ledger_index: 92450100,
    });
    assert.equal(res.status, 'success');
    assert.equal(res._mockNode, 'n-synced');
    assert.equal(env.mocks['n-lag'].receivedCommands.length, lagCommandsBefore);

    client.close();
  } finally {
    await env.teardown();
  }
});

test('19. Shared ledger fan-out broadcasts monotonic safeBroadcastSeq and prevents lgrNotFound across nodes', async () => {
  const env = await setupCluster(
    [
      {
        id: 'n-fast',
        roles: ['normal'],
        ledgerIndex: 92450105,
        strictLedgerCheck: true,
        maxSubscribeConns: 0,
      },
      {
        id: 'n-safe',
        roles: ['normal'],
        ledgerIndex: 92450102,
        strictLedgerCheck: true,
        maxSubscribeConns: 0,
      },
      {
        id: 'n-outlier',
        roles: ['normal'],
        ledgerIndex: 92450070, // lag > maxSafeLedgerLag (15), ignored for safe watermark
        strictLedgerCheck: true,
        maxSubscribeConns: 0,
      },
    ],
    {
      cache: { enabled: false },
      ledgerStream: { enabled: true, shareWithClients: true, maxSnapshots: 10 },
    },
  );

  try {
    await new Promise((r) => setTimeout(r, 80));

    // Even with maxSubscribeConns: 0 on all nodes, 4 clients can subscribe to shared ledger stream
    const clients = await Promise.all([
      connectClient(env.proxyUrl),
      connectClient(env.proxyUrl),
      connectClient(env.proxyUrl),
      connectClient(env.proxyUrl),
    ]);

    const eventsByClient = clients.map(() => []);
    clients.forEach((ws, idx) => {
      ws.on('message', (raw) => {
        const msg = JSON.parse(raw.toString('utf8'));
        if (msg.type === 'ledgerClosed') {
          eventsByClient[idx].push(msg);
        }
      });
    });

    const subResponses = await Promise.all(
      clients.map((ws, i) =>
        sendAndWait(ws, { id: `sub-${i}`, command: 'subscribe', streams: ['ledger'] }),
      ),
    );

    for (const r of subResponses) {
      assert.equal(r.status, 'success');
      assert.equal(r.result.ledger_index, 92450102);
    }
    assert.equal(env.proxy.getStats().sharedLedgerSubscribers, 4);
    assert.ok(env.proxy.getStats().nodes.every((n) => n.activeSubscribeConns === 0));

    // Fast node advances to 106 -> safe watermark stays at 102, so no premature 106 push!
    env.mocks['n-fast'].emitLedgerClosed(92450106);
    await new Promise((r) => setTimeout(r, 40));
    assert.equal(eventsByClient[0].length, 0);

    // Safe node advances to 103 -> safe watermark advances to 103 -> all 4 clients receive #103 once!
    env.mocks['n-safe'].emitLedgerClosed(92450103);
    await new Promise((r) => setTimeout(r, 40));

    for (const evts of eventsByClient) {
      assert.equal(evts.length, 1);
      assert.equal(evts[0].ledger_index, 92450103);
    }

    // Subsequent account_lines query at broadcasted 92450103 succeeds on both n-fast and n-safe!
    const queryResp = await sendAndWait(clients[0], {
      id: 'q-103',
      command: 'account_lines',
      ledger_index: 92450103,
    });
    assert.equal(queryResp.status, 'success');
    assert.equal(queryResp.result.ledger_index, 92450103);

    clients.forEach((c) => c.close());
  } finally {
    await env.teardown();
  }
});

test('20. Shared ledger cleanup on unsubscribe and disconnect leaves zero leaked subscribers; mixed streams use 1:1 channel', async () => {
  const env = await setupCluster(
    [
      {
        id: 'n-main',
        roles: ['normal'],
        ledgerIndex: 92450200,
        maxSubscribeConns: 2,
      },
    ],
    {
      ledgerStream: { enabled: true, shareWithClients: true },
    },
  );

  try {
    await new Promise((r) => setTimeout(r, 80));

    const cShared = await connectClient(env.proxyUrl);
    const cMixed = await connectClient(env.proxyUrl);

    const r1 = await sendAndWait(cShared, {
      id: 'sh-1',
      command: 'subscribe',
      streams: ['ledger'],
    });
    assert.equal(r1.status, 'success');
    assert.equal(env.proxy.getStats().sharedLedgerSubscribers, 1);

    // Unsubscribe from shared ledger without creating a 1:1 stateful channel
    const u1 = await sendAndWait(cShared, {
      id: 'unsub-1',
      command: 'unsubscribe',
      streams: ['ledger'],
    });
    assert.equal(u1.status, 'success');
    assert.equal(env.proxy.getStats().sharedLedgerSubscribers, 0);
    assert.equal(env.proxy.getStats().nodes[0].activeSubscribeConns, 0);

    // Re-subscribe then abruptly close socket -> cleanupSession must clear count to 0
    await sendAndWait(cShared, { id: 'sh-2', command: 'subscribe', streams: ['ledger'] });
    assert.equal(env.proxy.getStats().sharedLedgerSubscribers, 1);

    // Mixed subscription (ledger + transactions) uses 1:1 StatefulChannel
    const rMix = await sendAndWait(cMixed, {
      id: 'mix-1',
      command: 'subscribe',
      streams: ['ledger', 'transactions'],
    });
    assert.equal(rMix.status, 'success');
    assert.equal(env.proxy.getStats().nodes[0].activeSubscribeConns, 1);
    assert.equal(env.proxy.getStats().sharedLedgerSubscribers, 1);

    cShared.close();
    cMixed.close();
    await new Promise((r) => setTimeout(r, 60));

    const finalStats = env.proxy.getStats();
    assert.equal(finalStats.sharedLedgerSubscribers, 0);
    assert.equal(finalStats.clientConnections, 0);
    assert.equal(finalStats.nodes[0].activeSubscribeConns, 0);
  } finally {
    await env.teardown();
  }
});

test('21. Internal ledger subscribe rejection does not trip circuit breaker and snapshot cache stays bounded', async () => {
  const env = await setupCluster(
    [
      {
        id: 'n-reject-sub',
        roles: ['normal'],
        ledgerIndex: 92450300,
        rejectSubscribe: true,
      },
      {
        id: 'n-ok',
        roles: ['normal'],
        ledgerIndex: 92450300,
      },
    ],
    {
      limits: { circuitBreakerThreshold: 1 },
      ledgerStream: { enabled: true, shareWithClients: true, maxSnapshots: 5 },
    },
  );

  try {
    await new Promise((r) => setTimeout(r, 80));

    const statsBefore = env.proxy.getStats();
    const rejectNodeStats = statsBefore.nodes.find((n) => n.id === 'n-reject-sub');
    assert.equal(rejectNodeStats.circuitState, 'CLOSED');
    assert.equal(rejectNodeStats.consecutiveFailures, 0);

    // Push 12 ledgers from n-ok -> snapshot cache must remain bounded to maxSnapshots (5)
    for (let seq = 92450301; seq <= 92450312; seq += 1) {
      env.mocks['n-ok'].emitLedgerClosed(seq);
    }
    await new Promise((r) => setTimeout(r, 50));

    const statsAfter = env.proxy.getStats();
    assert.ok(
      statsAfter.snapshotCacheSize <= 5,
      `Expected snapshotCacheSize <= 5, got ${statsAfter.snapshotCacheSize}`,
    );

    await env.proxy.shutdown();
    assert.equal(env.proxy.nodeManager.ledgerSnapshots.size, 0);
  } finally {
    await env.teardown();
  }
});

test('22. Half-open dead upstream connection (missed pongs) is terminated, reconnected, and re-subscribes ledger stream', async () => {
  const http = await import('node:http');
  const { WebSocketServer } = await import('ws');

  let connCount = 0;
  let firstServerSocket = null;
  let secondSubscribed = false;

  const srv = http.createServer();
  const wss = new WebSocketServer({ server: srv });
  wss.on('connection', (ws) => {
    connCount += 1;
    const myIndex = connCount;
    if (myIndex === 1) {
      firstServerSocket = ws;
    }

    ws.on('message', (raw) => {
      const req = JSON.parse(raw.toString('utf8'));
      if (myIndex === 1) {
        if (req.command === 'subscribe') {
          ws.send(
            JSON.stringify({
              id: req.id,
              status: 'success',
              type: 'response',
              result: { ledger_index: 92450500, validated_ledgers: '32570-92450500' },
            }),
          );
          // Simulate half-open network freeze: stop reading frames so no pong/close is ever sent
          ws._socket.pause();
          ws._socket.removeAllListeners('data');
        }
        return;
      }

      if (req.command === 'subscribe') {
        secondSubscribed = true;
        ws.send(
          JSON.stringify({
            id: req.id,
            status: 'success',
            type: 'response',
            result: { ledger_index: 92450505, validated_ledgers: '32570-92450505' },
          }),
        );
      } else {
        ws.send(
          JSON.stringify({
            id: req.id,
            status: 'success',
            type: 'response',
            result: { recovered: true },
          }),
        );
      }
    });
  });

  await new Promise((r) => srv.listen(0, '127.0.0.1', r));
  const port = srv.address().port;

  const cfg = createConfig({
    server: { host: '127.0.0.1', port: 0, heartbeatIntervalMs: 0, statsLogIntervalMs: 0 },
    ledgerStream: { enabled: true, shareWithClients: true },
    limits: {
      upstreamPingIntervalMs: 60,
      upstreamPongTimeoutMs: 30,
      upstreamMaxMissedPongs: 2,
      reconnectBaseDelayMs: 40,
      reconnectMaxDelayMs: 80,
      circuitBreakerThreshold: 5,
    },
    nodes: [
      {
        id: 'n-halfopen',
        wsUrl: `ws://127.0.0.1:${port}/`,
        roles: ['normal'],
        poolSize: 1,
        maxPathConns: 0,
        maxSubscribeConns: 0,
        rateLimit: { ratePerSec: 30, burst: 30 },
      },
    ],
  });

  const proxy = new ProxyServer(cfg);
  const addr = await proxy.start();
  const proxyUrl = `ws://127.0.0.1:${addr.port}/`;

  try {
    // Wait for initial connection -> 2 missed pongs -> terminate -> reconnect -> re-subscribe
    const deadline = Date.now() + 3000;
    while ((!secondSubscribed || connCount < 2) && Date.now() < deadline) {
      await new Promise((r) => setTimeout(r, 30));
    }

    assert.ok(connCount >= 2, `Expected reconnect attempt, connCount=${connCount}`);
    assert.equal(secondSubscribed, true);
    assert.equal(proxy.getStats().nodes[0].lastValidatedSeq, 92450505);

    const client = await connectClient(proxyUrl);
    const resp = await sendAndWait(client, { id: 'after-rec', command: 'account_info' });
    assert.equal(resp.status, 'success');
    assert.equal(resp.result.recovered, true);
    client.close();
  } finally {
    if (firstServerSocket) {
      try {
        firstServerSocket.terminate();
      } catch {
        // ignore
      }
    }
    await proxy.shutdown();
    wss.clients.forEach((ws) => ws.terminate());
    await new Promise((r) => wss.close(() => r()));
    await new Promise((r) => srv.close(() => r()));
  }
});

test('23. Xaman Blacklist submit rejection retries on healthy peer, caches flagged AccountID, and never retries status=success', async () => {
  const flaggedAddr = 'rN1bCPAxHDvyJzvkUso1L2wvXufgE4gXPL';
  const flaggedHex = decodeXrplClassicAddressToHex(flaggedAddr);
  assert.ok(flaggedHex && flaggedHex.length === 40);
  assert.equal(encodeXrplAccountIdHexToClassic(flaggedHex), flaggedAddr);

  const cleanAddr = 'rHb9CJAWyB4rj91VRWn96DkukG4bwdtyTh';
  const cleanHex = decodeXrplClassicAddressToHex(cleanAddr);
  assert.ok(cleanHex && cleanHex.length === 40);

  let forceSuccessWithBlacklistedText = false;

  const env = await setupCluster(
    [
      {
        id: 'n-xrplcluster-bl',
        roles: ['submit'],
        rateLimit: { ratePerSec: 100, burst: 100 },
        blacklistedAddresses: [flaggedAddr],
        submitResponder: (req, nodeId) => {
          if (forceSuccessWithBlacklistedText) {
            return {
              status: 'success',
              type: 'response',
              result: {
                engine_result: 'tecPATH_DRY',
                engine_result_code: 128,
                engine_result_message: `Path could not send partial amount (Xaman Blacklist note for ${flaggedAddr})`,
                tx_json: { TransactionType: 'Payment', hash: 'ABCDEF' },
              },
              _mockNode: nodeId,
            };
          }
          return null;
        },
      },
      {
        id: 'n-s1',
        roles: ['submit'],
        rateLimit: { ratePerSec: 10, burst: 10 },
      },
    ],
    {
      limits: {
        circuitBreakerThreshold: 1,
        blacklistCacheTtlMs: 60000,
        blacklistCacheMaxEntries: 50,
      },
    },
  );

  try {
    const client = await connectClient(env.proxyUrl);

    // Byte-aligned Payment tx_blob embedding flagged 20-byte AccountID
    const flaggedBlob = `1200002280000000240000000161400000000000000A8314${flaggedHex}732102AABBCC`;
    const cleanBlob = `1200002280000000240000000261400000000000000A8314${cleanHex}732102AABBCC`;

    // 1. First submit hits n-xrplcluster-bl (higher tokens), gets blacklist error, transparently retries to n-s1
    const r1 = await sendAndWait(client, {
      id: 'sub-bl-1',
      command: 'submit',
      tx_blob: flaggedBlob,
    });
    assert.equal(r1.status, 'success');
    assert.equal(r1._mockNode, 'n-s1');

    const hitsAfterFirst = env.mocks['n-xrplcluster-bl'].receivedCommands.filter(
      (c) => c.command === 'submit',
    ).length;
    assert.equal(hitsAfterFirst, 1);

    const statsAfterFirst = env.proxy.getStats();
    const blNodeStats = statsAfterFirst.nodes.find((n) => n.id === 'n-xrplcluster-bl');
    assert.equal(blNodeStats.circuitState, 'CLOSED');
    assert.equal(blNodeStats.consecutiveFailures, 0);
    assert.equal(blNodeStats.blacklistedCount, 1);
    assert.equal(blNodeStats.blacklistRejections, 1);
    assert.equal(blNodeStats.retriedOut, 1);
    assert.equal(statsAfterFirst.totalRetries, 1);
    assert.equal(statsAfterFirst.blacklistRetries, 1);
    assert.equal(statsAfterFirst.lastRetry?.fromNodeId, 'n-xrplcluster-bl');
    assert.equal(statsAfterFirst.lastRetry?.toNodeId, 'n-s1');
    assert.equal(statsAfterFirst.lastRetry?.reason, 'blacklist');

    // 2. Second submit with same flagged tx_blob skips n-xrplcluster-bl entirely (0 extra hits)
    const r2 = await sendAndWait(client, {
      id: 'sub-bl-2',
      command: 'submit',
      tx_blob: flaggedBlob,
    });
    assert.equal(r2.status, 'success');
    assert.equal(r2._mockNode, 'n-s1');
    const hitsAfterSecond = env.mocks['n-xrplcluster-bl'].receivedCommands.filter(
      (c) => c.command === 'submit',
    ).length;
    assert.equal(hitsAfterSecond, 1);

    const statsAfterSecond = env.proxy.getStats();
    assert.equal(statsAfterSecond.blacklistBypassed, 1);
    assert.equal(
      statsAfterSecond.nodes.find((n) => n.id === 'n-xrplcluster-bl').blacklistBypassed,
      1,
    );

    // 3. Normal non-blacklisted tx_blob continues using n-xrplcluster-bl
    const rClean = await sendAndWait(client, {
      id: 'sub-clean-1',
      command: 'submit',
      tx_blob: cleanBlob,
    });
    assert.equal(rClean.status, 'success');
    assert.equal(rClean._mockNode, 'n-xrplcluster-bl');

    // 4. status === 'success' with tecPATH_DRY (even mentioning blacklist words) MUST NEVER retry
    forceSuccessWithBlacklistedText = true;
    const s1HitsBefore = env.mocks['n-s1'].receivedCommands.filter(
      (c) => c.command === 'submit',
    ).length;
    const rTec = await sendAndWait(client, {
      id: 'sub-tec-1',
      command: 'submit',
      tx_blob: cleanBlob,
    });
    assert.equal(rTec.status, 'success');
    assert.equal(rTec.result.engine_result, 'tecPATH_DRY');
    assert.equal(rTec._mockNode, 'n-xrplcluster-bl');
    const s1HitsAfter = env.mocks['n-s1'].receivedCommands.filter(
      (c) => c.command === 'submit',
    ).length;
    assert.equal(s1HitsAfter, s1HitsBefore);

    // 5. Legacy status === 'error' rpc_error format is also supported
    forceSuccessWithBlacklistedText = false;
    const rpcErrAddr = encodeXrplAccountIdHexToClassic('44'.repeat(20));
    const rpcErrHex = decodeXrplClassicAddressToHex(rpcErrAddr);
    env.mocks['n-xrplcluster-bl'].blacklistResponseStyle = 'rpc_error';
    env.mocks['n-xrplcluster-bl'].blacklistedTargets.set(rpcErrAddr, {
      classic: rpcErrAddr,
      accountIdHex: rpcErrHex,
    });
    const rpcErrBlob = `1200072200000000240000000564D5038D7EA4C68000${'00'.repeat(20)}${rpcErrHex}6540000000000F4240`;
    const rRpcErr = await sendAndWait(client, {
      id: 'sub-rpc-err-1',
      command: 'submit',
      tx_blob: rpcErrBlob,
    });
    assert.equal(rRpcErr.status, 'success');
    assert.equal(rRpcErr._mockNode, 'n-s1');
    assert.equal(env.proxy.getStats().totalRetries, 2);

    client.close();
  } finally {
    await env.teardown();
  }
});

test('24. Blacklist negative cache enforces bounded maxEntries eviction and TTL expiration', async () => {
  const addr1 = encodeXrplAccountIdHexToClassic('11'.repeat(20));
  const addr2 = encodeXrplAccountIdHexToClassic('22'.repeat(20));
  const addr3 = encodeXrplAccountIdHexToClassic('33'.repeat(20));
  assert.ok(addr1 && addr2 && addr3);

  const env = await setupCluster(
    [
      {
        id: 'n-bl-bounded',
        roles: ['submit'],
        rateLimit: { ratePerSec: 100, burst: 100 },
        blacklistedAddresses: [addr1, addr2, addr3],
      },
      {
        id: 'n-clean-peer',
        roles: ['submit'],
        rateLimit: { ratePerSec: 10, burst: 10 },
      },
    ],
    {
      limits: {
        blacklistCacheMaxEntries: 2,
        blacklistCacheTtlMs: 120,
      },
    },
  );

  try {
    const client = await connectClient(env.proxyUrl);

    for (const [idx, addr] of [addr1, addr2, addr3].entries()) {
      const resp = await sendAndWait(client, {
        id: `bl-cap-${idx}`,
        command: 'submit',
        tx_json: { TransactionType: 'Payment', Destination: addr },
      });
      assert.equal(resp.status, 'success');
      assert.equal(resp._mockNode, 'n-clean-peer');
    }

    // LRU cap must hold blacklistedCount <= 2 (addr1 evicted when addr3 was inserted)
    const runtime = env.proxy.nodeManager.getNode('n-bl-bounded');
    assert.equal(runtime.blacklistedTargets.size, 2);
    assert.equal(runtime.blacklistedTargets.has(addr1), false);
    assert.equal(runtime.blacklistedTargets.has(addr2), true);
    assert.equal(runtime.blacklistedTargets.has(addr3), true);

    // Wait past blacklistCacheTtlMs (120ms) -> cache expires & node re-accepts traffic
    await new Promise((r) => setTimeout(r, 160));
    const statsAfterTtl = env.proxy.getStats();
    const blStats = statsAfterTtl.nodes.find((n) => n.id === 'n-bl-bounded');
    assert.equal(blStats.blacklistedCount, 0);

    // Next submit with addr2 will hit n-bl-bounded again (then failover to n-clean-peer)
    const beforeHits = env.mocks['n-bl-bounded'].receivedCommands.filter(
      (c) => c.command === 'submit',
    ).length;
    const afterTtlResp = await sendAndWait(client, {
      id: 'bl-after-ttl',
      command: 'submit',
      tx_json: { TransactionType: 'Payment', Destination: addr2 },
    });
    assert.equal(afterTtlResp.status, 'success');
    const afterHits = env.mocks['n-bl-bounded'].receivedCommands.filter(
      (c) => c.command === 'submit',
    ).length;
    assert.equal(afterHits, beforeHits + 1);

    client.close();
  } finally {
    await env.teardown();
  }
});

test('25. Permanent blacklist cache (ttl=0) and multi-node chain failover (3 blacklisting submit nodes -> s1/s2/honeycluster)', async () => {
  const flaggedIssuer = 'rN1bCPAxHDvyJzvkUso1L2wvXufgE4gXPL';
  const flaggedHex = decodeXrplClassicAddressToHex(flaggedIssuer);
  assert.ok(flaggedHex && flaggedHex.length === 40);

  const env = await setupCluster(
    [
      {
        id: 'n-xrplcluster',
        roles: ['submit'],
        rateLimit: { ratePerSec: 100, burst: 100 },
        blacklistedAddresses: [flaggedIssuer],
      },
      {
        id: 'n-xrplws',
        roles: ['submit'],
        rateLimit: { ratePerSec: 90, burst: 90 },
        blacklistedAddresses: [flaggedIssuer],
      },
      {
        id: 'n-xrpllink',
        roles: ['submit'],
        rateLimit: { ratePerSec: 80, burst: 80 },
        blacklistedAddresses: [flaggedIssuer],
      },
      {
        id: 'n-s1',
        roles: ['submit'],
        rateLimit: { ratePerSec: 20, burst: 20 },
      },
      {
        id: 'n-s2',
        roles: ['submit'],
        rateLimit: { ratePerSec: 20, burst: 20 },
      },
      {
        id: 'n-honey',
        roles: ['submit'],
        rateLimit: { ratePerSec: 20, burst: 20 },
      },
    ],
    {
      limits: {
        ledgerRetryMaxAttempts: 2,
        blacklistCacheTtlMs: 0, // Permanent
        blacklistCacheMaxEntries: 1000,
      },
    },
  );

  try {
    const client = await connectClient(env.proxyUrl);

    // Simulated OfferCreate tx_blob containing a 48-byte IOU Amount (TakerPays/TakerGets with 20-byte Issuer AccountID)
    const offerBlob = `12000722000000002400000005D520000000000000000000000000000000000000000000544F4B454E000000${flaggedHex}6540000000000F4240732102AABBCC`;

    // 1. First OfferCreate fails on n-xrplcluster -> n-xrplws -> n-xrpllink (3 rejections > ledgerRetryMaxAttempts=2) and succeeds on n-s1/n-s2/n-honey
    const r1 = await sendAndWait(client, {
      id: 'offer-bl-1',
      command: 'submit',
      tx_blob: offerBlob,
    });
    assert.equal(r1.status, 'success');
    assert.ok(['n-s1', 'n-s2', 'n-honey'].includes(r1._mockNode));

    for (const blId of ['n-xrplcluster', 'n-xrplws', 'n-xrpllink']) {
      const runtime = env.proxy.nodeManager.getNode(blId);
      assert.equal(runtime.blacklistedTargets.size, 1);
      assert.equal(runtime.blacklistedTargets.get(flaggedIssuer)?.expiresAt, null);
    }

    // 2. Permanent cache must NOT expire after delay
    await new Promise((r) => setTimeout(r, 150));
    const stats = env.proxy.getStats();
    for (const blId of ['n-xrplcluster', 'n-xrplws', 'n-xrpllink']) {
      const st = stats.nodes.find((n) => n.id === blId);
      assert.equal(st.blacklistedCount, 1);
      assert.equal(st.circuitState, 'CLOSED');
    }

    const beforeHits = {
      cluster: env.mocks['n-xrplcluster'].receivedCommands.length,
      ws: env.mocks['n-xrplws'].receivedCommands.length,
      link: env.mocks['n-xrpllink'].receivedCommands.length,
    };

    // 3. Subsequent OfferCreate routes straight to n-s1 / n-s2 / n-honey with 0 hits on any blacklisting node
    const r2 = await sendAndWait(client, {
      id: 'offer-bl-2',
      command: 'submit',
      tx_blob: offerBlob,
    });
    assert.equal(r2.status, 'success');
    assert.ok(['n-s1', 'n-s2', 'n-honey'].includes(r2._mockNode));
    assert.equal(env.mocks['n-xrplcluster'].receivedCommands.length, beforeHits.cluster);
    assert.equal(env.mocks['n-xrplws'].receivedCommands.length, beforeHits.ws);
    assert.equal(env.mocks['n-xrpllink'].receivedCommands.length, beforeHits.link);

    client.close();
  } finally {
    await env.teardown();
  }
});

test('26. Upstream tooBusy/slowDown error retries transparently on healthy peer and applies backpressure', async () => {
  const env = await setupCluster(
    [
      {
        id: 'n-busy-clio',
        roles: ['normal'],
        clioMode: true,
        rateLimit: { ratePerSec: 20, burst: 50 },
      },
      {
        id: 'n-healthy',
        roles: ['normal'],
        rateLimit: { ratePerSec: 20, burst: 20 },
      },
    ],
    {
      limits: {
        circuitBreakerThreshold: 3,
        slowDownRecoveryMs: 5000,
      },
    },
  );

  try {
    const client = await connectClient(env.proxyUrl);
    env.mocks['n-busy-clio'].armLoadError('tooBusy');

    const res = await sendAndWait(client, {
      id: 1131,
      command: 'account_info',
      account: 'rBQkEKFMnBjc19DRaY7ThLJ2woqQManbTt',
      ledger_index: 92450050,
    });

    assert.equal(res.status, 'success');
    assert.equal(res.id, 1131);
    assert.equal(res._mockNode, 'n-healthy');

    const stats = env.proxy.getStats();
    assert.equal(stats.totalRetries, 1);
    assert.equal(stats.lastRetry?.reason, 'tooBusy');
    assert.equal(stats.lastRetry?.fromNodeId, 'n-busy-clio');
    assert.equal(stats.lastRetry?.toNodeId, 'n-healthy');

    const busyStats = stats.nodes.find((n) => n.id === 'n-busy-clio');
    assert.equal(busyStats.isSlowedDown, true);
    assert.equal(busyStats.rateMultiplier, 0.5);
    assert.equal(busyStats.consecutiveFailures, 1);
    assert.equal(busyStats.retriedOut, 1);

    client.close();
  } finally {
    await env.teardown();
  }
});

test('27. Account sticky routing binds account_info and submit to last successful non-BL submit node until TTL expires', async () => {
  const senderAddr = 'rPT1Sjq2YGrBMTttX4GZHjKu9dyfzbpAYe';
  const senderHex = decodeXrplClassicAddressToHex(senderAddr);
  const otherAddr = 'rHb9CJAWyB4rj91VRWn96DkukG4bwdtyTh';
  const otherHex = decodeXrplClassicAddressToHex(otherAddr);
  const destAddr = 'rN1bCPAxHDvyJzvkUso1L2wvXufgE4gXPL';
  const destHex = decodeXrplClassicAddressToHex(destAddr);
  assert.ok(senderHex && otherHex && destHex);

  // Realistic canonical XRPL Payment tx_blob:
  // TransactionType(1,2)=0000, Flags(2,2)=80000000, Sequence(2,4)=00000001,
  // Amount(6,1)=40000000000F4240, Fee(6,8)=400000000000000C,
  // SigningPubKey(7,3)=21+<33 bytes>, Account(8,1)=14+<20 bytes>, Destination(8,3)=14+<20 bytes>
  const makeSignedBlob = (acctHex, destinationHex) =>
    `1200002280000000240000000161400000000000000C68400000000000000C7321${'02'.repeat(33)}8114${acctHex}8314${destinationHex}`;

  const senderBlob = makeSignedBlob(senderHex, destHex);
  const otherPastSeqBlob = makeSignedBlob(otherHex, otherHex);
  assert.equal(extractAccountFromTxBlob(senderBlob), senderAddr);
  assert.equal(extractAccountFromTxBlob(otherPastSeqBlob), otherAddr);

  let failPastSeqOnOther = false;
  const env = await setupCluster(
    [
      {
        id: 'n-bl',
        roles: ['normal', 'submit'],
        rateLimit: { ratePerSec: 10, burst: 100 },
        blacklistedAddresses: [destAddr],
      },
      {
        id: 'n-sticky-ok',
        roles: ['normal', 'submit'],
        rateLimit: { ratePerSec: 5, burst: 30 },
      },
      {
        id: 'n-other',
        roles: ['normal', 'submit'],
        rateLimit: { ratePerSec: 5, burst: 29 },
        submitResponder: (_req, nodeId) => {
          if (failPastSeqOnOther) {
            return {
              status: 'success',
              type: 'response',
              result: {
                accepted: false,
                applied: false,
                broadcast: false,
                kept: false,
                queued: false,
                engine_result: 'tefPAST_SEQ',
                engine_result_code: -190,
                engine_result_message: 'This sequence number has already passed.',
                tx_json: { Account: otherAddr, TransactionType: 'Payment' },
              },
              _mockNode: nodeId,
            };
          }
          return null;
        },
      },
    ],
    {
      limits: {
        accountStickyTtlMs: 250,
        accountStickyWaitMs: 150,
        blacklistCacheTtlMs: 60000,
      },
    },
  );

  try {
    const client = await connectClient(env.proxyUrl);

    // 1. First submit for senderAddr hits n-bl (BL rejection) -> retries onto n-sticky-ok (30 > 29) and succeeds
    const r1 = await sendAndWait(client, {
      id: 'sticky-sub-1',
      command: 'submit',
      tx_blob: senderBlob,
    });
    assert.equal(r1.status, 'success');
    assert.equal(r1._mockNode, 'n-sticky-ok');
    assert.equal(env.proxy.getStats().accountStickyCount, 1);

    // Even though n-other now has more tokens (29 > 28) and n-bl has 98 tokens,
    // subsequent account_info and submit for senderAddr MUST route to n-sticky-ok!
    const ai1 = await sendAndWait(client, {
      id: 'sticky-ai-1',
      command: 'account_info',
      account: senderAddr,
      ledger_index: 'current',
    });
    assert.equal(ai1.status, 'success');
    assert.equal(ai1._mockNode, 'n-sticky-ok');

    const r2 = await sendAndWait(client, {
      id: 'sticky-sub-2',
      command: 'submit',
      tx_blob: senderBlob,
    });
    assert.equal(r2.status, 'success');
    assert.equal(r2._mockNode, 'n-sticky-ok');

    // 2. Different account is NOT bound to n-sticky-ok
    const aiOther = await sendAndWait(client, {
      id: 'other-ai-1',
      command: 'account_info',
      account: otherAddr,
    });
    assert.equal(aiOther.status, 'success');
    assert.equal(aiOther._mockNode, 'n-bl');

    // 3. Failed submit (tefPAST_SEQ) must NOT record sticky for otherAddr
    // Drain n-bl isn't needed; make tefPAST_SEQ return from n-other via direct test or disable n-bl/n-sticky-ok temporarily
    env.proxy.nodeManager.getNode('n-bl').tripCircuit();
    env.proxy.nodeManager.getNode('n-sticky-ok').tripCircuit();
    failPastSeqOnOther = true;
    const rPast = await sendAndWait(client, {
      id: 'other-past-seq',
      command: 'submit',
      tx_blob: otherPastSeqBlob,
    });
    assert.equal(rPast.result.engine_result, 'tefPAST_SEQ');
    assert.equal(env.proxy.nodeManager.getStickyNodeId(otherAddr), null);
    assert.equal(env.proxy.getStats().accountStickyCount, 1);

    // Restore nodes and wait for sticky TTL to expire
    env.proxy.nodeManager.getNode('n-bl').setCircuitState('CLOSED');
    env.proxy.nodeManager.getNode('n-sticky-ok').setCircuitState('CLOSED');
    await new Promise((r) => setTimeout(r, 300));
    assert.equal(env.proxy.getStats().accountStickyCount, 0);

    // After TTL expires, senderAddr account_info returns to normal highest-token routing (n-bl)
    const aiAfterExpiry = await sendAndWait(client, {
      id: 'sticky-ai-expired',
      command: 'account_info',
      account: senderAddr,
    });
    assert.equal(aiAfterExpiry.status, 'success');
    assert.equal(aiAfterExpiry._mockNode, 'n-bl');

    client.close();
  } finally {
    await env.teardown();
  }
});

test('28. Batch of 10 sequential orders exceeding burst stays on sticky node via short-wait hold, and falls back if sticky node trips OPEN', async () => {
  const senderAddr = 'rPT1Sjq2YGrBMTttX4GZHjKu9dyfzbpAYe';
  const senderHex = decodeXrplClassicAddressToHex(senderAddr);
  const destHex = decodeXrplClassicAddressToHex('rHb9CJAWyB4rj91VRWn96DkukG4bwdtyTh');
  const signedBlob = `1200002280000000240000000168400000000000000C7321${'02'.repeat(33)}8114${senderHex}8314${destHex}`;

  const env = await setupCluster(
    [
      {
        id: 'n-sticky',
        roles: ['normal', 'submit'],
        // burst=20 holds 5 orders (account_info=2 + submit=2 => 4/order).
        // Orders 6..10 need token refill (2 tokens at 25/s = 80ms < accountStickyWaitMs=400ms).
        rateLimit: { ratePerSec: 25, burst: 20 },
      },
      {
        id: 'n-peer',
        roles: ['normal', 'submit'],
        rateLimit: { ratePerSec: 100, burst: 15 },
      },
    ],
    {
      limits: {
        accountStickyTtlMs: 15000,
        accountStickyWaitMs: 400,
        queueMaxWaitMs: 1800,
      },
    },
  );

  try {
    const client = await connectClient(env.proxyUrl);

    // Order 1 submit initializes sticky to n-sticky (20 > 15)
    const firstSubmit = await sendAndWait(client, {
      id: 'batch-init',
      command: 'submit',
      tx_blob: signedBlob,
    });
    assert.equal(firstSubmit._mockNode, 'n-sticky');

    // Run 10 sequential (account_info -> submit) orders = 40 tokens > burst=20!
    // Every single request must stay on n-sticky without jumping to n-peer on order #6.
    for (let i = 1; i <= 10; i += 1) {
      const ai = await sendAndWait(client, {
        id: `batch-ai-${i}`,
        command: 'account_info',
        account: senderAddr,
        ledger_index: 'current',
      });
      assert.equal(ai.status, 'success');
      assert.equal(ai._mockNode, 'n-sticky', `Order #${i} account_info jumped off sticky node`);

      const sub = await sendAndWait(client, {
        id: `batch-sub-${i}`,
        command: 'submit',
        tx_blob: signedBlob,
      });
      assert.equal(sub.status, 'success');
      assert.equal(sub._mockNode, 'n-sticky', `Order #${i} submit jumped off sticky node`);
    }

    assert.equal(env.mocks['n-peer'].receivedCommands.length, 0);

    // If sticky node trips OPEN, next request immediately falls back to n-peer without waiting
    env.proxy.nodeManager.getNode('n-sticky').tripCircuit();
    const fallbackAi = await sendAndWait(client, {
      id: 'batch-fallback-ai',
      command: 'account_info',
      account: senderAddr,
      ledger_index: 'current',
    });
    assert.equal(fallbackAi.status, 'success');
    assert.equal(fallbackAi._mockNode, 'n-peer');

    client.close();
  } finally {
    await env.teardown();
  }
});

test('29. Node hideWsUrl defaults to false and redacts wsUrl from stats when true without affecting connectivity', async () => {
  const defaultCfg = createConfig();
  for (const node of defaultCfg.nodes) {
    assert.equal(node.hideWsUrl, false);
  }

  const env = await setupCluster([
    {
      id: 'n-private',
      roles: ['normal'],
      hideWsUrl: true,
      rateLimit: { ratePerSec: 20, burst: 20 },
    },
    {
      id: 'n-public',
      roles: ['normal'],
      rateLimit: { ratePerSec: 20, burst: 10 },
    },
  ]);

  try {
    const stats = env.proxy.getStats();
    const priv = stats.nodes.find((n) => n.id === 'n-private');
    const pub = stats.nodes.find((n) => n.id === 'n-public');

    assert.equal(priv.hideWsUrl, true);
    assert.equal(priv.wsUrl, null);
    assert.equal(pub.hideWsUrl, false);
    assert.equal(pub.wsUrl, env.mocks['n-public'].wsUrl);

    const client = await connectClient(env.proxyUrl);
    const resp = await sendAndWait(client, { id: 'priv-1', command: 'ping' });
    assert.equal(resp.status, 'success');
    assert.equal(resp._mockNode, 'n-private');
    client.close();
  } finally {
    await env.teardown();
  }
});

test('30. Incomplete server_info missing validated_ledger.base_fee_xrp retries on healthy peer and is never cached', async () => {
  const http = await import('node:http');
  const { WebSocketServer } = await import('ws');

  let returnIncomplete = true;
  const srv = http.createServer();
  const wss = new WebSocketServer({ server: srv });
  wss.on('connection', (ws) => {
    ws.on('message', (raw) => {
      const req = JSON.parse(raw.toString('utf8'));
      if (req.command === 'server_info') {
        ws.send(
          JSON.stringify({
            id: req.id,
            status: 'success',
            type: 'response',
            result: {
              info: returnIncomplete
                ? {
                    build_version: '2.3.0',
                    complete_ledgers: 'empty',
                    server_state: 'connected',
                  }
                : {
                    build_version: '2.3.0',
                    complete_ledgers: '32570-92450100',
                    server_state: 'full',
                    validated_ledger: {
                      seq: 92450100,
                      base_fee_xrp: 0.00001,
                    },
                  },
            },
            _mockNode: 'n-syncing',
          }),
        );
      }
    });
  });

  await new Promise((r) => srv.listen(0, '127.0.0.1', r));
  const syncingPort = srv.address().port;

  const healthyMock = new MockXrpldNode({
    id: 'n-healthy-info',
    roles: ['normal'],
    ledgerIndex: 92450100,
  });
  const healthyUrl = await healthyMock.start(0);

  const cfg = createConfig({
    server: { host: '127.0.0.1', port: 0, heartbeatIntervalMs: 0, statsLogIntervalMs: 0 },
    ledgerStream: { enabled: false, shareWithClients: false },
    cache: { enabled: true, ttlMs: 80, commands: ['server_info'] },
    nodes: [
      {
        id: 'n-syncing',
        wsUrl: `ws://127.0.0.1:${syncingPort}/`,
        roles: ['normal'],
        poolSize: 1,
        maxPathConns: 0,
        maxSubscribeConns: 0,
        rateLimit: { ratePerSec: 30, burst: 50 },
      },
      {
        id: 'n-healthy-info',
        wsUrl: healthyUrl,
        roles: ['normal'],
        poolSize: 1,
        maxPathConns: 0,
        maxSubscribeConns: 0,
        rateLimit: { ratePerSec: 30, burst: 20 },
      },
    ],
  });

  const proxy = new ProxyServer(cfg);
  const addr = await proxy.start();
  const proxyUrl = `ws://127.0.0.1:${addr.port}/`;

  try {
    const client = await connectClient(proxyUrl);

    // 1. n-syncing returns server_info without validated_ledger.base_fee_xrp -> retries onto n-healthy-info
    const resp = await sendAndWait(client, { id: 'si-1', command: 'server_info' });
    assert.equal(resp.status, 'success');
    assert.equal(resp._mockNode, 'n-healthy-info');
    assert.equal(resp.result.info.validated_ledger.base_fee_xrp, 0.00001);
    assert.equal(proxy.getStats().totalRetries, 1);
    assert.equal(proxy.getStats().lastRetry?.reason, 'incompleteServerInfo');

    // Expire valid si-1 cache entry, then trip n-healthy-info so only incomplete server_info is returned
    await new Promise((r) => setTimeout(r, 110));
    proxy.nodeManager.getNode('n-healthy-info').tripCircuit();
    const badResp = await sendAndWait(client, { id: 'si-2', command: 'server_info' });
    assert.equal(badResp.result.info.validated_ledger, undefined);
    assert.equal(proxy.getStats().cache.size, 0);

    // Once n-syncing finishes syncing, next call fetches fresh valid server_info instead of stale cache
    returnIncomplete = false;
    const goodResp = await sendAndWait(client, { id: 'si-3', command: 'server_info' });
    assert.equal(goodResp.result.info.validated_ledger.base_fee_xrp, 0.00001);
    assert.equal(proxy.getStats().cache.size, 1);

    client.close();
  } finally {
    await proxy.shutdown();
    wss.clients.forEach((ws) => ws.terminate());
    await new Promise((r) => wss.close(() => r()));
    await new Promise((r) => srv.close(() => r()));
    await healthyMock.stop();
  }
});

test('31. Upstream connection closed mid-request (upstreamUnavailable) transparently retries on healthy peer', async () => {
  const http = await import('node:http');
  const { WebSocketServer } = await import('ws');

  let dropNextRequest = false;
  const dropSrv = http.createServer();
  const dropWss = new WebSocketServer({ server: dropSrv });
  dropWss.on('connection', (ws) => {
    ws.on('message', (raw) => {
      const req = JSON.parse(raw.toString('utf8'));
      if (dropNextRequest) {
        // Close socket mid-flight to trigger Upstream node "n-drop" connection closed (upstreamUnavailable)
        ws.terminate();
        return;
      }
      if (req.command === 'submit') {
        ws.send(
          JSON.stringify({
            id: req.id,
            status: 'success',
            type: 'response',
            result: {
              accepted: true,
              engine_result: 'tesSUCCESS',
              tx_json: { Account: 'rPT1Sjq2YGrBMTttX4GZHjKu9dyfzbpAYe', TransactionType: 'Payment' },
            },
            _mockNode: 'n-drop',
          }),
        );
      } else {
        ws.send(
          JSON.stringify({
            id: req.id,
            status: 'success',
            type: 'response',
            result: { account_data: { Sequence: 10 } },
            _mockNode: 'n-drop',
          }),
        );
      }
    });
  });

  await new Promise((r) => dropSrv.listen(0, '127.0.0.1', r));
  const dropPort = dropSrv.address().port;

  const healthyMock = new MockXrpldNode({
    id: 'n-healthy-peer',
    roles: ['normal', 'submit'],
    ledgerIndex: 92450100,
  });
  const healthyUrl = await healthyMock.start(0);

  const cfg = createConfig({
    server: { host: '127.0.0.1', port: 0, heartbeatIntervalMs: 0, statsLogIntervalMs: 0 },
    ledgerStream: { enabled: false, shareWithClients: false },
    limits: {
      circuitBreakerThreshold: 5,
      reconnectBaseDelayMs: 30,
      reconnectMaxDelayMs: 60,
      accountStickyTtlMs: 15000,
      accountStickyWaitMs: 300,
    },
    nodes: [
      {
        id: 'n-drop',
        wsUrl: `ws://127.0.0.1:${dropPort}/`,
        roles: ['normal', 'submit'],
        poolSize: 1,
        maxPathConns: 0,
        maxSubscribeConns: 0,
        rateLimit: { ratePerSec: 30, burst: 50 },
      },
      {
        id: 'n-healthy-peer',
        wsUrl: healthyUrl,
        roles: ['normal', 'submit'],
        poolSize: 1,
        maxPathConns: 0,
        maxSubscribeConns: 0,
        rateLimit: { ratePerSec: 30, burst: 20 },
      },
    ],
  });

  const proxy = new ProxyServer(cfg);
  const addr = await proxy.start();
  const proxyUrl = `ws://127.0.0.1:${addr.port}/`;

  try {
    const client = await connectClient(proxyUrl);

    // First submit succeeds on n-drop and sets sticky for the account to n-drop
    const s1 = await sendAndWait(client, {
      id: 'drop-init',
      command: 'submit',
      tx_json: { Account: 'rPT1Sjq2YGrBMTttX4GZHjKu9dyfzbpAYe', TransactionType: 'Payment' },
    });
    assert.equal(s1.status, 'success');
    assert.equal(s1._mockNode, 'n-drop');
    assert.equal(proxy.nodeManager.getStickyNodeId('rPT1Sjq2YGrBMTttX4GZHjKu9dyfzbpAYe'), 'n-drop');

    // Now arm socket termination on n-drop -> account_info hits sticky n-drop, drops mid-flight,
    // and transparently retries onto n-healthy-peer!
    dropNextRequest = true;
    const ai = await sendAndWait(client, {
      id: 'drop-ai-retry',
      command: 'account_info',
      account: 'rPT1Sjq2YGrBMTttX4GZHjKu9dyfzbpAYe',
    });
    assert.equal(ai.status, 'success');
    assert.equal(ai._mockNode, 'n-healthy-peer');

    const statsAfterAi = proxy.getStats();
    assert.equal(statsAfterAi.totalRetries, 1);
    assert.equal(statsAfterAi.lastRetry?.reason, 'upstreamUnavailable');
    assert.equal(statsAfterAi.lastRetry?.fromNodeId, 'n-drop');
    assert.equal(statsAfterAi.lastRetry?.toNodeId, 'n-healthy-peer');
    assert.equal(statsAfterAi.nodes.find((n) => n.id === 'n-drop').retriedOut, 1);
    assert.equal(proxy.nodeManager.getStickyNodeId('rPT1Sjq2YGrBMTttX4GZHjKu9dyfzbpAYe'), null);

    // Wait briefly for n-drop to reconnect, then verify submit also retries when n-drop terminates mid-flight
    await new Promise((r) => setTimeout(r, 80));
    const s2 = await sendAndWait(client, {
      id: 'drop-sub-retry',
      command: 'submit',
      tx_json: { Account: 'rPT1Sjq2YGrBMTttX4GZHjKu9dyfzbpAYe', TransactionType: 'Payment' },
    });
    assert.equal(s2.status, 'success');
    assert.equal(s2._mockNode, 'n-healthy-peer');
    assert.equal(
      proxy.nodeManager.getStickyNodeId('rPT1Sjq2YGrBMTttX4GZHjKu9dyfzbpAYe'),
      'n-healthy-peer',
    );

    // If no healthy peer remains (n-healthy-peer OPEN) and n-drop drops, upstreamUnavailable is returned cleanly
    await new Promise((r) => setTimeout(r, 80));
    proxy.nodeManager.getNode('n-healthy-peer').tripCircuit();
    const noPeerErr = await sendAndWait(client, {
      id: 'drop-no-peer',
      command: 'account_info',
      account: 'rPT1Sjq2YGrBMTttX4GZHjKu9dyfzbpAYe',
    });
    assert.equal(noPeerErr.status, 'error');
    assert.equal(noPeerErr.error, 'upstreamUnavailable');

    client.close();
  } finally {
    await proxy.shutdown();
    dropWss.clients.forEach((ws) => ws.terminate());
    await new Promise((r) => dropWss.close(() => r()));
    await new Promise((r) => dropSrv.close(() => r()));
    await healthyMock.stop();
  }
});

test('32. Excessively lagging nodes (> maxSafeLedgerLag) are marked out-of-sync and skipped for normal, sticky, and stateful queries until caught up', async () => {
  const env = await setupCluster(
    [
      {
        id: 'n-lag-far',
        roles: ['normal', 'submit', 'path'],
        ledgerIndex: 92450050, // lag = 50 > maxSafeLedgerLag (15)
        maxPathConns: 2,
        rateLimit: { ratePerSec: 30, burst: 50 },
      },
      {
        id: 'n-synced-tip',
        roles: ['normal', 'submit', 'path'],
        ledgerIndex: 92450100,
        maxPathConns: 2,
        rateLimit: { ratePerSec: 30, burst: 15 },
      },
    ],
    {
      cache: { enabled: false },
      ledgerStream: { enabled: true, shareWithClients: false },
      limits: {
        maxSafeLedgerLag: 15,
        accountStickyTtlMs: 15000,
        accountStickyWaitMs: 300,
      },
    },
  );

  try {
    await new Promise((r) => setTimeout(r, 80));

    const initialStats = env.proxy.getStats();
    assert.equal(initialStats.healthyNodes, 1);
    const lagNodeStat = initialStats.nodes.find((n) => n.id === 'n-lag-far');
    const syncedNodeStat = initialStats.nodes.find((n) => n.id === 'n-synced-tip');
    assert.equal(lagNodeStat.isLagging, true);
    assert.equal(lagNodeStat.ledgerLag, 50);
    assert.equal(syncedNodeStat.isLagging, false);
    assert.equal(syncedNodeStat.ledgerLag, 0);

    const client = await connectClient(env.proxyUrl);
    const lagCmdsBefore = env.mocks['n-lag-far'].receivedCommands.length;

    // 1. Normal queries & submit skip n-lag-far even though it has higher burst tokens
    const rAi = await sendAndWait(client, {
      id: 'lag-ai',
      command: 'account_info',
      account: 'rLagTestAccount1',
    });
    assert.equal(rAi.status, 'success');
    assert.equal(rAi._mockNode, 'n-synced-tip');

    const rBook = await sendAndWait(client, {
      id: 'lag-book',
      command: 'book_offers',
      taker_gets: { currency: 'XRP' },
      taker_pays: { currency: 'USD', issuer: 'rvYAfWj5gh67oV6fW32ZzP3Aw4Eubs59B' },
    });
    assert.equal(rBook.status, 'success');
    assert.equal(rBook._mockNode, 'n-synced-tip');

    const rSub = await sendAndWait(client, {
      id: 'lag-sub',
      command: 'submit',
      tx_json: { Account: 'rLagTestAccount1', TransactionType: 'Payment' },
    });
    assert.equal(rSub.status, 'success');
    assert.equal(rSub._mockNode, 'n-synced-tip');

    // Stateful path_find also selects n-synced-tip instead of n-lag-far
    const rPath = await sendAndWait(client, {
      id: 'lag-path',
      command: 'path_find',
      subcommand: 'create',
      source_account: 'rLagTestAccount1',
      destination_account: 'rDest',
      destination_amount: '1000',
    });
    assert.equal(rPath.status, 'success');
    assert.equal(rPath._mockNode, 'n-synced-tip');
    await sendAndWait(client, { id: 'lag-path-close', command: 'path_find', subcommand: 'close' });

    assert.equal(env.mocks['n-lag-far'].receivedCommands.length, lagCmdsBefore);

    // 2. If a sticky account node later falls behind > 15 ledgers, sticky skips it and fails over
    env.proxy.nodeManager.recordAccountSticky('rStickyLagAcct', 'n-lag-far');
    const rStickyAi = await sendAndWait(client, {
      id: 'lag-sticky-ai',
      command: 'account_info',
      account: 'rStickyLagAcct',
    });
    assert.equal(rStickyAi.status, 'success');
    assert.equal(rStickyAi._mockNode, 'n-synced-tip');

    // 3. When n-lag-far catches up within maxSafeLedgerLag (92450095 -> lag=5 <= 15), it recovers
    env.mocks['n-lag-far'].emitLedgerClosed(92450095);
    await new Promise((r) => setTimeout(r, 40));

    const recoveredStats = env.proxy.getStats();
    assert.equal(recoveredStats.healthyNodes, 2);
    assert.equal(recoveredStats.nodes.find((n) => n.id === 'n-lag-far').isLagging, false);
    assert.equal(recoveredStats.nodes.find((n) => n.id === 'n-lag-far').ledgerLag, 5);

    const rRecovered = await sendAndWait(client, {
      id: 'lag-recovered',
      command: 'account_info',
      account: 'rOtherAccount',
    });
    assert.equal(rRecovered.status, 'success');
    assert.equal(rRecovered._mockNode, 'n-lag-far');

    // 4. Fallback: if n-lag-far falls behind again AND n-synced-tip trips OPEN, n-lag-far still serves
    env.mocks['n-synced-tip'].emitLedgerClosed(92450150);
    await new Promise((r) => setTimeout(r, 40));
    assert.equal(env.proxy.getStats().nodes.find((n) => n.id === 'n-lag-far').isLagging, true);

    env.proxy.nodeManager.getNode('n-synced-tip').tripCircuit();
    const rFallback = await sendAndWait(client, {
      id: 'lag-fallback',
      command: 'account_info',
      account: 'rFallbackAccount',
    });
    assert.equal(rFallback.status, 'success');
    assert.equal(rFallback._mockNode, 'n-lag-far');

    client.close();
  } finally {
    await env.teardown();
  }
});









