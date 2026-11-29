import WebSocket from 'ws';
import { applyResponseId, extractRequestId } from './errors.js';
import { BoundedRateQueue, TokenBucket } from './rateLimiter.js';
import {
  extractAccountFromRequest,
  extractBlacklistRejection,
  isSuccessfulSubmitResponse,
  payloadMatchesBlacklistedTargets,
} from './xrplCodec.js';

function createProxyError(code, message) {
  const err = new Error(message);
  err.code = code;
  return err;
}

function isClioCurrentRejection(msg) {
  return Boolean(
    msg &&
      msg.status === 'error' &&
      typeof msg.error_message === 'string' &&
      /clio/i.test(msg.error_message) &&
      /validated/i.test(msg.error_message),
  );
}

function isLedgerNotFoundError(msg) {
  return Boolean(
    msg &&
      msg.status === 'error' &&
      (msg.error === 'lgrNotFound' || msg.error === 'ledgerNotFound'),
  );
}

function isUpstreamLoadRejection(msg) {
  return Boolean(
    msg &&
      msg.status === 'error' &&
      ['tooBusy', 'slowDown', 'highLoad'].includes(msg.error),
  );
}

function isIncompleteServerInfoResponse(payload, msg) {
  if (payload?.command !== 'server_info' || !msg || msg.status !== 'success') {
    return false;
  }
  const baseFeeXrp = msg.result?.info?.validated_ledger?.base_fee_xrp;
  return typeof baseFeeXrp !== 'number' || !Number.isFinite(baseFeeXrp);
}

class UpstreamPoolConnection {
  constructor(node, index, manager) {
    this.node = node;
    this.index = index;
    this.manager = manager;
    this.ws = null;
    this.outboundQueue = [];
    this.pingTimer = null;
    this.pongTimer = null;
    this.missedPongs = 0;
    this.reconnectTimer = null;
    this.reconnectAttempts = 0;
    this.destroyed = false;
    this.hasConnectedOnce = false;
    this.ledgerSubscribed = false;
  }

  get isOpen() {
    return Boolean(this.ws && this.ws.readyState === WebSocket.OPEN);
  }

  get isConnecting() {
    return Boolean(this.ws && this.ws.readyState === WebSocket.CONNECTING);
  }

  connect() {
    if (this.destroyed) return;
    if (this.ws && (this.ws.readyState === WebSocket.OPEN || this.ws.readyState === WebSocket.CONNECTING)) {
      return;
    }

    let ws;
    try {
      ws = new WebSocket(this.node.wsUrl, {
        handshakeTimeout: Math.min(this.manager.limits.requestTimeoutMs, 10000),
      });
    } catch (err) {
      this.handleFailure(err);
      this.scheduleReconnect();
      return;
    }

    this.ws = ws;

    const onOpen = () => {
      if (this.destroyed || this.ws !== ws) return;
      this.reconnectAttempts = 0;
      this.missedPongs = 0;
      this.hasConnectedOnce = true;
      this.ledgerSubscribed = false;
      this.node.onPoolConnected();
      this.startPing();
      this.flushOutboundQueue();
      if (this.index === 0 && this.manager.isLedgerStreamEnabled()) {
        this.manager.subscribePoolLedger(this.node, this);
      }
    };

    const onPong = () => {
      if (this.destroyed || this.ws !== ws) return;
      this.missedPongs = 0;
      this.stopPongTimer();
    };

    const onMessage = (rawData) => {
      if (this.destroyed || this.ws !== ws) return;
      this.missedPongs = 0;
      this.stopPongTimer();
      this.manager.handlePoolMessage(this.node, this, rawData);
    };

    const onError = () => {
      // Close event handles cleanup & failure recording
    };

    const onClose = () => {
      this.stopPing();
      this.missedPongs = 0;
      this.ledgerSubscribed = false;
      ws.removeAllListeners();
      if (this.ws === ws) {
        this.ws = null;
      }

      if (!this.destroyed) {
        this.node.recordFailure('poolDisconnect');
        this.scheduleReconnect();
      }

      const pendingError = createProxyError(
        'upstreamUnavailable',
        `Upstream node "${this.node.id}" connection closed`,
      );
      pendingError.node = this.node;
      this.rejectPendingForConn(pendingError);
      this.rejectOutboundQueue(pendingError);
    };

    ws.on('open', onOpen);
    ws.on('pong', onPong);
    ws.on('message', onMessage);
    ws.on('error', onError);
    ws.on('close', onClose);
  }

  stopPongTimer() {
    if (this.pongTimer) {
      clearTimeout(this.pongTimer);
      this.pongTimer = null;
    }
  }

  startPing() {
    this.stopPing();
    const intervalMs = this.manager.limits.upstreamPingIntervalMs;
    if (!intervalMs || intervalMs <= 0) return;

    const rawPongTimeout = this.manager.limits.upstreamPongTimeoutMs ?? 10000;
    const pongTimeoutMs = Math.max(
      10,
      Math.min(rawPongTimeout, Math.max(10, intervalMs - 10)),
    );
    const maxMissed = Math.max(1, this.manager.limits.upstreamMaxMissedPongs ?? 2);

    this.pingTimer = setInterval(() => {
      const socket = this.ws;
      if (!socket || socket.readyState !== WebSocket.OPEN) return;

      this.stopPongTimer();
      try {
        socket.ping();
      } catch {
        return;
      }

      this.pongTimer = setTimeout(() => {
        this.pongTimer = null;
        if (this.destroyed || this.ws !== socket || socket.readyState !== WebSocket.OPEN) {
          return;
        }
        this.missedPongs += 1;
        if (this.missedPongs >= maxMissed) {
          console.warn(
            `[proxy] Upstream node "${this.node.id}" missed ${this.missedPongs} pongs, terminating dead connection`,
          );
          this.stopPing();
          try {
            socket.terminate();
          } catch {
            // ignore
          }
        }
      }, pongTimeoutMs);

      if (typeof this.pongTimer.unref === 'function') {
        this.pongTimer.unref();
      }
    }, intervalMs);

    if (typeof this.pingTimer.unref === 'function') {
      this.pingTimer.unref();
    }
  }

  stopPing() {
    this.stopPongTimer();
    if (this.pingTimer) {
      clearInterval(this.pingTimer);
      this.pingTimer = null;
    }
  }

  scheduleReconnect() {
    if (this.destroyed || this.reconnectTimer) return;
    const base = this.manager.limits.reconnectBaseDelayMs;
    const max = this.manager.limits.reconnectMaxDelayMs;
    const exp = Math.min(max, base * Math.pow(2, this.reconnectAttempts));
    const jitter = 0.5 + Math.random() * 0.5;
    const delay = Math.max(50, Math.round(exp * jitter));
    this.reconnectAttempts += 1;

    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      this.connect();
    }, delay);

    if (typeof this.reconnectTimer.unref === 'function') {
      this.reconnectTimer.unref();
    }
  }

  sendRaw(serialized) {
    if (this.destroyed) {
      return false;
    }
    if (this.isOpen) {
      try {
        this.ws.send(serialized);
        return true;
      } catch {
        return false;
      }
    }
    if (this.isConnecting) {
      this.outboundQueue.push(serialized);
      return true;
    }
    return false;
  }

  flushOutboundQueue() {
    while (this.outboundQueue.length > 0 && this.isOpen) {
      const msg = this.outboundQueue.shift();
      try {
        this.ws.send(msg);
      } catch {
        break;
      }
    }
  }

  rejectOutboundQueue(err) {
    while (this.outboundQueue.length > 0) {
      const msg = this.outboundQueue.shift();
      try {
        const parsed = JSON.parse(msg);
        if (parsed && parsed.id !== undefined) {
          this.manager.rejectPendingById(parsed.id, err);
        }
      } catch {
        // ignore
      }
    }
  }

  rejectPendingForConn(err) {
    this.manager.rejectPendingByConn(this, err);
  }

  handleFailure() {
    this.node.recordFailure('poolConnectError');
  }

  destroy() {
    this.destroyed = true;
    this.stopPing();
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    const err = createProxyError('upstreamUnavailable', 'Proxy is shutting down');
    this.rejectPendingForConn(err);
    this.rejectOutboundQueue(err);
    if (this.ws) {
      const socket = this.ws;
      this.ws = null;
      socket.removeAllListeners();
      try {
        if (
          socket.readyState === WebSocket.OPEN ||
          socket.readyState === WebSocket.CONNECTING
        ) {
          socket.terminate();
        }
      } catch {
        // ignore
      }
    }
  }
}

export class NodeRuntime {
  constructor(nodeConfig, limits, manager) {
    this.id = nodeConfig.id;
    this.wsUrl = nodeConfig.wsUrl;
    this.hideWsUrl = Boolean(nodeConfig.hideWsUrl);
    this.roles = [...nodeConfig.roles];
    this.poolSize = nodeConfig.poolSize ?? 2;
    this.maxPathConns = nodeConfig.maxPathConns ?? 0;
    this.maxSubscribeConns = nodeConfig.maxSubscribeConns ?? 0;
    this.limits = limits;
    this.manager = manager;

    this.bucket = new TokenBucket({
      ratePerSec: nodeConfig.rateLimit?.ratePerSec ?? 15,
      burst: nodeConfig.rateLimit?.burst ?? 30,
      slowDownRecoveryMs: limits.slowDownRecoveryMs,
    });

    this.pool = [];
    this.rrIndex = 0;

    // Circuit breaker state
    this.circuitState = 'CLOSED'; // CLOSED | OPEN | HALF_OPEN
    this.consecutiveFailures = 0;
    this.cooldownUntil = null;
    this.cooldownTimer = null;
    this.halfOpenInFlight = false;

    // Stateful slots
    this.activePathConns = 0;
    this.activeSubscribeConns = 0;

    // Telemetry & ledger capability learning
    this.totalRequests = 0;
    this.totalErrors = 0;
    this.requestTimestamps = [];
    this.lastLoadWarningAt = null;
    this.lastErrorMessage = null;
    this.lastValidatedSeq = null;
    this.lastValidatedAt = null;
    this.lastLagProbeAt = 0;
    this.clioVersion = null;
    this.currentRejectedUntil = 0;
    this.ledgerStreamSupported = true;
    this.blacklistedTargets = new Map();
    this.retriedOut = 0;
    this.blacklistRejections = 0;
    this.blacklistBypassed = 0;
  }

  onPoolConnected() {
    this.currentRejectedUntil = 0;
    this.clioVersion = null;
    this.ledgerStreamSupported = true;
    this.lastLagProbeAt = 0;
  }

  isCurrentRejected(now = Date.now()) {
    return this.currentRejectedUntil > now;
  }

  markCurrentRejected(cooldownMs = this.limits.clioCooldownMs ?? 120000) {
    this.currentRejectedUntil = Date.now() + cooldownMs;
  }

  pruneExpiredBlacklistedTargets(now = Date.now()) {
    for (const [classic, entry] of this.blacklistedTargets.entries()) {
      if (entry.expiresAt !== null && entry.expiresAt <= now) {
        this.blacklistedTargets.delete(classic);
      }
    }
  }

  recordBlacklistedAddresses(addresses, now = Date.now()) {
    if (!Array.isArray(addresses) || addresses.length === 0) return;
    this.pruneExpiredBlacklistedTargets(now);
    const rawTtl = this.limits.blacklistCacheTtlMs;
    const ttlMs = rawTtl === undefined || rawTtl === null ? 0 : rawTtl;
    const maxEntries = Math.max(1, this.limits.blacklistCacheMaxEntries ?? 1000);
    const expiresAt = ttlMs > 0 ? now + ttlMs : null;

    for (const item of addresses) {
      if (!item || !item.classic || !item.accountIdHex) continue;
      if (this.blacklistedTargets.has(item.classic)) {
        this.blacklistedTargets.delete(item.classic);
      }
      this.blacklistedTargets.set(item.classic, {
        classic: item.classic,
        accountIdHex: item.accountIdHex,
        expiresAt,
      });
    }

    while (this.blacklistedTargets.size > maxEntries) {
      const oldestKey = this.blacklistedTargets.keys().next().value;
      if (oldestKey === undefined) break;
      this.blacklistedTargets.delete(oldestKey);
    }
  }

  hasAnyBlacklistedTarget(payload, now = Date.now()) {
    if (this.blacklistedTargets.size === 0 || !payload) return false;
    this.pruneExpiredBlacklistedTargets(now);
    if (this.blacklistedTargets.size === 0) return false;
    return payloadMatchesBlacklistedTargets(payload, this.blacklistedTargets);
  }

  extractLedgerSnapshot(obj) {
    if (!obj || typeof obj !== 'object') return null;
    const rawSeq = obj.ledger_index;
    if (typeof rawSeq !== 'number' || !Number.isFinite(rawSeq) || rawSeq <= 0) {
      return null;
    }
    const seq = Math.trunc(rawSeq);
    const snapshot = { ledger_index: seq };
    if (typeof obj.ledger_hash === 'string') snapshot.ledger_hash = obj.ledger_hash;
    if (typeof obj.ledger_time === 'number') snapshot.ledger_time = obj.ledger_time;
    if (typeof obj.fee_base === 'number') snapshot.fee_base = obj.fee_base;
    if (typeof obj.fee_ref === 'number') snapshot.fee_ref = obj.fee_ref;
    if (typeof obj.reserve_base === 'number') snapshot.reserve_base = obj.reserve_base;
    if (typeof obj.reserve_inc === 'number') snapshot.reserve_inc = obj.reserve_inc;
    if (typeof obj.txn_count === 'number') snapshot.txn_count = obj.txn_count;
    if (typeof obj.validated_ledgers === 'string') {
      snapshot.validated_ledgers = obj.validated_ledgers;
    }
    return snapshot;
  }

  updateLedgerTelemetryFromEvent(msg) {
    const snapshot = this.extractLedgerSnapshot(msg);
    if (!snapshot) return null;
    this.lastValidatedSeq =
      this.lastValidatedSeq === null
        ? snapshot.ledger_index
        : Math.max(this.lastValidatedSeq, snapshot.ledger_index);
    this.lastValidatedAt = Date.now();
    return snapshot;
  }

  updateLedgerTelemetry(msg) {
    if (!msg || typeof msg !== 'object' || msg.status === 'error') return;
    const result = msg.result;
    if (!result || typeof result !== 'object') return;

    if (typeof result.info?.clio_version === 'string') {
      this.clioVersion = result.info.clio_version;
    }

    let seq = null;
    if (
      typeof result.info?.validated_ledger?.seq === 'number' &&
      Number.isFinite(result.info.validated_ledger.seq)
    ) {
      seq = Math.trunc(result.info.validated_ledger.seq);
    } else if (
      typeof result.ledger_index === 'number' &&
      Number.isFinite(result.ledger_index) &&
      (result.validated === true ||
        typeof result.validated_ledgers === 'string' ||
        (typeof result.ledger_hash === 'string' &&
          result.ledger_current_index === undefined))
    ) {
      seq = Math.trunc(result.ledger_index);
    }

    if (seq !== null && seq > 0) {
      this.lastValidatedSeq =
        this.lastValidatedSeq === null ? seq : Math.max(this.lastValidatedSeq, seq);
      this.lastValidatedAt = Date.now();
    }
  }

  startPool() {
    if (this.pool.length > 0) return;
    for (let i = 0; i < this.poolSize; i += 1) {
      const conn = new UpstreamPoolConnection(this, i, this.manager);
      this.pool.push(conn);
      conn.connect();
    }
  }

  hasRole(role) {
    return this.roles.includes(role);
  }

  getActivePoolCount() {
    let count = 0;
    for (const conn of this.pool) {
      if (conn.isOpen) count += 1;
    }
    return count;
  }

  hasAvailablePoolConnection() {
    for (const conn of this.pool) {
      if (conn.isOpen || (!conn.hasConnectedOnce && conn.isConnecting)) return true;
    }
    return false;
  }

  hasOpenPoolConnection() {
    for (const conn of this.pool) {
      if (conn.isOpen) return true;
    }
    return false;
  }

  pickPoolConnection() {
    if (this.pool.length === 0) return null;
    const len = this.pool.length;
    for (let offset = 0; offset < len; offset += 1) {
      const idx = (this.rrIndex + offset) % len;
      const conn = this.pool[idx];
      if (conn.isOpen) {
        this.rrIndex = (idx + 1) % len;
        return conn;
      }
    }
    for (let offset = 0; offset < len; offset += 1) {
      const idx = (this.rrIndex + offset) % len;
      const conn = this.pool[idx];
      if (!conn.hasConnectedOnce && conn.isConnecting) {
        this.rrIndex = (idx + 1) % len;
        return conn;
      }
    }
    return null;
  }

  get isOnline() {
    return this.hasOpenPoolConnection();
  }

  isHealthyForTraffic() {
    if (this.circuitState === 'OPEN') {
      if (this.cooldownUntil && Date.now() >= this.cooldownUntil) {
        this.transitionToHalfOpen();
      } else {
        return false;
      }
    }
    if (this.circuitState === 'HALF_OPEN' && this.halfOpenInFlight) {
      return false;
    }
    return true;
  }

  recordRequestStart() {
    const now = Date.now();
    this.totalRequests += 1;
    this.requestTimestamps.push(now);
    if (this.requestTimestamps.length > 2000) {
      this.pruneTimestamps(now);
    }
  }

  pruneTimestamps(now = Date.now()) {
    const cutoff = now - 5000;
    while (this.requestTimestamps.length > 0 && this.requestTimestamps[0] < cutoff) {
      this.requestTimestamps.shift();
    }
  }

  getQps(now = Date.now()) {
    this.pruneTimestamps(now);
    return Number((this.requestTimestamps.length / 5).toFixed(2));
  }

  triggerSlowDown() {
    this.lastLoadWarningAt = Date.now();
    this.bucket.triggerSlowDown(this.limits.slowDownRecoveryMs);
  }

  recordSuccess() {
    this.consecutiveFailures = 0;
    this.lastErrorMessage = null;
    if (this.circuitState === 'HALF_OPEN') {
      this.setCircuitState('CLOSED');
    }
  }

  recordFailure(reason = 'error') {
    this.totalErrors += 1;
    this.lastErrorMessage = reason;

    if (this.circuitState === 'HALF_OPEN') {
      this.halfOpenInFlight = false;
      this.tripCircuit();
      return;
    }

    this.consecutiveFailures += 1;
    if (
      this.circuitState === 'CLOSED' &&
      this.consecutiveFailures >= this.limits.circuitBreakerThreshold
    ) {
      this.tripCircuit();
    }
  }

  tripCircuit() {
    if (this.cooldownTimer) {
      clearTimeout(this.cooldownTimer);
      this.cooldownTimer = null;
    }
    const prev = this.circuitState;
    this.circuitState = 'OPEN';
    this.halfOpenInFlight = false;
    this.cooldownUntil = Date.now() + this.limits.nodeCooldownMs;

    if (prev !== 'OPEN') {
      console.warn(
        `[proxy] Circuit OPEN for node "${this.id}" (cooldown ${this.limits.nodeCooldownMs}ms, failures=${this.consecutiveFailures})`,
      );
    }

    this.cooldownTimer = setTimeout(() => {
      this.cooldownTimer = null;
      if (this.circuitState === 'OPEN') {
        this.transitionToHalfOpen();
      }
    }, this.limits.nodeCooldownMs);

    if (typeof this.cooldownTimer.unref === 'function') {
      this.cooldownTimer.unref();
    }
  }

  transitionToHalfOpen() {
    if (this.cooldownTimer) {
      clearTimeout(this.cooldownTimer);
      this.cooldownTimer = null;
    }
    this.circuitState = 'HALF_OPEN';
    this.cooldownUntil = null;
    this.halfOpenInFlight = false;
  }

  setCircuitState(state) {
    if (this.cooldownTimer) {
      clearTimeout(this.cooldownTimer);
      this.cooldownTimer = null;
    }
    if (state === 'OPEN') {
      this.tripCircuit();
      return;
    }
    this.circuitState = 'CLOSED';
    this.consecutiveFailures = 0;
    this.cooldownUntil = null;
    this.halfOpenInFlight = false;
  }

  forceReconnectPool() {
    for (const conn of this.pool) {
      if (!conn.isOpen && !conn.isConnecting && !conn.destroyed) {
        if (conn.reconnectTimer) {
          clearTimeout(conn.reconnectTimer);
          conn.reconnectTimer = null;
        }
        conn.reconnectAttempts = 0;
        conn.connect();
      }
    }
  }

  getStats(now = Date.now()) {
    this.pruneExpiredBlacklistedTargets(now);
    const activePoolConns = this.getActivePoolCount();
    const cooldownRemainingSec =
      this.circuitState === 'OPEN' && this.cooldownUntil
        ? Math.max(0, Math.ceil((this.cooldownUntil - now) / 1000))
        : 0;

    return {
      id: this.id,
      wsUrl: this.hideWsUrl ? null : this.wsUrl,
      hideWsUrl: this.hideWsUrl,
      roles: [...this.roles],
      circuitState: this.circuitState,
      isOnline: activePoolConns > 0,
      cooldownRemainingSec,
      consecutiveFailures: this.consecutiveFailures,
      poolSize: this.poolSize,
      activePoolConns,
      activePathConns: this.activePathConns,
      maxPathConns: this.maxPathConns,
      activeSubscribeConns: this.activeSubscribeConns,
      maxSubscribeConns: this.maxSubscribeConns,
      tokens: Number(this.bucket.getAvailableTokens(now).toFixed(2)),
      burst: this.bucket.burst,
      baseRatePerSec: this.bucket.baseRatePerSec,
      effectiveRatePerSec: Number(this.bucket.effectiveRate.toFixed(2)),
      rateMultiplier: this.bucket.rateMultiplier,
      isSlowedDown: this.bucket.rateMultiplier < 1,
      totalRequests: this.totalRequests,
      totalErrors: this.totalErrors,
      qps: this.getQps(now),
      lastLoadWarningAt: this.lastLoadWarningAt,
      lastValidatedSeq: this.lastValidatedSeq,
      lastValidatedAt: this.lastValidatedAt,
      clioVersion: this.clioVersion,
      currentRejectedCooldownSec:
        this.currentRejectedUntil > now
          ? Math.ceil((this.currentRejectedUntil - now) / 1000)
          : 0,
      blacklistedCount: this.blacklistedTargets.size,
      retriedOut: this.retriedOut,
      blacklistRejections: this.blacklistRejections,
      blacklistBypassed: this.blacklistBypassed,
    };
  }

  destroy() {
    if (this.cooldownTimer) {
      clearTimeout(this.cooldownTimer);
      this.cooldownTimer = null;
    }
    this.blacklistedTargets.clear();
    this.bucket.destroy();
    for (const conn of this.pool) {
      conn.destroy();
    }
    this.pool = [];
  }
}

export class NodeManager {
  constructor(config) {
    this.config = config;
    this.limits = config.limits;
    this.nodes = config.nodes.map((nodeCfg) => new NodeRuntime(nodeCfg, this.limits, this));
    this.nodeMap = new Map(this.nodes.map((n) => [n.id, n]));
    this.nextProxyId = 1;
    this.pendingRequests = new Map();
    this.rateQueue = new BoundedRateQueue({
      maxLength: this.limits.queueMaxLength,
      maxWaitMs: this.limits.queueMaxWaitMs,
    });
    this.started = false;
    this.destroyed = false;
    this.ledgerSnapshots = new Map();
    this.highestSnapshotSeq = 0;
    this.lastBroadcastSeq = 0;
    this.onSafeLedgerAdvanced = null;
    this.pendingLedgerSubWaiters = [];
    this.streamSettleDeadline = 0;
    this.streamSettleTimer = null;
    this.lagProbeTimer = null;
    this.totalRetries = 0;
    this.blacklistRetries = 0;
    this.blacklistBypassed = 0;
    this.lastRetry = null;
    this.accountStickyNodes = new Map();
  }

  pruneAccountSticky(now = Date.now()) {
    for (const [account, entry] of this.accountStickyNodes.entries()) {
      if (entry.expiresAt <= now) {
        this.accountStickyNodes.delete(account);
      }
    }
  }

  getStickyNodeId(account, now = Date.now()) {
    if (!account) return null;
    const ttlMs = this.limits.accountStickyTtlMs ?? 0;
    if (ttlMs <= 0) return null;
    const entry = this.accountStickyNodes.get(account);
    if (!entry) return null;
    if (entry.expiresAt <= now) {
      this.accountStickyNodes.delete(account);
      return null;
    }
    return entry.nodeId;
  }

  clearStickyIfNode(account, nodeId) {
    if (!account || !nodeId) return;
    const entry = this.accountStickyNodes.get(account);
    if (entry && entry.nodeId === nodeId) {
      this.accountStickyNodes.delete(account);
    }
  }

  recordAccountSticky(account, nodeId, now = Date.now()) {
    if (!account || !nodeId) return;
    const ttlMs = this.limits.accountStickyTtlMs ?? 0;
    if (ttlMs <= 0) return;

    if (this.accountStickyNodes.has(account)) {
      this.accountStickyNodes.delete(account);
    }
    this.accountStickyNodes.set(account, {
      nodeId,
      expiresAt: now + ttlMs,
    });

    const maxEntries = this.limits.accountStickyMaxEntries ?? 2000;
    if (maxEntries > 0 && this.accountStickyNodes.size > maxEntries) {
      this.pruneAccountSticky(now);
      while (this.accountStickyNodes.size > maxEntries) {
        const oldestKey = this.accountStickyNodes.keys().next().value;
        if (!oldestKey) break;
        this.accountStickyNodes.delete(oldestKey);
      }
    }
  }

  isLedgerStreamEnabled() {
    return Boolean(this.config.ledgerStream?.enabled);
  }

  hasPendingInitialLedgerNodes(now = Date.now()) {
    if (!this.isLedgerStreamEnabled() || now >= this.streamSettleDeadline) {
      return false;
    }
    return this.nodes.some(
      (n) =>
        n.ledgerStreamSupported &&
        n.circuitState !== 'OPEN' &&
        n.lastValidatedSeq === null &&
        n.pool[0] &&
        !n.pool[0].destroyed,
    );
  }

  start() {
    if (this.started) return;
    this.started = true;
    if (this.isLedgerStreamEnabled()) {
      const settleMs = this.config.ledgerStream?.startupSettleMs ?? 400;
      this.streamSettleDeadline = Date.now() + settleMs;
      if (this.streamSettleTimer) {
        clearTimeout(this.streamSettleTimer);
      }
      this.streamSettleTimer = setTimeout(() => {
        this.streamSettleTimer = null;
        this.flushPendingLedgerWaiters();
        this.evaluateSafeBroadcast();
      }, settleMs + 10);
      if (typeof this.streamSettleTimer.unref === 'function') {
        this.streamSettleTimer.unref();
      }

      const staleMs = this.config.ledgerStream?.staleMs ?? 20000;
      const probeIntervalMs = Math.max(5000, Math.floor(staleMs / 2));
      this.lagProbeTimer = setInterval(() => {
        this.probeStaleLaggingNodes();
      }, probeIntervalMs);
      if (typeof this.lagProbeTimer.unref === 'function') {
        this.lagProbeTimer.unref();
      }
    }
    for (const node of this.nodes) {
      node.startPool();
    }
  }

  getNode(id) {
    return this.nodeMap.get(id) || null;
  }

  getEligibleStatelessNodes(role, excludedNodeIds = null) {
    const roleNodes = this.nodes.filter((n) => n.hasRole(role));
    const healthyConnected = roleNodes.filter(
      (n) =>
        n.isHealthyForTraffic() &&
        n.hasAvailablePoolConnection() &&
        (!excludedNodeIds || !excludedNodeIds.has(n.id)),
    );
    return { roleNodes, healthyConnected };
  }

  tryAcquireStatelessCandidate(role, weight, options = {}) {
    const {
      excludedNodeIds = null,
      requestedLedgerIndex = null,
      requiresCurrent = false,
      preferSafeLag = false,
      submitPayload = null,
      stickyNodeId = null,
      stickyDeadline = 0,
    } = options;

    const { roleNodes, healthyConnected } = this.getEligibleStatelessNodes(
      role,
      excludedNodeIds,
    );
    if (roleNodes.length === 0 || healthyConnected.length === 0) {
      throw createProxyError(
        'noNodesAvailable',
        `No healthy upstream nodes available for role "${role}"`,
      );
    }

    const now = Date.now();
    let candidates = healthyConnected;

    if (requiresCurrent) {
      const nonClio = candidates.filter((n) => !n.isCurrentRejected(now));
      if (nonClio.length > 0) {
        candidates = nonClio;
      }
    }

    let skippedBlacklistNodes = [];
    if (submitPayload) {
      const filteredOut = [];
      const nonBlacklisted = [];
      for (const n of candidates) {
        if (n.hasAnyBlacklistedTarget(submitPayload, now)) {
          filteredOut.push(n);
        } else {
          nonBlacklisted.push(n);
        }
      }
      if (nonBlacklisted.length > 0) {
        candidates = nonBlacklisted;
        skippedBlacklistNodes = filteredOut;
      }
    }

    const refMaxSeq = this.getReferenceMaxSeq(now);
    const syncedByLag = candidates.filter((n) => !this.isNodeLagging(n, refMaxSeq));
    if (syncedByLag.length > 0) {
      candidates = syncedByLag;
    }

    if (requestedLedgerIndex !== null && requestedLedgerIndex !== undefined) {
      const knownSynced = candidates.filter(
        (n) => n.lastValidatedSeq !== null && n.lastValidatedSeq >= requestedLedgerIndex,
      );
      if (knownSynced.length > 0) {
        candidates = knownSynced;
      } else {
        const unsampledOrSynced = candidates.filter(
          (n) => n.lastValidatedSeq === null || n.lastValidatedSeq >= requestedLedgerIndex,
        );
        if (unsampledOrSynced.length > 0) {
          candidates = unsampledOrSynced;
        }
      }
    }

    const stickyCandidate = stickyNodeId
      ? candidates.find((n) => n.id === stickyNodeId) || null
      : null;
    if (stickyCandidate) {
      if (stickyCandidate.bucket.tryConsume(weight, now)) {
        const conn = stickyCandidate.pickPoolConnection();
        if (conn) {
          if (stickyCandidate.circuitState === 'HALF_OPEN') {
            stickyCandidate.halfOpenInFlight = true;
          }
          if (skippedBlacklistNodes.length > 0) {
            this.blacklistBypassed += 1;
            for (const skipped of skippedBlacklistNodes) {
              skipped.blacklistBypassed += 1;
            }
          }
          return { node: stickyCandidate, conn };
        }
      } else if (stickyDeadline > now) {
        return null;
      }
    }

    let maxSeq = null;
    if (preferSafeLag) {
      for (const n of candidates) {
        if (n.lastValidatedSeq !== null) {
          maxSeq = maxSeq === null ? n.lastValidatedSeq : Math.max(maxSeq, n.lastValidatedSeq);
        }
      }
    }
    const maxSafeLag = this.limits.maxSafeLedgerLag ?? 15;

    const sorted = [...candidates].sort((a, b) => {
      const aOpen = a.hasOpenPoolConnection() ? 1 : 0;
      const bOpen = b.hasOpenPoolConnection() ? 1 : 0;
      if (aOpen !== bOpen) return bOpen - aOpen;

      if (preferSafeLag && maxSeq !== null) {
        const aUnsupported = !a.ledgerStreamSupported;
        const bUnsupported = !b.ledgerStreamSupported;
        if (aUnsupported !== bUnsupported) return aUnsupported ? 1 : -1;

        const aUnknown = a.lastValidatedSeq === null;
        const bUnknown = b.lastValidatedSeq === null;
        if (aUnknown !== bUnknown) {
          const preferUnknownFirst = !this.isLedgerStreamEnabled();
          return preferUnknownFirst ? (aUnknown ? -1 : 1) : aUnknown ? 1 : -1;
        }

        const aSafe =
          a.lastValidatedSeq !== null && maxSeq - a.lastValidatedSeq <= maxSafeLag;
        const bSafe =
          b.lastValidatedSeq !== null && maxSeq - b.lastValidatedSeq <= maxSafeLag;
        if (aSafe !== bSafe) return aSafe ? -1 : 1;
        if (aSafe && bSafe && a.lastValidatedSeq !== b.lastValidatedSeq) {
          return a.lastValidatedSeq - b.lastValidatedSeq;
        }
      }

      return b.bucket.getAvailableTokens(now) - a.bucket.getAvailableTokens(now);
    });

    for (const node of sorted) {
      if (node.bucket.tryConsume(weight, now)) {
        const conn = node.pickPoolConnection();
        if (conn) {
          if (node.circuitState === 'HALF_OPEN') {
            node.halfOpenInFlight = true;
          }
          if (skippedBlacklistNodes.length > 0) {
            this.blacklistBypassed += 1;
            for (const skipped of skippedBlacklistNodes) {
              skipped.blacklistBypassed += 1;
            }
          }
          return { node, conn };
        }
      }
    }

    return null;
  }

  async acquireStateless(role, weight, options = {}) {
    const stickyAccount = options.stickyAccount || null;
    const stickyNodeId = stickyAccount ? this.getStickyNodeId(stickyAccount) : null;
    const maxQueueWait = this.limits.queueMaxWaitMs ?? 1800;
    const configuredStickyWait = this.limits.accountStickyWaitMs ?? 700;
    const stickyWaitMs =
      stickyNodeId && configuredStickyWait > 0
        ? Math.min(configuredStickyWait, Math.max(0, maxQueueWait - 100))
        : 0;
    const stickyDeadline = stickyWaitMs > 0 ? Date.now() + stickyWaitMs : 0;

    const immediate = this.tryAcquireStatelessCandidate(role, weight, {
      ...options,
      stickyNodeId,
      stickyDeadline,
    });
    if (immediate) {
      return immediate;
    }
    return this.rateQueue.enqueue(() =>
      this.tryAcquireStatelessCandidate(role, weight, {
        ...options,
        stickyNodeId: stickyAccount ? this.getStickyNodeId(stickyAccount) : null,
        stickyDeadline,
      }),
    );
  }

  async sendSingleStatelessAttempt(payload, routeInfo, excludedNodeIds, stickyAccount = null) {
    const { hasOriginalId, originalId } = extractRequestId(payload);
    const { node, conn } = await this.acquireStateless(routeInfo.role, routeInfo.weight, {
      excludedNodeIds,
      requestedLedgerIndex: routeInfo.requestedLedgerIndex,
      requiresCurrent: routeInfo.requiresCurrent,
      preferSafeLag: routeInfo.preferSafeLag,
      submitPayload: routeInfo.isSubmit ? payload : null,
      stickyAccount,
    });

    node.recordRequestStart();
    const proxyId = this.nextProxyId++;
    const upstreamPayload = { ...payload, id: proxyId };

    return new Promise((resolve, reject) => {
      const rejectWithNode = (err) => {
        if (err && typeof err === 'object' && !err.node) {
          err.node = node;
        }
        reject(err);
      };

      const timer = setTimeout(() => {
        const entry = this.pendingRequests.get(proxyId);
        if (!entry) return;
        this.pendingRequests.delete(proxyId);
        if (node.circuitState === 'HALF_OPEN') {
          node.halfOpenInFlight = false;
        }
        node.recordFailure('upstreamTimeout');
        rejectWithNode(
          createProxyError(
            'upstreamTimeout',
            `Upstream node "${node.id}" timed out after ${this.limits.requestTimeoutMs}ms`,
          ),
        );
      }, this.limits.requestTimeoutMs);

      if (typeof timer.unref === 'function') {
        timer.unref();
      }

      this.pendingRequests.set(proxyId, {
        originalId,
        hasOriginalId,
        timer,
        nodeId: node.id,
        node,
        conn,
        resolve: (restored) => resolve({ node, response: restored }),
        reject: rejectWithNode,
      });

      const sent = conn.sendRaw(JSON.stringify(upstreamPayload));
      if (!sent) {
        clearTimeout(timer);
        this.pendingRequests.delete(proxyId);
        if (node.circuitState === 'HALF_OPEN') {
          node.halfOpenInFlight = false;
        }
        node.recordFailure('sendFailed');
        rejectWithNode(
          createProxyError(
            'upstreamUnavailable',
            `Upstream node "${node.id}" connection unavailable`,
          ),
        );
      }
    });
  }

  async sendStatelessRequest(payload, roleOrRouteInfo, weightArg) {
    const routeInfo =
      typeof roleOrRouteInfo === 'string'
        ? {
            command: payload?.command || '',
            role: roleOrRouteInfo,
            isSubmit: roleOrRouteInfo === 'submit',
            weight: weightArg ?? 2,
            requestedLedgerIndex: null,
            requiresCurrent: false,
            preferSafeLag: false,
          }
        : roleOrRouteInfo;

    const stickyAccount =
      routeInfo.isSubmit || routeInfo.command === 'account_info'
        ? extractAccountFromRequest(payload, routeInfo.isSubmit)
        : null;

    const ledgerMaxAttempts = 1 + (this.limits.ledgerRetryMaxAttempts ?? 2);
    const roleNodeCount = this.nodes.filter((n) => n.hasRole(routeInfo.role)).length;
    const maxAttempts = routeInfo.isSubmit
      ? Math.max(ledgerMaxAttempts, roleNodeCount)
      : ledgerMaxAttempts;
    const excludedNodeIds = new Set();
    let lastResponse = null;
    let pendingRetrySource = null;

    for (let attempt = 0; attempt < maxAttempts; attempt += 1) {
      let attemptResult;
      try {
        attemptResult = await this.sendSingleStatelessAttempt(
          payload,
          routeInfo,
          excludedNodeIds,
          stickyAccount,
        );
      } catch (err) {
        if (lastResponse && err.code === 'noNodesAvailable') {
          return lastResponse;
        }
        if (
          err?.code === 'upstreamUnavailable' &&
          !this.destroyed &&
          err.node &&
          attempt + 1 < maxAttempts
        ) {
          const failedNode = err.node;
          this.clearStickyIfNode(stickyAccount, failedNode.id);
          excludedNodeIds.add(failedNode.id);
          const { healthyConnected } = this.getEligibleStatelessNodes(
            routeInfo.role,
            excludedNodeIds,
          );
          if (healthyConnected.length > 0) {
            failedNode.retriedOut += 1;
            this.totalRetries += 1;
            pendingRetrySource = { node: failedNode, reason: 'upstreamUnavailable' };
            continue;
          }
        }
        throw err;
      }

      const { node, response } = attemptResult;
      lastResponse = response;

      if (pendingRetrySource) {
        this.lastRetry = {
          at: Date.now(),
          reason: pendingRetrySource.reason,
          fromNodeId: pendingRetrySource.node.id,
          toNodeId: node.id,
          status: response?.status ?? 'unknown',
        };
        pendingRetrySource = null;
      }

      if (routeInfo.isSubmit && response) {
        const { isBlacklistError, addresses } = extractBlacklistRejection(response);
        if (isBlacklistError) {
          this.clearStickyIfNode(stickyAccount, node.id);
          node.recordBlacklistedAddresses(addresses);
          node.blacklistRejections += 1;
          excludedNodeIds.add(node.id);
          const { healthyConnected } = this.getEligibleStatelessNodes(
            routeInfo.role,
            excludedNodeIds,
          );
          if (healthyConnected.length > 0 && attempt + 1 < maxAttempts) {
            node.retriedOut += 1;
            this.totalRetries += 1;
            this.blacklistRetries += 1;
            pendingRetrySource = { node, reason: 'blacklist' };
            console.warn(
              `[proxy] Blacklist rejection from "${node.id}" (cached ${addresses.map((a) => a.classic).join(', ') || 'none'}), retrying on peer`,
            );
            continue;
          }
          return response;
        }
      }

      if (isClioCurrentRejection(response)) {
        node.markCurrentRejected(this.limits.clioCooldownMs);
        excludedNodeIds.add(node.id);
        const { healthyConnected } = this.getEligibleStatelessNodes(
          routeInfo.role,
          excludedNodeIds,
        );
        if (healthyConnected.length > 0 && attempt + 1 < ledgerMaxAttempts) {
          node.retriedOut += 1;
          this.totalRetries += 1;
          pendingRetrySource = { node, reason: 'clioNoCurrent' };
          continue;
        }
        return response;
      }

      if (isLedgerNotFoundError(response)) {
        excludedNodeIds.add(node.id);
        const { healthyConnected } = this.getEligibleStatelessNodes(
          routeInfo.role,
          excludedNodeIds,
        );
        if (healthyConnected.length > 0 && attempt + 1 < ledgerMaxAttempts) {
          node.retriedOut += 1;
          this.totalRetries += 1;
          pendingRetrySource = { node, reason: 'lgrNotFound' };
          continue;
        }
        return response;
      }

      if (isUpstreamLoadRejection(response)) {
        this.clearStickyIfNode(stickyAccount, node.id);
        excludedNodeIds.add(node.id);
        const { healthyConnected } = this.getEligibleStatelessNodes(
          routeInfo.role,
          excludedNodeIds,
        );
        if (healthyConnected.length > 0 && attempt + 1 < ledgerMaxAttempts) {
          node.retriedOut += 1;
          this.totalRetries += 1;
          pendingRetrySource = { node, reason: response.error };
          continue;
        }
        return response;
      }

      if (isIncompleteServerInfoResponse(payload, response)) {
        excludedNodeIds.add(node.id);
        const { healthyConnected } = this.getEligibleStatelessNodes(
          routeInfo.role,
          excludedNodeIds,
        );
        if (healthyConnected.length > 0 && attempt + 1 < ledgerMaxAttempts) {
          node.retriedOut += 1;
          this.totalRetries += 1;
          pendingRetrySource = { node, reason: 'incompleteServerInfo' };
          continue;
        }
        return response;
      }

      if (routeInfo.isSubmit && isSuccessfulSubmitResponse(response)) {
        const resolvedAccount =
          response?.result?.tx_json?.Account ||
          stickyAccount ||
          extractAccountFromRequest(payload, true);
        if (resolvedAccount) {
          this.recordAccountSticky(resolvedAccount, node.id);
        }
      }

      return response;
    }

    return lastResponse;
  }

  subscribePoolLedger(node, conn) {
    if (!this.isLedgerStreamEnabled() || !conn || !conn.isOpen || conn.ledgerSubscribed) {
      return;
    }
    const proxyId = this.nextProxyId++;
    const timeoutMs = Math.min(this.limits.requestTimeoutMs ?? 5000, 5000);
    const timer = setTimeout(() => {
      const entry = this.pendingRequests.get(proxyId);
      if (!entry) return;
      this.pendingRequests.delete(proxyId);
      // Do not trip circuit breaker on internal ledger subscribe timeout
      node.ledgerStreamSupported = false;
    }, timeoutMs);

    if (typeof timer.unref === 'function') {
      timer.unref();
    }

    this.pendingRequests.set(proxyId, {
      originalId: proxyId,
      hasOriginalId: true,
      isInternalLedgerSub: true,
      timer,
      nodeId: node.id,
      node,
      conn,
      resolve: () => {},
      reject: () => {},
    });

    const sent = conn.sendRaw(
      JSON.stringify({
        id: proxyId,
        command: 'subscribe',
        streams: ['ledger'],
      }),
    );
    if (!sent) {
      clearTimeout(timer);
      this.pendingRequests.delete(proxyId);
    }
  }

  recordLedgerSnapshot(snapshot) {
    if (!snapshot || typeof snapshot.ledger_index !== 'number' || snapshot.ledger_index <= 0) {
      return;
    }
    const seq = snapshot.ledger_index;
    const prev = this.ledgerSnapshots.get(seq);
    const latestSnap =
      this.highestSnapshotSeq > 0 ? this.ledgerSnapshots.get(this.highestSnapshotSeq) : null;
    const merged = {
      ...(latestSnap
        ? {
            fee_base: latestSnap.fee_base,
            fee_ref: latestSnap.fee_ref,
            reserve_base: latestSnap.reserve_base,
            reserve_inc: latestSnap.reserve_inc,
            validated_ledgers: latestSnap.validated_ledgers,
          }
        : {}),
      ...(prev || {}),
      ...snapshot,
      ledger_index: seq,
    };
    this.ledgerSnapshots.set(seq, merged);
    if (seq > this.highestSnapshotSeq) {
      this.highestSnapshotSeq = seq;
    }

    const maxSnapshots = Math.max(5, this.config.ledgerStream?.maxSnapshots ?? 30);
    if (this.ledgerSnapshots.size > maxSnapshots) {
      const cutoff = this.highestSnapshotSeq - maxSnapshots;
      for (const key of this.ledgerSnapshots.keys()) {
        if (key <= cutoff || this.ledgerSnapshots.size > maxSnapshots) {
          this.ledgerSnapshots.delete(key);
          if (this.ledgerSnapshots.size <= maxSnapshots && key > cutoff) {
            break;
          }
        }
      }
    }

    if (this.pendingLedgerSubWaiters.length > 0 && !this.hasPendingInitialLedgerNodes()) {
      this.flushPendingLedgerWaiters();
    }
  }

  flushPendingLedgerWaiters() {
    if (this.pendingLedgerSubWaiters.length === 0) return;
    const snap = this.getBestSafeSnapshot();
    if (!snap && this.hasPendingInitialLedgerNodes()) return;
    const waiters = this.pendingLedgerSubWaiters.splice(0, this.pendingLedgerSubWaiters.length);
    for (const w of waiters) {
      clearTimeout(w.timer);
      w.resolve(snap);
    }
  }

  isNodeLagging(node, maxValidatedSeq, maxLag = this.limits.maxSafeLedgerLag ?? 15) {
    if (!node || typeof node.lastValidatedSeq !== 'number') return false;
    if (typeof maxValidatedSeq !== 'number') return false;
    if (typeof maxLag !== 'number' || !Number.isFinite(maxLag) || maxLag < 0) {
      return false;
    }
    return maxValidatedSeq - node.lastValidatedSeq > maxLag;
  }

  getReferenceMaxSeq(now = Date.now()) {
    const { maxValidatedSeq } = this.computeLedgerWatermarks(now);
    return maxValidatedSeq;
  }

  probeStaleLaggingNodes(now = Date.now()) {
    if (this.destroyed || !this.isLedgerStreamEnabled()) return;
    const staleMs = this.config.ledgerStream?.staleMs ?? 20000;
    const maxValidatedSeq = this.getReferenceMaxSeq(now);
    if (maxValidatedSeq === null) return;

    for (const node of this.nodes) {
      if (!node.isOnline || node.circuitState !== 'CLOSED') continue;
      if (!this.isNodeLagging(node, maxValidatedSeq)) continue;
      const telemetryStale =
        !node.ledgerStreamSupported ||
        typeof node.lastValidatedAt !== 'number' ||
        now - node.lastValidatedAt >= staleMs;
      if (!telemetryStale) continue;
      if (node.lastLagProbeAt && now - node.lastLagProbeAt < staleMs) continue;
      node.lastLagProbeAt = now;
      void this.probeNodeLedger(node);
    }
  }

  computeLedgerWatermarks(now = Date.now()) {
    const staleMs = this.config.ledgerStream?.staleMs ?? 20000;
    const maxSafeLag = this.limits.maxSafeLedgerLag ?? 15;

    const sampledAll = this.nodes.filter((n) => typeof n.lastValidatedSeq === 'number');
    const sampledHealthyOnline = sampledAll.filter(
      (n) => n.isOnline && n.circuitState === 'CLOSED',
    );
    const freshHealthy = sampledHealthyOnline.filter(
      (n) => typeof n.lastValidatedAt === 'number' && now - n.lastValidatedAt <= staleMs,
    );

    const maxPool = sampledHealthyOnline.length > 0 ? sampledHealthyOnline : sampledAll;
    const activePool = freshHealthy.length > 0 ? freshHealthy : maxPool;

    let maxValidatedSeq = null;
    let minValidatedSeq = null;
    let safeValidatedSeq = null;

    if (maxPool.length > 0) {
      for (const n of maxPool) {
        const seq = n.lastValidatedSeq;
        if (maxValidatedSeq === null || seq > maxValidatedSeq) {
          maxValidatedSeq = seq;
        }
      }
    }

    if (activePool.length > 0 && maxValidatedSeq !== null) {
      for (const n of activePool) {
        const seq = n.lastValidatedSeq;
        if (minValidatedSeq === null || seq < minValidatedSeq) {
          minValidatedSeq = seq;
        }
        if (maxValidatedSeq - seq <= maxSafeLag) {
          if (safeValidatedSeq === null || seq < safeValidatedSeq) {
            safeValidatedSeq = seq;
          }
        }
      }
    }

    return {
      maxValidatedSeq,
      minValidatedSeq,
      safeValidatedSeq,
      sampledLedgerNodes: sampledAll.length,
    };
  }

  getBestSafeSnapshot() {
    const { safeValidatedSeq } = this.computeLedgerWatermarks();
    const targetSeq = safeValidatedSeq ?? this.highestSnapshotSeq;
    if (targetSeq && this.ledgerSnapshots.has(targetSeq)) {
      return this.ledgerSnapshots.get(targetSeq);
    }
    let best = null;
    for (const [seq, snap] of this.ledgerSnapshots.entries()) {
      if (targetSeq && seq > targetSeq) continue;
      if (!best || seq > best.ledger_index) {
        best = snap;
      }
    }
    if (!best && this.highestSnapshotSeq > 0) {
      best = this.ledgerSnapshots.get(this.highestSnapshotSeq) || null;
    }
    return best;
  }

  async getInitialLedgerSnapshot(timeoutMs = 1500) {
    if (!this.hasPendingInitialLedgerNodes()) {
      const existing = this.getBestSafeSnapshot();
      if (existing) return existing;
    }
    if (!this.isLedgerStreamEnabled()) return null;

    return new Promise((resolve) => {
      const waiter = {
        timer: null,
        resolve,
      };
      waiter.timer = setTimeout(() => {
        const idx = this.pendingLedgerSubWaiters.indexOf(waiter);
        if (idx !== -1) {
          this.pendingLedgerSubWaiters.splice(idx, 1);
        }
        resolve(this.getBestSafeSnapshot());
      }, timeoutMs);
      if (typeof waiter.timer.unref === 'function') {
        waiter.timer.unref();
      }
      this.pendingLedgerSubWaiters.push(waiter);
    });
  }

  evaluateSafeBroadcast() {
    if (this.hasPendingInitialLedgerNodes()) {
      return;
    }
    const { safeValidatedSeq } = this.computeLedgerWatermarks();
    if (safeValidatedSeq === null || safeValidatedSeq <= this.lastBroadcastSeq) {
      return;
    }

    let snap = this.ledgerSnapshots.get(safeValidatedSeq) || null;
    if (!snap) {
      for (const [seq, candidate] of this.ledgerSnapshots.entries()) {
        if (seq <= safeValidatedSeq && seq > this.lastBroadcastSeq) {
          if (!snap || seq > snap.ledger_index) {
            snap = candidate;
          }
        }
      }
    }

    if (snap && snap.ledger_index > this.lastBroadcastSeq) {
      this.lastBroadcastSeq = snap.ledger_index;
      if (typeof this.onSafeLedgerAdvanced === 'function') {
        this.onSafeLedgerAdvanced(snap);
      }
    }
  }

  handlePoolMessage(node, conn, rawData) {
    let msg;
    try {
      const text = typeof rawData === 'string' ? rawData : rawData.toString('utf8');
      msg = JSON.parse(text);
    } catch {
      return;
    }

    if (!msg || typeof msg !== 'object') return;

    if (msg.type === 'ledgerClosed') {
      const snapshot = node.updateLedgerTelemetryFromEvent(msg);
      if (snapshot) {
        this.recordLedgerSnapshot(snapshot);
        this.evaluateSafeBroadcast();
      }
      return;
    }

    const proxyId = msg.id;
    if (proxyId === undefined || proxyId === null) return;

    const entry = this.pendingRequests.get(proxyId);
    if (!entry) return;

    clearTimeout(entry.timer);
    this.pendingRequests.delete(proxyId);

    if (entry.isInternalLedgerSub) {
      if (msg.status === 'error') {
        // Internal background subscribe unsupported or busy: never trip circuit breaker
        node.ledgerStreamSupported = false;
        if (!this.hasPendingInitialLedgerNodes()) {
          this.flushPendingLedgerWaiters();
          this.evaluateSafeBroadcast();
        }
        return;
      }
      if (conn) {
        conn.ledgerSubscribed = true;
      }
      node.ledgerStreamSupported = true;
      node.updateLedgerTelemetry(msg);
      const snapshot = node.extractLedgerSnapshot(msg.result);
      if (snapshot) {
        this.recordLedgerSnapshot(snapshot);
        this.evaluateSafeBroadcast();
      }
      node.recordSuccess();
      return;
    }

    if (node.circuitState === 'HALF_OPEN') {
      node.halfOpenInFlight = false;
    }

    node.updateLedgerTelemetry(msg);

    // Load signal sniffing
    const isLoadWarning = msg.warning === 'load';
    const isLoadError =
      msg.status === 'error' && ['tooBusy', 'slowDown', 'highLoad'].includes(msg.error);

    if (isLoadWarning || isLoadError) {
      node.triggerSlowDown();
    }

    if (isLoadError) {
      node.recordFailure(`upstream:${msg.error}`);
    } else {
      node.recordSuccess();
    }

    const restored = applyResponseId(msg, entry.originalId, entry.hasOriginalId);
    entry.resolve(restored);
  }

  rejectPendingById(proxyId, err) {
    const entry = this.pendingRequests.get(proxyId);
    if (!entry) return;
    clearTimeout(entry.timer);
    this.pendingRequests.delete(proxyId);
    if (entry.node.circuitState === 'HALF_OPEN') {
      entry.node.halfOpenInFlight = false;
    }
    entry.reject(err);
  }

  rejectPendingByConn(conn, err) {
    for (const [proxyId, entry] of this.pendingRequests.entries()) {
      if (entry.conn === conn) {
        clearTimeout(entry.timer);
        this.pendingRequests.delete(proxyId);
        if (entry.node.circuitState === 'HALF_OPEN') {
          entry.node.halfOpenInFlight = false;
        }
        entry.reject(err);
      }
    }
  }

  getStatefulCandidates(kind) {
    const requiredRole = kind === 'path' ? 'path' : 'normal';
    const maxKey = kind === 'path' ? 'maxPathConns' : 'maxSubscribeConns';
    const activeKey = kind === 'path' ? 'activePathConns' : 'activeSubscribeConns';

    const quotaNodes = this.nodes.filter(
      (n) => n.hasRole(requiredRole) && n[maxKey] > 0,
    );
    const healthyNodes = quotaNodes.filter((n) => n.isHealthyForTraffic());
    const availableNodes = healthyNodes.filter((n) => n[activeKey] < n[maxKey]);

    return { quotaNodes, healthyNodes, availableNodes, activeKey };
  }

  tryReserveStatefulNode(kind, weight) {
    const { quotaNodes, healthyNodes, availableNodes, activeKey } =
      this.getStatefulCandidates(kind);

    if (quotaNodes.length === 0 || healthyNodes.length === 0) {
      throw createProxyError(
        'noNodesAvailable',
        `No healthy upstream nodes available for "${kind}" channel`,
      );
    }

    if (availableNodes.length === 0) {
      throw createProxyError(
        'tooBusy',
        `All upstream "${kind}" channel slots are at capacity`,
      );
    }

    const now = Date.now();
    const maxValidatedSeq = this.getReferenceMaxSeq(now);
    const syncedAvailable = availableNodes.filter(
      (n) => !this.isNodeLagging(n, maxValidatedSeq),
    );
    const poolToUse = syncedAvailable.length > 0 ? syncedAvailable : availableNodes;

    const sorted = [...poolToUse].sort((a, b) => {
      if (a[activeKey] !== b[activeKey]) {
        return a[activeKey] - b[activeKey];
      }
      return b.bucket.getAvailableTokens(now) - a.bucket.getAvailableTokens(now);
    });

    for (const node of sorted) {
      if (node.bucket.tryConsume(weight, now)) {
        node[activeKey] += 1;
        let released = false;
        const releaseSlot = () => {
          if (released) return;
          released = true;
          node[activeKey] = Math.max(0, node[activeKey] - 1);
        };
        return { node, releaseSlot };
      }
    }

    return null;
  }

  async acquireStatefulNode(kind, weight) {
    const immediate = this.tryReserveStatefulNode(kind, weight);
    if (immediate) {
      return immediate;
    }
    return this.rateQueue.enqueue(() => this.tryReserveStatefulNode(kind, weight));
  }

  consumeTokensOnNode(node, weight) {
    if (node.bucket.tryConsume(weight)) {
      return Promise.resolve(true);
    }
    return this.rateQueue.enqueue(() => {
      if (node.circuitState === 'OPEN') {
        throw createProxyError(
          'upstreamUnavailable',
          `Upstream node "${node.id}" circuit opened`,
        );
      }
      return node.bucket.tryConsume(weight) ? true : null;
    });
  }

  async probeNodeLedger(node) {
    if (!node || !node.isHealthyForTraffic() || !node.hasAvailablePoolConnection()) {
      return null;
    }
    const conn = node.pickPoolConnection();
    if (!conn) return null;

    const proxyId = this.nextProxyId++;
    const upstreamPayload = { id: proxyId, command: 'server_info' };

    return new Promise((resolve) => {
      const timeoutMs = Math.min(this.limits.requestTimeoutMs ?? 5000, 5000);
      const timer = setTimeout(() => {
        const entry = this.pendingRequests.get(proxyId);
        if (!entry) return;
        this.pendingRequests.delete(proxyId);
        resolve(null);
      }, timeoutMs);

      if (typeof timer.unref === 'function') {
        timer.unref();
      }

      this.pendingRequests.set(proxyId, {
        originalId: proxyId,
        hasOriginalId: true,
        timer,
        nodeId: node.id,
        node,
        conn,
        resolve: () => resolve(node.lastValidatedSeq),
        reject: () => resolve(null),
      });

      const sent = conn.sendRaw(JSON.stringify(upstreamPayload));
      if (!sent) {
        clearTimeout(timer);
        this.pendingRequests.delete(proxyId);
        resolve(null);
      }
    });
  }

  async probeAllLedgers() {
    const results = await Promise.all(
      this.nodes.map(async (node) => ({
        id: node.id,
        lastValidatedSeq: await this.probeNodeLedger(node),
      })),
    );
    return results;
  }

  getStats() {
    const now = Date.now();
    const {
      maxValidatedSeq,
      minValidatedSeq,
      safeValidatedSeq,
      sampledLedgerNodes,
    } = this.computeLedgerWatermarks(now);

    const nodes = this.nodes.map((n) => {
      const base = n.getStats(now);
      const ledgerLag =
        typeof base.lastValidatedSeq === 'number' && typeof maxValidatedSeq === 'number'
          ? Math.max(0, maxValidatedSeq - base.lastValidatedSeq)
          : null;
      const isLagging = this.isNodeLagging(n, maxValidatedSeq);
      return {
        ...base,
        ledgerLag,
        isLagging,
      };
    });
    const healthyNodes = nodes.filter(
      (n) => n.circuitState === 'CLOSED' && n.isOnline && !n.isLagging,
    ).length;
    const totalQps = Number(
      nodes.reduce((sum, n) => sum + n.qps, 0).toFixed(2),
    );

    this.pruneAccountSticky(now);

    return {
      totalNodes: nodes.length,
      healthyNodes,
      totalQps,
      pendingRequests: this.pendingRequests.size,
      nextProxyId: this.nextProxyId,
      rateQueueLength: this.rateQueue.length,
      maxValidatedSeq,
      minValidatedSeq,
      safeValidatedSeq,
      safeBroadcastSeq: this.lastBroadcastSeq > 0 ? this.lastBroadcastSeq : safeValidatedSeq,
      sampledLedgerNodes,
      snapshotCacheSize: this.ledgerSnapshots.size,
      totalRetries: this.totalRetries,
      blacklistRetries: this.blacklistRetries,
      blacklistBypassed: this.blacklistBypassed,
      accountStickyCount: this.accountStickyNodes.size,
      lastRetry: this.lastRetry,
      nodes,
    };
  }

  destroy() {
    this.destroyed = true;
    this.rateQueue.clear();
    this.onSafeLedgerAdvanced = null;
    if (this.streamSettleTimer) {
      clearTimeout(this.streamSettleTimer);
      this.streamSettleTimer = null;
    }
    if (this.lagProbeTimer) {
      clearInterval(this.lagProbeTimer);
      this.lagProbeTimer = null;
    }
    if (this.pendingLedgerSubWaiters.length > 0) {
      const waiters = this.pendingLedgerSubWaiters.splice(0, this.pendingLedgerSubWaiters.length);
      for (const w of waiters) {
        clearTimeout(w.timer);
        w.resolve(null);
      }
    }
    this.ledgerSnapshots.clear();
    this.accountStickyNodes.clear();
    for (const [proxyId, entry] of this.pendingRequests.entries()) {
      clearTimeout(entry.timer);
      this.pendingRequests.delete(proxyId);
      entry.reject(createProxyError('upstreamUnavailable', 'Proxy is shutting down'));
    }
    for (const node of this.nodes) {
      node.destroy();
    }
  }
}
