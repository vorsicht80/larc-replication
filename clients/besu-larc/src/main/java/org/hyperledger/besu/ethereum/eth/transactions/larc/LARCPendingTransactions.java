/*
 * LARC: Locality-Aware Residency Control for Managed Blockchain Clients
 *
 * LARCPendingTransactions — decorator over LayeredPendingTransactions that implements
 * true heap-reclaiming spill and locality-aware restore.
 *
 * Unlike the original LASS ESpillPendingTransactions prototype, LARC achieves genuine
 * heap reclamation by calling removeTransaction(Hash) after serializing to RocksDB,
 * so that the Transaction object and its pool-index references are actually freed.
 *
 * Correctness invariants maintained:
 *   - No transaction loss: every spilled tx is findable in RocksDB until restored or confirmed
 *   - No nonce-order violation: only trailing (future-nonce) txs are spilled
 *   - No duplicate admission: hash-set guard on restore path
 *   - No corruption of pool indexes: removal uses standard pool API
 *   - LARC affects only pending residency, not consensus or execution semantics
 *
 * Configuration via JVM system properties:
 *   -Dlarc.mode=DISABLED|LASS_COMPAT|LOCALITY_AWARE   (default: LOCALITY_AWARE)
 *   -Dlarc.activate.heap.ratio=0.75                    (default: 0.75)
 *   -Dlarc.deactivate.heap.ratio=0.60                  (default: 0.60)
 *   -Dlarc.activate.gc.overhead=0.08                   (default: 0.08)
 *   -Dlarc.deactivate.gc.overhead=0.05                 (default: 0.05)
 *   -Dlarc.spill.batch.size=20                         (default: 20)
 *   -Dlarc.restore.batch.size=10                       (default: 10)
 *   -Dlarc.min.pool.size=50                            (default: 50)  keep at least this many
 *   -Dlarc.protected.nonce.window=16                   (default: 16)  nonces protected from spill per sender
 *   -Dlarc.decision.log=/path/decisions.csv            (optional)
 *   -Dlarc.counter.log=/path/counters.csv              (optional)
 */
package org.hyperledger.besu.ethereum.eth.transactions.larc;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.eth.transactions.PendingTransaction;
import org.hyperledger.besu.ethereum.eth.transactions.PendingTransactionAddedListener;
import org.hyperledger.besu.ethereum.eth.transactions.PendingTransactionDroppedListener;
import org.hyperledger.besu.ethereum.eth.transactions.PendingTransactions;
import org.hyperledger.besu.ethereum.eth.transactions.TransactionAddedResult;
import org.hyperledger.besu.ethereum.eth.transactions.TransactionSpillStorage;
import org.hyperledger.besu.ethereum.eth.transactions.layered.LayeredPendingTransactions;
import org.hyperledger.besu.ethereum.mainnet.feemarket.FeeMarket;
import org.hyperledger.besu.evm.account.Account;

import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;
import java.lang.management.MemoryUsage;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class LARCPendingTransactions implements PendingTransactions {
  private static final Logger LOG = LoggerFactory.getLogger(LARCPendingTransactions.class);

  public enum Mode { DISABLED, LASS_COMPAT, LOCALITY_AWARE }

  // ── Configuration ────────────────────────────────────────────────────────────
  private final Mode mode;
  private final double activateHeapRatio;
  private final double deactivateHeapRatio;
  private final double activateGcOverhead;
  private final double deactivateGcOverhead;
  private final int spillBatchSize;
  private final int restoreBatchSize;
  private final int minPoolSize;
  private final int protectedNonceWindow;

  // ── Core components ──────────────────────────────────────────────────────────
  private final LayeredPendingTransactions delegate;
  private final TransactionSpillStorage spillStorage;
  private final StateLocalityTracker localityTracker;
  private final LARCSpillScorer scorer;
  private final LARCMetricsLogger metricsLogger;

  // ── State ────────────────────────────────────────────────────────────────────
  // hash → lightweight metadata (only field retained after spill)
  private final Map<Hash, LARCSpillMetadata> spilledMetadata = new ConcurrentHashMap<>();
  private volatile boolean spillingActive = false;
  private final ScheduledExecutorService scheduler;

  // ── JVM monitoring ──────────────────────────────────────────────────────────
  private final MemoryMXBean memoryBean = ManagementFactory.getMemoryMXBean();
  private final List<GarbageCollectorMXBean> gcBeans = ManagementFactory.getGarbageCollectorMXBeans();
  private long lastGcTime = 0;
  private long lastMeasurementTime = System.currentTimeMillis();

  // ── Construction ─────────────────────────────────────────────────────────────

  public LARCPendingTransactions(
      final LayeredPendingTransactions delegate,
      final TransactionSpillStorage spillStorage,
      final StateLocalityTracker localityTracker) {

    this.delegate = delegate;
    this.spillStorage = spillStorage;
    this.localityTracker = localityTracker;

    // Parse config from system properties
    this.mode = parseMode(System.getProperty("larc.mode", "LOCALITY_AWARE"));
    this.activateHeapRatio   = parseDouble("larc.activate.heap.ratio",   0.75);
    this.deactivateHeapRatio = parseDouble("larc.deactivate.heap.ratio", 0.60);
    this.activateGcOverhead   = parseDouble("larc.activate.gc.overhead",   0.08);
    this.deactivateGcOverhead = parseDouble("larc.deactivate.gc.overhead", 0.05);
    this.spillBatchSize      = parseInt("larc.spill.batch.size",        20);
    this.restoreBatchSize    = parseInt("larc.restore.batch.size",      10);
    this.minPoolSize         = parseInt("larc.min.pool.size",           50);
    this.protectedNonceWindow = parseInt("larc.protected.nonce.window", 16);
    this.scorer = LARCSpillScorer.defaultScorer(localityTracker);

    LARCMetricsLogger tmpLogger = null;
    final String decisionLog = System.getProperty("larc.decision.log");
    final String counterLog  = System.getProperty("larc.counter.log");
    if (decisionLog != null && counterLog != null) {
      try {
        tmpLogger = new LARCMetricsLogger(decisionLog, counterLog);
      } catch (Exception e) {
        LOG.warn("LARC: failed to open metrics logs: {}", e.getMessage());
      }
    }
    this.metricsLogger = tmpLogger;

    // Initialise GC baseline
    for (GarbageCollectorMXBean gc : gcBeans) lastGcTime += gc.getCollectionTime();

    // Background monitoring (only if mode is not DISABLED)
    if (mode != Mode.DISABLED) {
      this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
        final Thread t = new Thread(r, "larc-monitor");
        t.setDaemon(true);
        return t;
      });
      scheduler.scheduleAtFixedRate(this::monitorCycle, 2, 2, TimeUnit.SECONDS);
      LOG.info("LARC: initialized mode={} activateHeap={} activateGc={}",
          mode, activateHeapRatio, activateGcOverhead);
    } else {
      this.scheduler = null;
      LOG.info("LARC: disabled (pass-through mode)");
    }
  }

  // ── Monitor cycle ────────────────────────────────────────────────────────────

  private void monitorCycle() {
    try {
      final double heapRatio = heapUsageRatio();
      final double gcOverhead = gcOverheadRatio();

      if (!spillingActive && shouldActivate(heapRatio, gcOverhead)) {
        spillingActive = true;
        LOG.info("LARC: ELEVATED — heap={:.1f}% gc={:.1f}%",
            heapRatio * 100, gcOverhead * 100);
        performSpill();
      } else if (spillingActive && shouldDeactivate(heapRatio, gcOverhead)) {
        spillingActive = false;
        LOG.info("LARC: RECOVERY — heap={:.1f}% gc={:.1f}%",
            heapRatio * 100, gcOverhead * 100);
        performRestore();
      } else if (spillingActive) {
        performSpill();
      }

      // Periodic snapshot update and log
      if (metricsLogger != null) {
        metricsLogger.updateNonceGapSnapshot(
            countNonceGapBlockedSenders(), countExternalizedFrontierTxs());
      }
      if (metricsLogger != null && System.currentTimeMillis() % 60_000 < 2_000) {
        LOG.info("{}", metricsLogger.summary());
      }
    } catch (Exception e) {
      LOG.error("LARC: error in monitor cycle", e);
    }
  }

  private boolean shouldActivate(final double heap, final double gc) {
    return heap > activateHeapRatio || gc > activateGcOverhead;
  }

  private boolean shouldDeactivate(final double heap, final double gc) {
    return heap < deactivateHeapRatio && gc < deactivateGcOverhead;
  }

  // ── Spill path ───────────────────────────────────────────────────────────────

  private synchronized void performSpill() {
    final List<PendingTransaction> candidates = new ArrayList<>(delegate.getPendingTransactions());

    final int poolSize = candidates.size();
    if (poolSize <= minPoolSize) return;

    final int maxToSpill = Math.min(spillBatchSize, poolSize - minPoolSize);
    if (maxToSpill <= 0) return;

    final long now = System.currentTimeMillis();
    final long maxFee = scorer.maxFee(candidates);

    // Per-sender: minimum pending nonce defines the protected frontier window.
    // Transactions at nonce in [minNonce, minNonce + protectedNonceWindow] must not be spilled;
    // spilling them would create a nonce-gap mining stall once the chain catches up to this sender.
    final Map<Address, Long> minNonce = candidates.stream()
        .collect(Collectors.groupingBy(
            PendingTransaction::getSender,
            Collectors.collectingAndThen(
                Collectors.minBy(Comparator.comparingLong(PendingTransaction::getNonce)),
                opt -> opt.map(PendingTransaction::getNonce).orElse(Long.MAX_VALUE))));

    // Score each candidate — only nonce-safe suffix TXs are eligible for spill
    final List<ScoredTx> scored = candidates.stream()
        .filter(pt -> !spilledMetadata.containsKey(pt.getHash()))   // skip already-spilled
        .filter(pt -> {
          final long senderMin = minNonce.getOrDefault(pt.getSender(), Long.MAX_VALUE);
          return pt.getNonce() > senderMin + protectedNonceWindow;  // outside protected window
        })
        .map(pt -> {
          final OptionalLong senderNextNonce = delegate.getNextNonceForSender(pt.getSender());
          final double s = scorer.score(pt, maxFee, senderNextNonce, now);
          return new ScoredTx(pt, s);
        })
        .sorted(Comparator.comparingDouble(st -> -st.score)) // descending: highest score first
        .limit(maxToSpill)
        .collect(Collectors.toList());

    int spilled = 0;
    for (ScoredTx st : scored) {
      final long t0 = System.nanoTime();
      final boolean ok = spillOne(st.pt, st.score, now);
      final long latencyNs = System.nanoTime() - t0;
      if (ok) {
        spilled++;
        if (metricsLogger != null) {
          metricsLogger.recordSpill(spilledMetadata.get(st.pt.getHash()), st.score, latencyNs);
        }
      }
    }

    if (spilled > 0) {
      LOG.info("LARC: spilled {} txs (pool={} extern={})", spilled, delegate.size(),
          spilledMetadata.size());
    }
  }

  @SuppressWarnings("unused")
  private boolean spillOne(final PendingTransaction pt, final double score, final long now) {
    final Hash hash = pt.getHash();
    if (spilledMetadata.containsKey(hash)) return false;

    final Transaction tx = pt.getTransaction();

    // 1. Serialize to RocksDB FIRST (so the tx is safe before removal)
    try {
      spillStorage.spillTransaction(tx);
    } catch (Exception e) {
      LOG.warn("LARC: failed to serialize tx {} to RocksDB: {}", hash, e.getMessage());
      return false;
    }

    // 2. Build lightweight metadata
    final Address toAddr = tx.getTo().orElse(null);
    final double localityScore = localityTracker.getScore(toAddr);
    final OptionalLong poolNonce = delegate.getNextNonceForSender(pt.getSender());
    final long senderNonce = poolNonce.orElse(0L);
    final Wei fee = tx.getGasPrice().orElse(tx.getMaxFeePerGas().orElse(Wei.ZERO));
    final int estBytes = estimateBytes(tx);

    final LARCSpillMetadata meta = new LARCSpillMetadata(
        hash, pt.getSender(), pt.getNonce(), fee, toAddr,
        localityScore, senderNonce, estBytes);
    spilledMetadata.put(hash, meta);

    // 3. Remove from in-memory pool — TRUE HEAP RECLAMATION
    delegate.removeTransaction(hash);

    LOG.debug("LARC: spilled {} (sender={} nonce={} locality={:.3f})",
        hash.toHexString().substring(0, 10), pt.getSender(), pt.getNonce(), localityScore);
    return true;
  }

  // ── Restore path ─────────────────────────────────────────────────────────────

  private synchronized void performRestore() {
    if (spilledMetadata.isEmpty()) return;

    // Per-sender frontier: min spilled nonce per sender — these unblock mining and go first.
    final Map<Address, Long> senderMinSpilled = new java.util.HashMap<>();
    for (final LARCSpillMetadata m : spilledMetadata.values()) {
      senderMinSpilled.merge(m.sender, m.nonce, Math::min);
    }

    // Priority order: (1) frontier TXs first, (2) lower nonce, (3) higher locality, (4) older age
    final List<LARCSpillMetadata> toRestore = spilledMetadata.values().stream()
        .filter(m -> !m.isPendingRestore())
        .sorted((a, b) -> {
          final boolean aFrontier = (a.nonce == senderMinSpilled.getOrDefault(a.sender, Long.MAX_VALUE));
          final boolean bFrontier = (b.nonce == senderMinSpilled.getOrDefault(b.sender, Long.MAX_VALUE));
          if (aFrontier != bFrontier) return aFrontier ? -1 : 1;
          if (a.nonce != b.nonce) return Long.compare(a.nonce, b.nonce);
          if (a.localityScore != b.localityScore) return Double.compare(b.localityScore, a.localityScore);
          return Long.compare(a.spillTimeMs, b.spillTimeMs);
        })
        .limit(restoreBatchSize)
        .collect(Collectors.toList());

    toRestore.forEach(LARCSpillMetadata::markPendingRestore);

    int restored = 0;
    for (LARCSpillMetadata meta : toRestore) {
      final long t0 = System.nanoTime();
      final boolean ok = restoreOne(meta);
      final long latencyNs = System.nanoTime() - t0;
      if (metricsLogger != null) {
        metricsLogger.recordRestore(meta, latencyNs, ok);
      }
      if (ok) restored++;
    }

    if (restored > 0) {
      LOG.info("LARC: restored {} txs (extern={})", restored, spilledMetadata.size());
    }
  }

  private boolean restoreOne(final LARCSpillMetadata meta) {
    final Hash hash = meta.hash;

    // Duplicate prevention: if pool already has the tx (e.g. re-broadcast), skip restore
    if (delegate.getTransactionByHash(hash).isPresent()) {
      spilledMetadata.remove(hash);
      spillStorage.removeTransaction(hash);
      if (metricsLogger != null) metricsLogger.recordDuplicatePrevented(meta);
      return false;
    }

    // Read from RocksDB
    final Optional<Transaction> maybeTx = spillStorage.restoreTransaction(hash);
    if (maybeTx.isEmpty()) {
      // Transaction was confirmed or invalidated while externalized
      spilledMetadata.remove(hash);
      LOG.debug("LARC: tx {} not found in spill storage (confirmed?)", hash.toHexString().substring(0, 10));
      return false;
    }

    final Transaction tx = maybeTx.get();
    final PendingTransaction.Local restoredPt = new PendingTransaction.Local.Priority(tx);

    // Restore via the pool's restore path using stored sender nonce
    try {
      final TransactionAddedResult result =
          delegate.restoreSpilledTransaction(restoredPt, meta.senderNonceAtSpill);
      if (result.isSuccess()) {
        spilledMetadata.remove(hash);
        spillStorage.removeTransaction(hash);
        LOG.debug("LARC: restored {} (sender={} nonce={})",
            hash.toHexString().substring(0, 10), meta.sender, meta.nonce);
        return true;
      } else {
        LOG.debug("LARC: restore rejected {} reason={}", hash.toHexString().substring(0, 10), result);
        return false;
      }
    } catch (Exception e) {
      LOG.warn("LARC: restore exception for {}: {}", hash.toHexString().substring(0, 10), e.getMessage());
      return false;
    }
  }

  // ── PendingTransactions delegation ───────────────────────────────────────────

  @Override
  public void reset() {
    spilledMetadata.clear();
    delegate.reset();
  }

  @Override
  public void evictOldTransactions() { delegate.evictOldTransactions(); }

  @Override
  public List<Transaction> getLocalTransactions() { return delegate.getLocalTransactions(); }

  @Override
  public List<Transaction> getPriorityTransactions() { return delegate.getPriorityTransactions(); }

  @Override
  public TransactionAddedResult addTransaction(
      final PendingTransaction transaction, final Optional<Account> maybeSenderAccount) {
    final Hash hash = transaction.getHash();
    // If a tx arrives that we had spilled, cancel the restore and let the pool re-admit
    if (spilledMetadata.containsKey(hash)) {
      spilledMetadata.remove(hash);
      spillStorage.removeTransaction(hash);
      LOG.debug("LARC: spilled tx re-submitted by peer, cancelling restore for {}", hash.toHexString().substring(0, 10));
    }
    return delegate.addTransaction(transaction, maybeSenderAccount);
  }

  @Override
  public void selectTransactions(final TransactionSelector selector) {
    delegate.selectTransactions(selector);
  }

  @Override
  public long maxSize() { return delegate.maxSize(); }

  @Override
  public int size() { return delegate.size(); }

  @Override
  public boolean containsTransaction(final Transaction transaction) {
    if (spilledMetadata.containsKey(transaction.getHash())) return true;
    return delegate.containsTransaction(transaction);
  }

  @Override
  public Optional<Transaction> getTransactionByHash(final Hash transactionHash) {
    if (spilledMetadata.containsKey(transactionHash)) {
      return spillStorage.restoreTransaction(transactionHash);
    }
    return delegate.getTransactionByHash(transactionHash);
  }

  @Override
  public void removeTransaction(final Hash transactionHash) {
    // If this is a spilled tx being externally removed (confirmed, invalidated), clean up
    if (spilledMetadata.remove(transactionHash) != null) {
      spillStorage.removeTransaction(transactionHash);
    }
    delegate.removeTransaction(transactionHash);
  }

  @Override
  public Collection<PendingTransaction> getPendingTransactions() {
    return delegate.getPendingTransactions();
  }

  @Override
  public long subscribePendingTransactions(final PendingTransactionAddedListener listener) {
    return delegate.subscribePendingTransactions(listener);
  }

  @Override
  public void unsubscribePendingTransactions(final long id) {
    delegate.unsubscribePendingTransactions(id);
  }

  @Override
  public long subscribeDroppedTransactions(final PendingTransactionDroppedListener listener) {
    return delegate.subscribeDroppedTransactions(listener);
  }

  @Override
  public void unsubscribeDroppedTransactions(final long id) {
    delegate.unsubscribeDroppedTransactions(id);
  }

  @Override
  public OptionalLong getNextNonceForSender(final Address sender) {
    return delegate.getNextNonceForSender(sender);
  }

  @Override
  public void manageBlockAdded(
      final BlockHeader blockHeader,
      final List<Transaction> confirmedTransactions,
      final List<Transaction> reorgTransactions,
      final FeeMarket feeMarket) {
    // Clean up spilled entries for confirmed transactions
    for (Transaction confirmed : confirmedTransactions) {
      final Hash h = confirmed.getHash();
      if (spilledMetadata.remove(h) != null) {
        spillStorage.removeTransaction(h);
        LOG.debug("LARC: spilled tx confirmed, cleaning up {}", h.toHexString().substring(0, 10));
      }
    }
    delegate.manageBlockAdded(blockHeader, confirmedTransactions, reorgTransactions, feeMarket);
    // Demand-driven restore: confirmed TXs advance sender nonce frontiers; any externalized
    // frontier TX is now immediately needed by the chain — don't wait for the 2s monitor tick.
    if (!spilledMetadata.isEmpty()) {
      performRestore();
    }
  }

  @Override
  public String toTraceLog() { return delegate.toTraceLog(); }

  @Override
  public String logStats() {
    return delegate.logStats() + " | LARC extern=" + spilledMetadata.size()
        + (metricsLogger != null ? " | " + metricsLogger.summary() : "");
  }

  @Override
  public Optional<Transaction> restoreBlob(final Transaction transaction) {
    return delegate.restoreBlob(transaction);
  }

  // ── Shutdown ─────────────────────────────────────────────────────────────────

  public void shutdown() {
    if (scheduler != null) {
      scheduler.shutdown();
      try { scheduler.awaitTermination(5, TimeUnit.SECONDS); }
      catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }
    if (metricsLogger != null) metricsLogger.close();
  }

  // ── JVM monitoring helpers ───────────────────────────────────────────────────

  private double heapUsageRatio() {
    final MemoryUsage heap = memoryBean.getHeapMemoryUsage();
    final long max = heap.getMax();
    return max > 0 ? (double) heap.getUsed() / max : 0.0;
  }

  private double gcOverheadRatio() {
    final long nowMs = System.currentTimeMillis();
    long curGcMs = 0;
    for (GarbageCollectorMXBean gc : gcBeans) curGcMs += gc.getCollectionTime();

    final long deltaTime = nowMs - lastMeasurementTime;
    final long deltaGc   = curGcMs - lastGcTime;

    lastMeasurementTime = nowMs;
    lastGcTime = curGcMs;

    return deltaTime > 0 ? (double) deltaGc / deltaTime : 0.0;
  }

  // ── Utility ──────────────────────────────────────────────────────────────────

  private static int estimateBytes(final Transaction tx) {
    // Rough estimate: 200 bytes base + data length
    return 200 + tx.getPayload().size();
  }

  private static Mode parseMode(final String s) {
    try { return Mode.valueOf(s); }
    catch (IllegalArgumentException e) { return Mode.LOCALITY_AWARE; }
  }

  private static double parseDouble(final String key, final double def) {
    final String v = System.getProperty(key);
    if (v == null) return def;
    try { return Double.parseDouble(v); }
    catch (NumberFormatException e) { return def; }
  }

  private static int parseInt(final String key, final int def) {
    final String v = System.getProperty(key);
    if (v == null) return def;
    try { return Integer.parseInt(v); }
    catch (NumberFormatException e) { return def; }
  }

  // ── Nonce-gap health metrics ─────────────────────────────────────────────────

  private long countNonceGapBlockedSenders() {
    if (spilledMetadata.isEmpty()) return 0;
    final Map<Address, Long> senderMinSpilled = new java.util.HashMap<>();
    for (final LARCSpillMetadata m : spilledMetadata.values()) {
      senderMinSpilled.merge(m.sender, m.nonce, Math::min);
    }
    long blocked = 0;
    for (final Map.Entry<Address, Long> e : senderMinSpilled.entrySet()) {
      final OptionalLong poolNext = delegate.getNextNonceForSender(e.getKey());
      if (poolNext.isPresent() && poolNext.getAsLong() == e.getValue()) blocked++;
    }
    return blocked;
  }

  private long countExternalizedFrontierTxs() {
    // One frontier TX per sender with externalized TXs (their minimum-nonce spilled TX)
    final java.util.Set<Address> senders = new java.util.HashSet<>();
    for (final LARCSpillMetadata m : spilledMetadata.values()) {
      senders.add(m.sender);
    }
    return senders.size();
  }

  private static class ScoredTx {
    final PendingTransaction pt;
    final double score;
    ScoredTx(final PendingTransaction pt, final double score) {
      this.pt = pt;
      this.score = score;
    }
  }
}
