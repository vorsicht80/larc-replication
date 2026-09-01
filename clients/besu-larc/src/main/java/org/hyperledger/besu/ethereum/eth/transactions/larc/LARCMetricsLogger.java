/*
 * LARC: Locality-Aware Residency Control
 * LARCMetricsLogger — CSV per-event metrics writer with atomic counters.
 *
 * Writes to two files:
 *   - larc_decisions.csv : one row per spill/restore decision
 *   - larc_counters.csv  : periodic (30-second) snapshot of aggregate counters
 *
 * All counter methods are thread-safe (AtomicLong).
 */
package org.hyperledger.besu.ethereum.eth.transactions.larc;

import java.io.FileWriter;
import java.io.IOException;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicLong;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class LARCMetricsLogger implements AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(LARCMetricsLogger.class);

  // ── Aggregate counters ───────────────────────────────────────────────────────
  private final AtomicLong totalSpilled        = new AtomicLong(0);
  private final AtomicLong totalRestored       = new AtomicLong(0);
  private final AtomicLong currentExternalized = new AtomicLong(0);
  private final AtomicLong duplicatePrevented  = new AtomicLong(0);
  private final AtomicLong failedRestores      = new AtomicLong(0);
  private final AtomicLong totalBytesExternalized = new AtomicLong(0);

  // ── Latency accumulators (ns) ────────────────────────────────────────────────
  private final AtomicLong totalSpillDecisionNs  = new AtomicLong(0);
  private final AtomicLong spillDecisionCount    = new AtomicLong(0);
  private final AtomicLong totalRestoreNs        = new AtomicLong(0);
  private final AtomicLong restoreCount          = new AtomicLong(0);

  // ── Frontier restore counters ────────────────────────────────────────────────
  private final AtomicLong frontierRestoreCount   = new AtomicLong(0);
  private final AtomicLong totalFrontierRestoreNs = new AtomicLong(0);
  private final AtomicLong failedFrontierRestores = new AtomicLong(0);

  // ── Nonce-gap health snapshots (written from monitor thread, read in flush) ──
  private volatile long snapshotNonceGapBlockedSenders    = 0;
  private volatile long snapshotExternalizedFrontierCount = 0;

  private final PrintWriter decisionWriter;
  private final PrintWriter counterWriter;
  private long lastCounterDumpMs = System.currentTimeMillis();
  private static final long COUNTER_DUMP_INTERVAL_MS = 30_000L;

  private static final String DECISION_HEADER =
      "timestamp_ms,event,hash,sender,nonce,locality_score,fee_gwei,age_ms,spill_score,latency_us";
  private static final String COUNTER_HEADER =
      "timestamp_ms,total_spilled,total_restored,currently_externalized,"
          + "duplicate_prevented,failed_restores,bytes_externalized,"
          + "avg_spill_decision_us,avg_restore_us,"
          + "nonce_gap_blocked_senders,externalized_frontier_tx_count,"
          + "frontier_restore_count,avg_frontier_restore_us";

  public LARCMetricsLogger(final String decisionLogPath, final String counterLogPath)
      throws IOException {
    final boolean decisionNeedsHeader = needsHeader(decisionLogPath);
    decisionWriter = new PrintWriter(new FileWriter(decisionLogPath, StandardCharsets.UTF_8, true), true);
    if (decisionNeedsHeader) decisionWriter.println(DECISION_HEADER);

    final boolean counterNeedsHeader = needsHeader(counterLogPath);
    counterWriter  = new PrintWriter(new FileWriter(counterLogPath, StandardCharsets.UTF_8, true), true);
    if (counterNeedsHeader) counterWriter.println(COUNTER_HEADER);
  }

  // ── Counter accessors ────────────────────────────────────────────────────────

  public void recordSpill(final LARCSpillMetadata meta, final double spillScore, final long latencyNs) {
    totalSpilled.incrementAndGet();
    currentExternalized.incrementAndGet();
    totalBytesExternalized.addAndGet(meta.estimatedBytes);
    totalSpillDecisionNs.addAndGet(latencyNs);
    spillDecisionCount.incrementAndGet();

    decisionWriter.printf(
        "%d,SPILL,%s,%s,%d,%.4f,%d,%d,%.4f,%d%n",
        Instant.now().toEpochMilli(),
        meta.hash.toHexString().substring(0, 10),
        meta.sender.toHexString().substring(0, 10),
        meta.nonce,
        meta.localityScore,
        meta.maxFeePerGas.toLong() / 1_000_000_000L,
        meta.ageMs(),
        spillScore,
        latencyNs / 1_000L);

    maybeFlushCounters();
  }

  public void recordRestore(final LARCSpillMetadata meta, final long latencyNs, final boolean success) {
    if (success) {
      totalRestored.incrementAndGet();
      currentExternalized.decrementAndGet();
    } else {
      failedRestores.incrementAndGet();
    }
    totalRestoreNs.addAndGet(latencyNs);
    restoreCount.incrementAndGet();

    decisionWriter.printf(
        "%d,%s,%s,%s,%d,%.4f,%d,%d,%.4f,%d%n",
        Instant.now().toEpochMilli(),
        success ? "RESTORE_OK" : "RESTORE_FAIL",
        meta.hash.toHexString().substring(0, 10),
        meta.sender.toHexString().substring(0, 10),
        meta.nonce,
        meta.localityScore,
        meta.maxFeePerGas.toLong() / 1_000_000_000L,
        meta.ageMs(),
        0.0,
        latencyNs / 1_000L);

    maybeFlushCounters();
  }

  public void recordDuplicatePrevented(final LARCSpillMetadata meta) {
    duplicatePrevented.incrementAndGet();
    currentExternalized.decrementAndGet();
    LOG.debug("LARC: duplicate restore prevented for {}", meta.hash.toHexString().substring(0, 10));
  }

  // ── Counters snapshot ────────────────────────────────────────────────────────

  public long getTotalSpilled()        { return totalSpilled.get(); }
  public long getTotalRestored()       { return totalRestored.get(); }
  public long getCurrentExternalized() { return currentExternalized.get(); }
  public long getDuplicatePrevented()  { return duplicatePrevented.get(); }
  public long getFailedRestores()      { return failedRestores.get(); }
  public long getTotalBytesExternalized() { return totalBytesExternalized.get(); }

  public long avgSpillDecisionUs() {
    long cnt = spillDecisionCount.get();
    return cnt == 0 ? 0 : totalSpillDecisionNs.get() / cnt / 1_000L;
  }

  public long avgRestoreUs() {
    long cnt = restoreCount.get();
    return cnt == 0 ? 0 : totalRestoreNs.get() / cnt / 1_000L;
  }

  public long avgFrontierRestoreUs() {
    long cnt = frontierRestoreCount.get();
    return cnt == 0 ? 0 : totalFrontierRestoreNs.get() / cnt / 1_000L;
  }

  public void updateNonceGapSnapshot(
      final long nonceGapBlockedSenders, final long externalizedFrontierCount) {
    this.snapshotNonceGapBlockedSenders    = nonceGapBlockedSenders;
    this.snapshotExternalizedFrontierCount = externalizedFrontierCount;
  }

  public void recordFrontierRestore(
      final LARCSpillMetadata meta, final long latencyNs, final boolean success) {
    if (success) {
      frontierRestoreCount.incrementAndGet();
      totalFrontierRestoreNs.addAndGet(latencyNs);
    } else {
      failedFrontierRestores.incrementAndGet();
    }
    recordRestore(meta, latencyNs, success);
  }

  public String summary() {
    return String.format(
        "LARC: spilled=%d restored=%d extern=%d dupPrev=%d failRst=%d bytes=%d "
            + "avgSpillUs=%d avgRstUs=%d ngBlocked=%d frontierExtern=%d frontierRst=%d",
        totalSpilled.get(), totalRestored.get(), currentExternalized.get(),
        duplicatePrevented.get(), failedRestores.get(), totalBytesExternalized.get(),
        avgSpillDecisionUs(), avgRestoreUs(),
        snapshotNonceGapBlockedSenders, snapshotExternalizedFrontierCount,
        frontierRestoreCount.get());
  }

  private void maybeFlushCounters() {
    long now = System.currentTimeMillis();
    if (now - lastCounterDumpMs >= COUNTER_DUMP_INTERVAL_MS) {
      lastCounterDumpMs = now;
      counterWriter.printf(
          "%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d%n",
          now,
          totalSpilled.get(),
          totalRestored.get(),
          currentExternalized.get(),
          duplicatePrevented.get(),
          failedRestores.get(),
          totalBytesExternalized.get(),
          avgSpillDecisionUs(),
          avgRestoreUs(),
          snapshotNonceGapBlockedSenders,
          snapshotExternalizedFrontierCount,
          frontierRestoreCount.get(),
          avgFrontierRestoreUs());
    }
  }

  @Override
  public void close() {
    if (decisionWriter != null) { decisionWriter.flush(); decisionWriter.close(); }
    if (counterWriter  != null) { counterWriter.flush();  counterWriter.close(); }
  }

  private static boolean needsHeader(final String path) {
    final java.io.File f = new java.io.File(path);
    return !f.exists() || f.length() == 0;
  }
}
