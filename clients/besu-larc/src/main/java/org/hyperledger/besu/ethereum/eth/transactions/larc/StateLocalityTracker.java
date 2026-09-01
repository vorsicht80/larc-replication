/*
 * LARC: Locality-Aware Residency Control
 * StateLocalityTracker — EWMA-based warm-set tracking shared between LAST block scheduler
 * and LARC residency manager.
 *
 * Moved from besu-blockcreation to besu-eth so that LARCPendingTransactions (in eth module)
 * can read locality scores for spill decision-making without a circular module dependency.
 *
 * Thread safety: warm-set writes happen inside the block-creation FutureTask (single thread);
 * LARC reads happen from the background spill thread. Reads are protected by volatile reads of
 * the scores map copy; correctness is best-effort (stale warm-set does not break correctness).
 */
package org.hyperledger.besu.ethereum.eth.transactions.larc;

import org.hyperledger.besu.datatypes.Address;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

public class StateLocalityTracker {

  private static final double DECAY_PER_TX = 0.98;
  private static final double DECAY_PER_BLOCK = 0.80;
  private static final double WARM_THRESHOLD = 0.05;
  private static final double ACCESS_DELTA = 1.0;

  // volatile snapshot: LARC reads this; block-creation thread writes via scores
  private volatile Map<Address, Double> scoresSnapshot = Collections.emptyMap();
  private final Map<Address, Double> scores = new HashMap<>();

  private long warmHits = 0;
  private long coldMisses = 0;

  // ── Public API ──────────────────────────────────────────────────────────────

  public void recordAccess(final Set<Address> addresses) {
    for (Address addr : addresses) {
      scores.merge(addr, ACCESS_DELTA, Double::sum);
    }
    publishSnapshot();
  }

  public void onTransactionBoundary() {
    scores.replaceAll((addr, score) -> score * DECAY_PER_TX);
    scores.entrySet().removeIf(e -> e.getValue() < WARM_THRESHOLD);
    publishSnapshot();
  }

  public void reset() {
    scores.replaceAll((addr, score) -> score * DECAY_PER_BLOCK);
    scores.entrySet().removeIf(e -> e.getValue() < WARM_THRESHOLD);
    warmHits = 0;
    coldMisses = 0;
    publishSnapshot();
  }

  public boolean isWarm(final Address addr) {
    if (addr == null) return false;
    return scoresSnapshot.getOrDefault(addr, 0.0) >= WARM_THRESHOLD;
  }

  /** Returns tanh-normalized locality score in [0, 1]. */
  public double getScore(final Address addr) {
    if (addr == null) return 0.0;
    double raw = scoresSnapshot.getOrDefault(addr, 0.0);
    return Math.tanh(raw);
  }

  public void observeAccess(final Address addr) {
    if (addr == null) return;
    if (isWarm(addr)) {
      warmHits++;
    } else {
      coldMisses++;
    }
  }

  public int getWarmSetSize() {
    return scoresSnapshot.size();
  }

  public long getWarmHits() {
    return warmHits;
  }

  public long getColdMisses() {
    return coldMisses;
  }

  public long getTotalObservations() {
    return warmHits + coldMisses;
  }

  public double getWarmHitRate() {
    long total = warmHits + coldMisses;
    return total == 0 ? 0.0 : (double) warmHits / total;
  }

  // ── Internal ────────────────────────────────────────────────────────────────

  private void publishSnapshot() {
    scoresSnapshot = new HashMap<>(scores);
  }
}
