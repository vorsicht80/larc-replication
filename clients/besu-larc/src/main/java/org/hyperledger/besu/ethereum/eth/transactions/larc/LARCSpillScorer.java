/*
 * LARC: Locality-Aware Residency Control
 * LARCSpillScorer — computes a per-transaction spill priority score.
 *
 * Higher score = spill first.
 *
 * spill_score(tx) =
 *     w_low_locality * (1 - locality_score(tx.to))    // low-locality txs spilled first
 *   + w_low_fee      * (1 - normalized_fee(tx))       // low-fee txs spilled first
 *   + w_age          * normalized_age(tx)              // older/staler txs spilled first
 *   - w_executable   * is_nonce_head(tx, poolNonce)   // executable txs kept in memory
 *
 * All components are in [0, 1]. Weights sum is not constrained to 1 (scores are for ordering only).
 *
 * The "executable" penalty is large so that head-of-nonce-chain txs are almost never spilled.
 * LARC should only spill trailing (future-nonce) txs to avoid creating nonce gaps in ReadyLayer.
 */
package org.hyperledger.besu.ethereum.eth.transactions.larc;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.eth.transactions.PendingTransaction;

import java.util.Collection;
import java.util.OptionalLong;

public class LARCSpillScorer {

  private final double wLowLocality;
  private final double wLowFee;
  private final double wAge;
  private final double wExecutable;
  private final StateLocalityTracker tracker;

  private static final long MAX_AGE_MS = 300_000L; // 5-minute normalizer

  public LARCSpillScorer(
      final StateLocalityTracker tracker,
      final double wLowLocality,
      final double wLowFee,
      final double wAge,
      final double wExecutable) {
    this.tracker = tracker;
    this.wLowLocality = wLowLocality;
    this.wLowFee = wLowFee;
    this.wAge = wAge;
    this.wExecutable = wExecutable;
  }

  public static LARCSpillScorer defaultScorer(final StateLocalityTracker tracker) {
    return new LARCSpillScorer(tracker, 0.40, 0.25, 0.20, 0.80);
  }

  /**
   * Compute spill score for a single pending transaction.
   * Higher score = higher priority to spill.
   *
   * @param pt           the pending transaction
   * @param maxFee       maximum effective fee across all candidates (for normalization)
   * @param poolNonce    the next expected nonce for this sender (from pool)
   * @param now          current time in ms (passed in for consistency across a batch)
   */
  public double score(
      final PendingTransaction pt,
      final long maxFee,
      final OptionalLong poolNonce,
      final long now) {

    final Address to = toAddress(pt);
    final double localityScore = tracker.getScore(to);
    final double lowLocalityComponent = 1.0 - localityScore;

    final long fee = effectiveFee(pt);
    final double normFee = maxFee > 0 ? Math.min(1.0, (double) fee / maxFee) : 0.0;
    final double lowFeeComponent = 1.0 - normFee;

    final long addedAtMs = pt.getAddedAt();
    final long ageMs = now - addedAtMs;
    final double ageComponent = Math.min(1.0, (double) ageMs / MAX_AGE_MS);

    final boolean isExecutable = poolNonce.isPresent()
        && pt.getNonce() == poolNonce.getAsLong();
    final double executablePenalty = isExecutable ? 1.0 : 0.0;

    return wLowLocality * lowLocalityComponent
        + wLowFee * lowFeeComponent
        + wAge * ageComponent
        - wExecutable * executablePenalty;
  }

  /**
   * Rank candidates by spill score (highest first = spill first).
   * Returns scores normalized relative to each other for this batch.
   */
  public long maxFee(final Collection<PendingTransaction> candidates) {
    return candidates.stream()
        .mapToLong(this::effectiveFee)
        .max()
        .orElse(1L);
  }

  private long effectiveFee(final PendingTransaction pt) {
    return pt.getTransaction().getGasPrice()
        .orElse(pt.getTransaction().getMaxFeePerGas().orElse(Wei.ZERO))
        .toLong();
  }

  private static Address toAddress(final PendingTransaction pt) {
    return pt.getTransaction().getTo().orElse(null);
  }
}
