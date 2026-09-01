/*
 * LARC: Locality-Aware Residency Control
 * LARCSpillMetadata — lightweight in-memory record for an externalized transaction.
 *
 * Only this record remains heap-resident after a transaction is spilled. The full
 * Transaction object and all pool index entries are removed from the heap.
 *
 * Fields chosen to support:
 *   - Spill scoring on future candidates (fee, age, locality)
 *   - Restore ordering (warm-address-first)
 *   - Duplicate prevention on restore (hash check)
 *   - Nonce-safe restore (sender + nonce + senderNonceAtSpill)
 *   - Metrics reporting (estimatedBytes, spillTimeMs)
 */
package org.hyperledger.besu.ethereum.eth.transactions.larc;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.Wei;

public final class LARCSpillMetadata {

  public final Hash hash;
  public final Address sender;
  public final long nonce;
  public final Wei maxFeePerGas;        // effective max fee (legacy gasPrice or EIP-1559 maxFee)
  public final Address toAddress;       // null for contract creation
  public final double localityScore;    // EWMA warm-state score at spill time [0, 1]
  public final long spillTimeMs;        // System.currentTimeMillis() at spill
  public final long senderNonceAtSpill; // pool's next-nonce for sender at spill time
  public final int estimatedBytes;      // estimated heap bytes freed

  private boolean pendingRestore = false; // set when queued for restore

  public LARCSpillMetadata(
      final Hash hash,
      final Address sender,
      final long nonce,
      final Wei maxFeePerGas,
      final Address toAddress,
      final double localityScore,
      final long senderNonceAtSpill,
      final int estimatedBytes) {
    this.hash = hash;
    this.sender = sender;
    this.nonce = nonce;
    this.maxFeePerGas = maxFeePerGas;
    this.toAddress = toAddress;
    this.localityScore = localityScore;
    this.spillTimeMs = System.currentTimeMillis();
    this.senderNonceAtSpill = senderNonceAtSpill;
    this.estimatedBytes = estimatedBytes;
  }

  public long ageMs() {
    return System.currentTimeMillis() - spillTimeMs;
  }

  public void markPendingRestore() {
    this.pendingRestore = true;
  }

  public boolean isPendingRestore() {
    return pendingRestore;
  }

  @Override
  public String toString() {
    return String.format(
        "LARCSpillMetadata{hash=%s, sender=%s, nonce=%d, localityScore=%.3f, age=%dms}",
        hash.toHexString().substring(0, 10), sender, nonce, localityScore, ageMs());
  }
}
