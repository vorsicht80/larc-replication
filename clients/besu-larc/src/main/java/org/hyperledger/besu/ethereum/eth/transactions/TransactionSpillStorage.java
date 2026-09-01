/*
 * Copyright Hyperledger Besu Contributors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package org.hyperledger.besu.ethereum.eth.transactions;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.rlp.RLP;
import org.hyperledger.besu.plugin.services.storage.KeyValueStorage;

import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.tuweni.bytes.Bytes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * E-Spill Transaction Spill Storage
 * 
 * Provides RocksDB-backed persistence for transactions that are spilled
 * from memory when GC pressure is high. Part of the e-spill memory
 * management system.
 * 
 * Spilled transactions are stored with their hash as key and RLP-encoded
 * transaction as value. This allows quick retrieval when memory pressure
 * reduces and transactions can be restored to the in-memory pool.
 */
public class TransactionSpillStorage {
  private static final Logger LOG = LoggerFactory.getLogger(TransactionSpillStorage.class);
  
  private final KeyValueStorage storage;
  private final AtomicLong spilledCount = new AtomicLong(0);
  private final AtomicLong restoredCount = new AtomicLong(0);
  private final AtomicLong removedCount = new AtomicLong(0);
  
  /**
   * Create spill storage with the given KeyValueStorage backend
   * 
   * @param storage RocksDB or other key-value storage implementation
   */
  public TransactionSpillStorage(final KeyValueStorage storage) {
    this.storage = storage;
    LOG.info("E-SPILL: TransactionSpillStorage initialized");
  }
  
  /**
   * Spill a transaction to disk storage
   * 
   * @param transaction Transaction to spill
   */
  public void spillTransaction(final Transaction transaction) {
    Hash txHash = transaction.getHash();
    Bytes encoded = RLP.encode(transaction::writeTo);
    
    final var tx = storage.startTransaction();
    tx.put(txHash.toArrayUnsafe(), encoded.toArrayUnsafe());
    tx.commit();
    
    spilledCount.incrementAndGet();
    
    LOG.debug("E-SPILL: Spilled transaction {} to disk (total spilled: {})",
        txHash.toHexString(), spilledCount.get());
  }
  
  /**
   * Restore a transaction from disk storage
   * 
   * @param txHash Hash of the transaction to restore
   * @return Optional containing the transaction if found, empty otherwise
   */
  public Optional<Transaction> restoreTransaction(final Hash txHash) {
    return storage.get(txHash.toArrayUnsafe())
        .map(bytes -> {
          Transaction tx = Transaction.readFrom(RLP.input(Bytes.wrap(bytes)));
          restoredCount.incrementAndGet();
          LOG.debug("E-SPILL: Restored transaction {} from disk (total restored: {})",
              txHash.toHexString(), restoredCount.get());
          return tx;
        });
  }
  
  /**
   * Remove a spilled transaction from storage
   * 
   * @param txHash Hash of the transaction to remove
   */
  public void removeTransaction(final Hash txHash) {
    final var tx = storage.startTransaction();
    tx.remove(txHash.toArrayUnsafe());
    tx.commit();
    
    removedCount.incrementAndGet();
    LOG.debug("E-SPILL: Removed transaction {} from spill storage", txHash.toHexString());
  }
  
  /**
   * Get total number of transactions that have been spilled
   * 
   * @return Count of spilled transactions
   */
  public long getSpilledCount() {
    return spilledCount.get();
  }
  
  /**
   * Get total number of transactions that have been restored
   * 
   * @return Count of restored transactions
   */
  public long getRestoredCount() {
    return restoredCount.get();
  }
  
  /**
   * Get total number of transactions removed from spill storage
   * 
   * @return Count of removed transactions
   */
  public long getRemovedCount() {
    return removedCount.get();
  }
  
  /**
   * Get human-readable statistics
   * 
   * @return Statistics string
   */
  public String getStats() {
    return String.format("E-SPILL Storage: Spilled=%d, Restored=%d, Removed=%d, Net=%d",
        spilledCount.get(),
        restoredCount.get(),
        removedCount.get(),
        spilledCount.get() - restoredCount.get() - removedCount.get());
  }
  
  /**
   * Clear all spilled transactions from storage
   * WARNING: This removes all spilled data permanently
   */
  public void clear() {
    storage.clear();
    LOG.warn("E-SPILL: Cleared all spilled transactions from storage");
  }
}
