# LARC source patch

Besu Java source under `besu-larc/` implements LARC's ephemeral-state spill
mechanism (destination-address-scoped spill scoring/metadata/logging plus the
pending-transaction and spill-storage plumbing it depends on).

**Known scope limitation**: LARC also touches several core Besu files shared
with sibling papers in the same working tree (RACE, LASS/RAAC) —
`BlockTransactionSelector.java`, `TransactionPool.java`,
`TransactionPoolFactory.java`, `LayeredPendingTransactions.java`,
`AbstractPendingTransactionsSorter.java`, and others. Those integration-point
diffs were not included here because they have not yet been attributed
line-by-line to LARC specifically versus the other papers that also modify
them in the same tree. The files included above are LARC-exclusive (new
files, `larc` package) plus their one hard dependency
(`TransactionSpillStorage.java`, shared with LASS).
