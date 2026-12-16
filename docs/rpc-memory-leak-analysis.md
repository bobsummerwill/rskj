# RPC and node memory lifetimes

## Executive summary

This audit follows [bobsummerwill/rskj#8](https://github.com/bobsummerwill/rskj/issues/8).
The strongest direct links to RPC and stats collection are **installed filters**,
**WebSocket subscriptions** (`eth_subscribe` / `eth_unsubscribe`, especially `logs`),
and **concurrent stats/diagnostics queries touching unsynchronized access-ordered LRU maps**.
In addition, the audit uncovered **transaction-pool metadata retention**,
**RocksDB native handle leaks**, **P2P timer and peer-channel retention**, and
**server/cache executor lifecycle leaks**.

No retained object or native allocation was found per successful HTTP poll of
`eth_blockNumber`, `eth_syncing`, or `net_peerCount`. Even on the original revision,
a complete HTTP handler chain released the input in the regression test. Why memory
growth correlates with "getting stats" depends on the **method mix** used by stats
agents and dashboards:

| Stats / RPC activity | What accumulated on `master` (`8706123ca`) |
| --- | --- |
| Filter-polling stats agents (e.g. `rsk-stats-agent` / `eth-net-intelligence-api` installing `eth_newBlockFilter` + `eth_newPendingTransactionFilter` and polling `eth_getFilterChanges`) | Every poll renewed filter lifetime while `Filter.events` retained full `Block` (and transaction-list) or `Transaction` object graphs forever. Abandoned `eth_newFilter` (`latest`) instances were also kept alive indefinitely because block callbacks reset `accessTime`. |
| WebSocket stats dashboards (`eth_subscribe` / `eth_unsubscribe` / reconnects) | `RskWebSocketJsonRpcHandler` leaked one `msg.copy()` `ByteBuf` per locally handled frame. Separately, `LogsNotificationEmitter` kept `lastEmitted` across zero-subscriber intervals and then walked the entire intervening chain via `BlockchainBranchComparator.calculateFork` on the next `logs` subscription, loading every intermediate `Block` and its receipts into heap at once. |
| Concurrent stats & diagnostics RPCs (`sco_peerList`, `sco_reputationSummary`, `sco_clearPeerScoring`, `debug_accountTransactionQuota`, Bridge queries) | `PeerScoringManager`, `TxQuotaChecker`, and `RepositoryBtcBlockStoreWithCache` exposed access-ordered `LinkedHashMap`s (`accessOrder = true`) without synchronization on reads; concurrent `get()` calls mutate doubly-linked list pointers and can corrupt chains or retain detached entries. `PeerScoringManager.clearPeerScoring(InetAddress)` also invoked reverse-DNS `getHostName()` while holding the scoring lock. |
| Mempool & gas-price stats (`txpool_*`, `eth_pendingTransactions`, `eth_hashrate`, `eth_gasPrice`) | `TransactionPoolImpl` recorded `transactionBlocks`/`transactionTimes` before validation and left entries behind on rejection, replacement, removal, or failed promotion. `TransactionPoolImpl` and `RskCustomCache` started cleaner threads in constructors. `SimpleHttpClient` (used by `StableMinGasPriceProvider`) failed to close HTTP error streams or disconnect connections. |
| Flushing cached stores, including `rsk_flush` and periodic block flushes | Each RocksDB batch write attempt leaked a native `WriteOptions` handle, and closing/rotating a `RocksDbDataSource` leaked its native `Options` handle. |
| P2P peer churn, RLPx framing, and long/snap sync | `P2pHandler` lacked `handlerRemoved` timer teardown and null-safe `killTimers()`; cancelled tasks stayed queued in static `ScheduledThreadPoolExecutor`s. `PeersInformation` kept disconnected `Channel` key instances across reconnects to equal `(address, nodeId)` peers and did not prune expired peers during active syncs. `NodeBlockProcessor.skeletonCache` and `MessageCodec.incompleteFrames` lacked bounded thread-safe LRU maps, and `SnapSyncState` did not stop its client thread on `onExit()`. |

The audit used source inspection, the pinned Netty 4.1.78.Final and RocksDB JNI
7.10.2 bytecode (`rskj-core/build.gradle:338,342`), and focused Java 17 tests.
There is no heap dump, native allocation profile or endpoint trace from the reporting
node. These findings establish specific ownership and lifecycle defects, without
attributing a measured share of its resident memory to any single one of them.

## Findings by severity

Line numbers refer to the **original** revision `8706123ca54e270d54a3d4bd68475f4ef04eedc7`
on master after CARDAMOM 10.0.0. Java paths start at `rskj-core/src/main/java/`.
Test names refer to the matching packages under `rskj-core/src/test/java/`.
Severity reflects how often the resource can accumulate and what it retains.
No consensus-critical or wire-format behavior is altered.

### High · WebSocket subscription frames lost a buffer reference

**Netty memory, potentially pooled direct memory.** In
`co/rsk/rpc/netty/RskWebSocketJsonRpcHandler.java:75-107`, `msg.copy()` allocated
a second buffer. The one-argument Netty `ByteBufInputStream` leaves its buffer open.
The handler released the copy only on `IOException`. The local response path for
`eth_subscribe`, `eth_unsubscribe` and parameter errors returned at line 97.
An unchecked exception also bypassed release. Netty auto-released the incoming
holder only. A pooled copy could therefore remain unavailable for reuse.

The handler now parses a borrowed `duplicate()` with an independent reader index.
Fallback retains the original frame once for the next handler.
`RskWebSocketJsonRpcHandlerTest` checks success, an exception, the readable fallback
and channel cleanup with an embedded Netty pipeline.

### High · WebSocket log emitter retained a stale block across idle intervals and walked historical forks on re-subscribe

**Java heap and outbound WebSocket buffers.**
`co/rsk/rpc/modules/eth/subscribe/LogsNotificationEmitter.java:51-101` stored the
most recently processed `Block` in an unsynchronized `lastEmitted` field. When the
last `logs` subscriber unsubscribed (explicitly or via `channelInactive`),
`lastEmitted` was not cleared, and subsequent `onBestBlock` callbacks returned early
while `subscriptions.isEmpty()` without advancing `lastEmitted`. That left the old
`Block` and its transactions pinned while idle, and when a client subscribed to `logs`
hours or thousands of blocks later, the next `onBestBlock` invoked
`branchComparator.calculateFork(lastEmitted, block)`
(`co/rsk/core/bc/BlockchainBranchComparator.java:40-67`), walking backwards across
the entire intervening chain, loading every intermediate `Block` into a single
`LinkedList<Block>` in heap, and reading/serializing all of their receipts at once.

Subscription state transitions and `lastEmitted` updates are now coordinated under
a lightweight lock without holding the lock across fork calculation, receipt lookups,
or Netty writes. Whenever the last subscription is removed (by ID or by channel),
`lastEmitted` is cleared to `null` so a later subscription starts cleanly from the
next best block. `LogsNotificationEmitterTest` verifies both ID and channel
unsubscription clear `lastEmitted` and skip historical fork traversal on re-subscribe.

### High · Block callbacks renewed idle log filters

**Java heap.** `org/ethereum/rpc/Web3Impl.java:996-1004` installed a filter in
`org/ethereum/rpc/FilterManager.java:46-53,82-86`. The default start is `latest`
(`org/ethereum/rpc/LogFilter.java:188-198`). Each block called `clearEvents()`
at `LogFilter.java:112-118`, resetting the last access time at
`org/ethereum/rpc/Filter.java:56-60`. With blocks less than five minutes apart,
a client that stopped reading left its filter, criteria and latest matching results
reachable indefinitely. In `FilterManager.java:150-160`, `filtersCleanup()` also
checked and updated `lastCleanup` without atomic coordination and removed keys
without re-checking expiry under concurrent reads.

Only client reads renew `accessTime` now, and `FilterManager` coordinates cleanup
intervals with an `AtomicLong` CAS and `computeIfPresent` expiry re-check.
`FilterTest` and `FilterManagerTest` advance an injected clock across the exact
deadline for both idle and actively read filters.

**Related cleanup.** A one-shot `eth_getLogs` previously installed, read and
uninstalled a filter (`Web3Impl.java:1096-1102`). Evaluating the constructed
`LogFilter` locally avoids exposing transient queries to concurrent block callbacks
in `FilterManager`. `Web3ImplUnitTest` verifies zero registry interactions.

### High · Filter history kept entire blocks and transactions

**Java heap.** `org/ethereum/rpc/NewBlockFilter.java:30-45` and
`org/ethereum/rpc/PendingTransactionFilter.java:28-43` stored full `Block` and
`Transaction` instances in event wrappers. `Filter.java:36-53,63-66` advanced a
cursor for `eth_getFilterChanges` while retaining the full list for
`eth_getFilterLogs`. A long-lived stats poller therefore kept every previously
seen block (including its transaction list) and pending transaction payload
reachable for the lifetime of the filter.

Each event now snapshots only the 32-byte `Keccak256` hash. `NewBlockFilterTest`
and `PendingTransactionFilterTest` verify that the source hash is read once, the
next delta poll is empty, and a full read still returns the accumulated hashes.
Active history still grows by one 32-byte hash per event until filter uninstall
or idle expiry, preserving `eth_getFilterLogs` semantics.

### High · Transaction pool tracking maps retained rejected and replaced hashes

**Java heap.** `co/rsk/core/bc/TransactionPoolImpl.java:58-59,238-281,316-439`
inserted incoming transaction hashes into `transactionBlocks` and `transactionTimes`
before validation completed and did not consistently purge metadata when
transactions were rejected, replaced by a same-nonce bump, explicitly removed, or
dropped during failed queued-to-pending promotion. Its cleaner executors were also
created outside a controlled `start()`/`stop()` lifecycle.

Metadata is now recorded only after a transaction is accepted into `pendingTransactions`
or `queuedTransactions` and removed on replacement, eviction, block import, and
failed successor promotion. Both scheduled cleaners allocate lazily in `start()`
and clear cleanly in `stop()`. `TransactionPoolImplTest` covers rejected, replaced,
removed, and failed-promotion paths as well as cleaner lifecycle.

### High · Unsynchronized access-ordered LRU caches mutated links under concurrent RPC and P2P reads

**Java heap corruption / detached-entry retention and lock stall.**
`co/rsk/util/MaxSizeHashMap.java:26-37` and `LinkedHashMap(..., true)` reorder
their internal doubly-linked list on every `get()` as well as `put()`. Concurrent
unsynchronized reads from JSON-RPC worker threads and P2P/block threads can corrupt
`LinkedHashMap` links into cycles or orphaned chains:

- `co/rsk/scoring/PeerScoringManager.java:83-90,112-176,270-335` synchronized
  `recordEvent` and `getPeersInformation` (`sco_peerList`) on `accessLock`, but
  `getPeerScoring`, `hasGoodReputation`, `clearPeerScoring`, and `isEmpty`
  accessed the access-ordered `peersByNodeID` and `peersByAddress` without
  `accessLock`. In addition, `clearPeerScoring(InetAddress)` (`sco_clearPeerScoring`)
  called `address.getHostName()`, performing a blocking reverse-DNS lookup while
  holding `accessLock`. All map accesses now synchronize on `accessLock`, and
  `clearPeerScoring(InetAddress)` logs `address.getHostAddress()`.
- `co/rsk/net/handler/quota/TxQuotaChecker.java:46-54,110-177` used an
  unsynchronized access-ordered `MaxSizeHashMap` (`accountQuotas`) across
  `debug_accountTransactionQuota`, tx validation, block cleanup, and the periodic
  quota cleaner thread. `accountQuotas` is now wrapped in
  `Collections.synchronizedMap(...)` with synchronized iteration in `cleanMaxQuotas()`.
- `co/rsk/peg/RepositoryBtcBlockStoreWithCache.java:63,115-157,219` shared a
  process-wide `MaxSizeHashMap` across block execution and `eth_call` Bridge
  reads without synchronization; the cache map is now synchronized.

`PeerScoringManagerTest`, `TxQuotaCheckerIntegrationTest`, and
`RepositoryBtcBlockStoreWithCacheTest` exercise these concurrent paths.

### High · RocksDB batch writes lost native options

**Native memory.** `org/ethereum/datasource/RocksDbDataSource.java:281-288,313-329`
closed the `WriteBatch` but passed a new owning `WriteOptions` directly to
`db.write`. RocksDB JNI borrows those options. Every attempt reaching the write,
including a failed attempt before a retry, left its native handle open.
`co/rsk/rpc/modules/rsk/RskModuleImpl.java:61-62` (`rsk_flush`) and periodic
`co/rsk/core/bc/BlockChainFlusher.java:89-145` flushes hit this path across all
cached stores.

The `WriteBatch` and `WriteOptions` now share one try-with-resources scope per
attempt. `RocksDbDataSourceTest` captures real JNI objects across a simulated write
failure and retry and verifies that all handles relinquish native ownership.

### High · P2P timers and peer status keys outlived disconnected channels

**Java heap and Netty channel graphs.**

- `org/ethereum/net/p2p/P2pHandler.java:57-58,81-86,125-135,167-184` and
  `org/ethereum/net/MessageQueue.java:60-66,79-91,175-179` schedule repeating
  tasks (including a 10 ms queue nudger) on static `ScheduledExecutorService`s,
  capturing `P2pHandler` / `MessageQueue` -> `Channel` -> Netty `ChannelPipeline`.
  `P2pHandler` did not override `handlerRemoved`, `killTimers()` dereferenced
  `pingTask` without a null check before closing `msgQueue`, `channelInactive`
  did not propagate downstream, and cancelled tasks remained in the executors'
  delay queues until their next scheduled fire time. Both static executors now
  enable `setRemoveOnCancelPolicy(true)`, `P2pHandler.handlerRemoved` invokes a
  null-safe idempotent `killTimers()`, `MessageQueue.activate` cancels any prior
  task, and `channelInactive` propagates downstream. Verified in `P2pHandlerTest`.
- `co/rsk/net/sync/PeersInformation.java:64,112-120,164-193,228-236` keyed
  `peerStatuses` by `Peer` (`Channel`, whose `equals`/`hashCode` compares remote
  socket address and `Node`). When a peer reconnected from the same endpoint,
  `Map.put(newChannel, status)` updated the value while keeping the dead
  `oldChannel` instance as the map key, both pinning the closed channel graph for
  as long as the peer remained active and returning the dead `Channel` from
  `getBestPeer()`. In addition, `cleanExpired()` ran only in
  `PeerAndModeDecidingSyncState.tick()`, not during active long or snap syncs, and
  concurrent `cleanExpired()` could race with `isMyDifficultyLowerThan` re-querying
  `getPeer(peer)`. `PeersInformation` now replaces stale equal `Peer` keys on both
  `registerPeer` and `getOrRegisterPeer`, evaluates difficulty directly from the
  streamed `SyncPeerStatus`, caps `failedPeers` with a synchronized LRU map, and
  `SyncProcessor.onTimePassed` prunes expired peer statuses across all sync states.
  Verified in `PeersInformationTest` and `SyncProcessorTest`.

### Medium · Database options outlived the database

**Native memory.** `org/ethereum/datasource/RocksDbDataSource.java:56,111-115,343-355,366-373`
allocated a native `Options` at construction and left it open across `close()` or
failed initialization, multiplying on store rotation
(`co/rsk/trie/MultiTrieStore.java:143-148`, `co/rsk/trie/TrieStoreImpl.java:228-229`).

`Options` now belong to a single open database under `resetDbLock`, closing after
`db.close()` or immediately in `finally` if `RocksDB.open` fails.
`RocksDbDataSourceTest` verifies ownership on close, reopen and failed open.

### Medium · Historical sync hashes and incomplete RLPx frames lacked bounded thread-safe eviction

**Java heap, independent of RPC.**

- `co/rsk/net/NodeBlockProcessor.java:57,276-308,320-337` cached historical
  skeleton hashes in an unbounded `HashMap<Long, byte[]>`. It now uses a
  synchronized access-ordered `MaxSizeHashMap` capped at `maxSkeletonChunks + 1`
  (21 entries by default). Verified in `NodeBlockProcessorTest`.
- `org/ethereum/net/rlpx/MessageCodec.java:76-129` tracked incomplete chunked
  frames in Apache `LRUMap` without synchronization and retained an unused legacy
  `org/ethereum/util/LRUMap.java`. `MessageCodec` now uses a synchronized
  `MaxSizeHashMap` capped at `MAX_INCOMPLETE_FRAMES` (16), and the unused
  `LRUMap` class has been removed. Verified in `MessageCodecTest`.

### Medium · Snap sync teardown re-entered `stopSyncing` and left client handler thread running

**Thread and sync-state retention.** `co/rsk/net/sync/SnapSyncState.java:93-128`
started a `SnapSyncClientHandler` thread in `onEnter()`, did not implement
`onExit()` when `SyncProcessor.setSyncState(...)` transitioned away, and re-entered
`syncEventsHandler.stopSyncing()` if `stopSyncing()` was invoked directly.
`SyncState` now exposes `onExit()`, `SnapSyncState.onExit()` interrupts and clears
the client thread without re-entering `SyncProcessor.stopSyncing()`, and
`SnapSyncStateTest` verifies non-reentrant teardown.

### Medium · Failed or repeated server and cache startups leaked event loops or executors

**Threads, selectors and associated heap/native memory.**

- `co/rsk/rpc/netty/Web3HttpServer.java:52-53,91-108` and
  `co/rsk/rpc/netty/Web3WebSocketServer.java:66-67,93-112` allocated Netty
  `NioEventLoopGroup`s in constructors and leaked them if `bind()` failed or was
  interrupted before `NodeRunnerImpl` recorded the started service. Both now
  delegate to `Web3ServerBinding`, allocating groups lazily on `start()`, shutting
  them down on failed/interrupted bind, and preserving interrupt status. Verified
  in `Web3ServerBindingTest`.
- `org/ethereum/net/server/PeerServerImpl.java:65-168` leaked both
  `NioEventLoopGroup`s if `bind()` failed, lacked a `stop()` implementation, and
  could leak its single-thread launcher executor on repeated `start()` or failed
  async startup. `PeerServerImpl` now guards `start()` idempotently, shuts down
  its launcher executor when the server task exits, closes the listening channel
  on `stop()`, and always shuts down both Netty groups in `finally`. Verified in
  `PeerServerImplTest`.
- `co/rsk/net/discovery/UDPServer.java:106-140` did not shut down its
  `NioEventLoopGroup` when `startUDPServer()` exited or failed to bind. It now
  awaits `group.shutdownGracefully().awaitUninterruptibly()` in `finally` without
  masking exceptions and restores the interrupt flag on `InterruptedException`.
  Verified in `UDPServerTest`.
- `co/rsk/util/RskCustomCache.java:36-78` (used by `HashRateCalculator` for
  `eth_hashrate` / `eth_netHashrate`) allocated a `ScheduledExecutorService` in
  its constructor even if `start()` was never called and stored boxed timestamps
  on `CacheElement`. The scheduler is now allocated lazily in `start()` under
  synchronization and cleared in `stop()`, and `CacheElement` uses primitive
  `volatile long` timestamps. Verified in `RskCustomCacheTest`.

### Low · Exception paths abandoned Netty buffers, HTTP error streams, or in-flight futures

**Netty buffers, sockets, and async state.**

- `co/rsk/rpc/netty/JsonRpcWeb3ServerHandler.java:72-116` abandoned its initial
  heap `ByteBuf` when replacing it with an error response; it now releases
  `responseContent` on `Exception | Error` whenever ownership was not transferred
  to a `Web3Result`. Verified in `JsonRpcWeb3ServerHandlerTest`.
- `org/ethereum/net/server/Channel.java:124-126` and
  `org/ethereum/net/rlpx/HandshakeHandler.java:146-148,275-277` allocated pooled
  `ByteBuf`s via `ctx.alloc().buffer(...)` before encoding/writing bytes; if frame
  encoding failed prior to `ctx.writeAndFlush(byteBufMsg)`, the pooled buffer was
  not released. Ownership handoff is now guarded with `try`/`finally`. Verified in
  `ChannelTest`.
- `co/rsk/net/http/SimpleHttpClient.java:43-78` did not close `conn.getErrorStream()`
  on non-2xx HTTP responses or call `conn.disconnect()` in `finally`, and
  `co/rsk/mine/gas/provider/StableMinGasPriceProvider.java:114-128` caught only
  `HttpException` inside its async refresh supplier so unexpected `RuntimeException`s
  left `refreshing` non-null until timeout. Both are now cleaned up and covered by
  `SimpleHttpClientTest` and `StableMinGasPriceProviderTest`.

## Transport ownership checks

In `co/rsk/rpc/netty/`, the original HTTP and WebSocket fallback pipelines had
**compensating ownership errors**. `JsonRpcWeb3FilterHandler.java:125` and
`RskWebSocketJsonRpcHandler.java:107` forwarded an input without retaining it
before auto-release. `JsonRpcWeb3ServerHandler.java:75` supplied an extra retain
when opening a stream that did not release on close. The two operations balanced
on ordinary end-to-end reads. Removing only the server retain would have broken
the pipeline.

Each forwarding handler now transfers one reference, as
`LogTracingFilterHandler.java:31-32` and `Web3HttpMethodFilterHandler.java:28-34`
already did. A rejected request stays with the rejecting handler and is flushed on
`channelReadComplete` before `ChannelFutureListener.CLOSE` closes the socket. The
server borrows its input until automatic release. HTTP and WebSocket result handlers
transfer the output to Netty in a response or frame and flush on read completion
(`Web3ResultHttpResponseHandler.java:42-60`,
`Web3ResultWebSocketResponseHandler.java:27-33`). Embedded-channel tests check
individual handoffs and the full HTTP path using a literal `eth_blockNumber` result.

The subscription handler is `RskWebSocketJsonRpcHandler`.
Explicit unsubscribe and `channelInactive` at `RskWebSocketJsonRpcHandler.java:126-134`
reach all four emitters via `co/rsk/rpc/EthSubscriptionNotificationEmitter.java:75-91`:
`BlockHeaderNotificationEmitter`, `LogsNotificationEmitter`,
`PendingTransactionsNotificationEmitter` and `SyncNotificationEmitter`.
`LogsNotificationEmitter` now drops its `lastEmitted` block reference whenever no
log subscriptions remain active. The listener registrations belong to the shared
services assembled in `co/rsk/RskContext.java:1022-1032,2134-2198`. Neither an
ordinary poll nor a new subscription installs a new Ethereum listener.

`JsonRpcCustomServer.java:38-57,68-85,106-114` builds dispatch names once and uses
per-call responses. Timeout scopes remove themselves and clear the thread-local
set when empty (`ExecTimeoutContext.java:95-105`). The response-size scope
removes its owner (`ResponseSizeLimitContext.java:59-63`). The server nests both
using try-with-resources, including on errors. The HTTP tracing MDC entry also
has a close scope. No per-request state was found accumulating on these workers.

## Endpoint and service audit

The following paths were checked for additional owners of completed requests.
References to `Web3Impl` are in `org/ethereum/rpc/`. Module implementations are
under `co/rsk/rpc/modules/`.

| Calls | Ownership and limits observed |
| --- | --- |
| `web3_clientVersion`, `web3_sha3`, `rpc_modules`, `net_version`, `net_listening`, protocol versions | `Web3Impl.java:198-224,240-250,268-303,1106-1118` reads configuration and service fields or builds a local hash or module map. |
| `eth_syncing`, `eth_blockNumber`, coinbase, mining and gas price | `Web3Impl.java:305-349,381-403` reads current service state and creates scalar results or a sync DTO. `StableMinGasPriceProvider` HTTP refreshes now release connections and error streams cleanly. |
| `net_peerCount`, `net_peerList` | `Web3Impl.java:253-265,372-377` consumes the active peer snapshot. The list of strings belongs to the response. |
| `eth_hashrate`, `eth_netHashrate` | `Web3Impl.java:352-368` requests one hour. `co/rsk/metrics/HashRateCalculator.java:56-99` walks parents and reuses headers in `RskCustomCache` (60-second idle TTL, lazy cleaner thread started by `Web3Impl.start()` and shut down in `Web3Impl.stop()`). |
| `eth_getBlockByNumber`, `eth_getBlockByHash`, block counts, uncles, transactions and receipts | `Web3Impl.java:617-768,774-963` builds local DTOs, potentially including all transactions. The block and sender caches have size limits listed below. |
| `eth_getLogs` and log filters | `org/ethereum/rpc/LogFilter.java:104-108,230-309,317-334,343-351` scans blocks and receipts with configurable range and result checks. Missing complete, confirmed bloom ranges can be written to `co/rsk/logfilter/BlocksBloomStore.java:104-107` (disk-backed RocksDB/LevelDB store without an unbounded in-memory cache). |
| `eth_call`, `eth_estimateGas`, account, code and storage reads including `rsk_getStorageBytesAt` | `Web3Impl.java:412-575,1193-1210`, `eth/EthModule.java:151-207,228-258` and `co/rsk/core/ReversibleTransactionExecutor.java:65,128` use request-scoped overrides and tracking repositories. `co/rsk/rpc/ExecutionBlockRetriever.java:60,119-164,194-207` caches one pending result, invalidates it on chain or pending events and removes its listener on stop. `EthModuleTransactionInstant` clears `BlockExecutor.transactionResults` in `finally`. |
| `txpool_status`, `txpool_content`, `txpool_inspect`, `eth_pendingTransactions` | `txpool/TxPoolModuleImpl.java:62-84,145-165` and `Web3Impl.java:902-906` group or render current transactions for the caller. Pool membership and metadata cleanup are handled by `co/rsk/core/bc/TransactionPoolImpl.java`. |
| `rsk_*` headers, raw receipts, receipt nodes, shutdown and flush | `rsk/RskModuleImpl.java:61-161` delegates lifecycle operations or returns locally encoded values and receipt proof nodes. The explicit flush path is covered above. |
| `debug_*` queue, quota and transaction or block tracing | `debug/DebugModuleImpl.java:50-113` reads the queue size or account quota, or delegates to a tracer. `TxQuotaChecker` caps account quotas at 400,000 entries under synchronization. `debug/trace/RskTracer.java:76,114` and `debug/trace/call/CallTracer.java:89,158` create trace processors for the current execution. |
| `trace_transaction`, `trace_block`, `trace_filter`, `trace_get` | `trace/TraceModuleImpl.java:88-141,186,247` builds local trace trees or lists. Replay and serialization can allocate heavily while in flight, with no shared retained result history. |
| `mnr_getWork` and the three Bitcoin block submission methods | `mnr/MnrModuleImpl.java:55-105` reads work or parses a submission. The bitcoinj context slot is replaced per thread. `co/rsk/mine/MinerServerImpl.java:88,189-198,518` limits work by hash to 20 entries. |
| `sco_peerList`, `sco_reputationSummary`, banned addresses, ban, unban and clear | `Web3Impl.java:1257-1346` renders scoring data or deliberately changes policy state under `PeerScoringManager`'s `accessLock` without reverse-DNS lookups. |

### Metrics, peers and sync

- `co/rsk/metrics/profilers/impl/JmxProfiler.java:35-67` registers a fixed set
  of metric kinds. `co/rsk/metrics/jmx/JmxMetric.java:25-69` aggregates scalar
  durations. `org/ethereum/net/server/Stats.java:28-78`, `PeerStatistics.java:28-36`,
  `org/ethereum/net/NodeStatistics.java:38-74,123-125` and
  `org/ethereum/sync/SyncStatistics.java:28-42` keep counters, averages or the
  last status. There is no growing sample list.
- `org/ethereum/net/server/ChannelManagerImpl.java:121-132,273-294` removes
  disconnected peers and expires recent disconnect records.
  `org/ethereum/net/NodeManager.java:44-45,87,108-123` trims its node handlers
  toward 2,000 after a 3,000 threshold.
  `co/rsk/net/discovery/NodeChallengeManager.java` removes challenges on validation
  and cleans timed-out entries via `PeerExplorer.clean()`.
- `co/rsk/net/SyncProcessor.java:50,123-132,304-307,410-415,524-525` removes
  responses, clears pending messages on sync teardown, caps `pendingMessages` at
  100,000, and periodically sweeps expired peer statuses in `PeersInformation`.
  `PeersInformation` caps `failedPeers` at 10 entries and replaces stale equal
  `Channel` keys on reconnect. `co/rsk/net/BlockNodeInformation.java:42-47`
  limits tracked block keys (default 1,000), and
  `co/rsk/net/BlockSyncService.java:141-149` releases old stored blocks.
- **Live work can accumulate.** `co/rsk/net/NodeMessageHandler.java:55,132,296,344`
  limits the recent-message cache to 5,000 by default and removes zeroed per-node
  counters in `MessageCounter`, while its work queue and
  `co/rsk/net/AsyncNodeBlockProcessor.java:54,166,217` use unbounded queues.
  Consumers remove work. A growing backlog while producers outpace consumers
  needs queue-depth measurements (`debug_wireProtocolQueueSize`) before attributing
  it to retained completed work.
- **Address reputation has no automatic size limit.**
  `co/rsk/scoring/PeerScoringManager.java:83-92` bounds `peersByNodeID` via LRU
  eviction (`scoring.nodes.number`) but keeps `peersByAddress` until explicit
  `sco_clearPeerScoring` removal. Evicting IP reputation would alter banning
  policy and `sco_*` RPC results, so this audit leaves policy semantics intact.
  `co/rsk/scoring/PeerScoringReporterService.java:34-52` schedules one captured
  list and shuts down its executor on `stop()`.

### Repositories, caches and native reads

- `co/rsk/db/StateRootHandler.java:41-52` translates a header to a root.
  `co/rsk/db/RepositoryLocator.java:52-85,94-104` builds a trie view and
  `org/ethereum/db/MutableRepository.java:354-355` creates tracking layers.
  These are Java views. No RocksDB snapshot handle is acquired.
  `co/rsk/core/SnapshotManager.java:53-59,85-92` separately records block heights
  for explicit `evm_snapshot` calls until reset or revert.
- `co/rsk/trie/Trie.java:745-746` and `co/rsk/trie/NodeReference.java:103-122`
  load children and optionally memoize them on that trie. The trace-only
  thread-local in `co/rsk/trie/TrieStoreImpl.java:45,153-167,211-218,236-244`
  contains six integer counters. It holds no trie, request, block or repository.
- `org/ethereum/db/IndexedBlockStore.java:72-73` caps blocks at 5,000 and
  sibling entries at 50,000. `co/rsk/db/MapDBBlocksIndex.java:49-58,166-168`
  uses persistent index maps and closes the index database.
  `org/ethereum/db/ReceiptStoreImpl.java:107-113` and
  `org/ethereum/db/ReceiptStoreImplV2.java:117-122` decode stored bytes per lookup.
  `org/ethereum/core/BlockTxSignatureCache.java:27` and
  `ReceivedTxSignatureCache.java:27` set synchronized LRU limits of 900 and 6,000
  respectively.
- `org/ethereum/datasource/DataSourceWithCache.java:62-63,139-143,247-249,308-316`
  limits the committed cache, flushes oversized pending changes and clears
  successfully written entries. `co/rsk/RskContext.java:1309-1341` disposes
  the trie store and closes state roots, receipts, blocks, blooms and wallet.
- `org/ethereum/datasource/RocksDbDataSource.java:159,242-257` uses plain
  `db.get(key)` and scopes the `keys()` iterator with try-with-resources.
  The separate `RocksDbKeyIterator.java:30-36` transfers close responsibility
  to the caller. `co/rsk/cli/tools/DbMigrate.java:193` uses it in a resource scope.
  No application-created `ReadOptions` or RocksDB `Snapshot` was found in the
  audited reads.

## Verification and remaining evidence

The regression checks observe Netty reference counts, JNI handle ownership,
filter and cache expiry at injected clock deadlines, log-subscription state
reset across zero-subscriber gaps, transaction-pool metadata maps, reconnected
peer-key replacement, P2P timer cancellation on handler removal, HTTP error-stream
and connection closure, store/frame LRU eviction, and Netty event-loop/executor
shutdown. They avoid GC timing and RSS thresholds.

Across the affected Java 17 suites (`LogsNotificationEmitterTest`, `co.rsk.rpc.netty.*`,
`FilterTest`, `FilterManagerTest`, `NewBlockFilterTest`, `PendingTransactionFilterTest`,
`Web3ImplUnitTest`, `Web3ImplTest`, `Web3EthModuleTest`, `co.rsk.rpc.modules.txpool.*`,
`co.rsk.rpc.modules.debug.*`, `RocksDbDataSourceTest`, `TransactionPoolImplTest`,
`RskCustomCacheTest`, `HashRateCalculatorTest`, `NodeBlockProcessorTest`,
`SyncProcessorTest`, `NetBlockStoreTest`, `BlockSyncServiceTest`, `PeersInformationTest`,
`PeerAndModeDecidingSyncStateTest`, `SnapSyncStateTest`, `UDPServerTest`,
`co.rsk.net.handler.quota.*`, `SimpleHttpClientTest`, `StableMinGasPriceProviderTest`,
`RepositoryBtcBlockStoreWithCacheTest`, `PeerScoringManagerTest`, `P2pHandlerTest`,
`HandshakeHandlerTest`, `MessageCodecTest`, `ChannelTest`, `ChannelManagerImplTest`,
`PeerServerImplTest`, and `RskContextTest`), 720 tests passed with 0 failures and
10 skips. Running `Web3ImplTest` in a separate Gradle invocation from earlier
native-secp256k1/context-initializing suites avoids a pre-existing
`eth_sign_testSignatureGenerationToBeAlways32BytesLength` ordering failure that
also reproduces on unmodified `master`. Verification also passed
`:rskj-core:assemble -x test`, `:rskj-core:checkstyleMain`,
`:rskj-core:checkstyleTest`, `:rskj-core:spotlessJavaCheck`, and `git diff --check`.

To attribute an operator's live memory graph, compare RPC method counts, WebSocket
subscription churn, installed filter counts, mempool rejection rates, block imports,
and store flushes over the same interval. Separate live Java heap after GC from
Netty direct allocator usage and process RSS. A heap dominator path through
`FilterManager.installedFilters`, `LogsNotificationEmitter`, `TransactionPoolImpl`,
or `PeersInformation` distinguishes retained Java state from temporary JSON trees,
whereas RocksDB JNI allocations require native allocator profiling.
