# RPC and node memory lifetimes

## Executive summary

This audit follows [bobsummerwill/rskj#8](https://github.com/bobsummerwill/rskj/issues/8).
The strongest links to RPC are **WebSocket subscription requests** and **installed filters**.
The WebSocket handler lost ownership of a copied buffer. New blocks kept abandoned log
filters alive. Clients that kept polling block or pending-transaction filters also kept
every previously reported block or transaction reachable. Separately, RocksDB lost
native handles on batch writes and database disposal.

I found no retained object or native allocation per successful HTTP poll of
`eth_blockNumber`, `eth_syncing`, or `net_peerCount`. Even on the original revision,
a complete HTTP handler chain released the input in the regression test. A dashboard's
method mix matters more than its request count.

| Activity | What increases with activity |
| --- | --- |
| Subscribe, unsubscribe or recreate subscriptions on reconnect | One unreleased copy per locally handled frame in the original WebSocket handler. Notifications on an existing subscription take a different path. |
| Install filters and poll changes | Polling extends the lifetime of history. Blocks and pending transactions add entries. Empty polls alone add none. Abandoned latest-block log filters also survived while blocks arrived. |
| Fetch full blocks, logs, traces, pool contents or peer lists | Decoded objects, JSON and output buffers occupy memory while requests are in flight. Concurrent polls can increase peak memory. A rejected response also discarded a buffer without releasing it. |
| Flush cached stores, including through `rsk_flush` | Each RocksDB batch write attempt lost a native handle. Block processing also flushes stores without RPC traffic. |
| Serve peer sync requests, rotate stores or start RPC servers | These have independent lifetimes. Reading sync status does not perform these operations. |

The audit used source inspection, the pinned Netty 4.1.78.Final and RocksDB JNI
7.10.2 bytecode (`rskj-core/build.gradle:338,342`), and focused Java 17 tests.
There is no heap dump, native allocation profile or endpoint trace from the reporting
node. These findings establish specific ownership defects, without attributing a
measured share of its resident memory to any of them.

## Findings by severity

Line numbers refer to the **original** revision `8706123ca54e270d54a3d4bd68475f4ef04eedc7`
on master after CARDAMOM 10.0.0. Java paths start at `rskj-core/src/main/java/`.
Test names refer to the matching packages under `rskj-core/src/test/java/`.
Severity reflects how often the resource can accumulate and what it retains.
No critical finding was established.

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

### High · Block callbacks renewed idle log filters

**Java heap.** `org/ethereum/rpc/Web3Impl.java:996-1004` installed a filter in
`org/ethereum/rpc/FilterManager.java:46-53,82-86`. The default start is `latest`
(`org/ethereum/rpc/LogFilter.java:188-198`). Each block called `clearEvents()`
at `LogFilter.java:112-118`, resetting the last access time at
`org/ethereum/rpc/Filter.java:56-60`. With blocks less than five minutes apart,
a client that stopped reading left its filter, criteria and latest matching results
reachable indefinitely. The number of abandoned filters could grow even though
each filter replaced its results.

Only client reads renew the timestamp now. The timestamp is visible across threads.
The existing cleanup is opportunistic, with a five-minute timeout and a one-minute
sweep interval on registration, reads and incoming events
(`FilterManager.java:105-161`). An idle node may wait until the next such operation.
`FilterTest` advances an injected clock across the exact deadline for both idle
and actively read filters.

**Related cleanup.** A one-shot `eth_getLogs` previously installed, read and
uninstalled a filter (`Web3Impl.java:1096-1102`). Successful reads did remove it,
but the registry was exposed to concurrent block callbacks and removal depended on
reaching the last step. The query now reads the same constructed log filter locally.
`Web3ImplUnitTest` verifies zero registry interactions. This is a lifetime simplification,
with no evidence of a leak on every successful log query.

### High · Filter history kept entire blocks and transactions

**Java heap.** `org/ethereum/rpc/NewBlockFilter.java:30-45` and
`org/ethereum/rpc/PendingTransactionFilter.java:28-43` stored the original objects
in event wrappers. `Filter.java:36-53,63-66` advanced a cursor for changes while
retaining the list for full reads. `Web3Impl.java:1013-1035,1054-1085` exposes
both reads. A live filter could keep old blocks, their transaction lists or pending
transaction payloads reachable long after their other owners dropped them.

Each event now captures only the object holding the 32-byte hash. Changes traverse just the
unread suffix. `NewBlockFilterTest` and `PendingTransactionFilterTest` check that the
source hash is read once, the next poll is empty and a full read still returns the
original hash. **Active history still grows by one hash per event per filter.**
Deleting delivered hashes or truncating history would change `eth_getFilterLogs`.
Uninstall and idle cleanup release the filter.

### High · RocksDB batch writes lost native options

**Native memory.** `org/ethereum/datasource/RocksDbDataSource.java:281-288,313-329`
closed the `WriteBatch` but passed a new owning `WriteOptions` directly to
`db.write`. RocksDB JNI borrows those options. Every attempt reaching the write,
including a failed attempt before a retry, left its native handle open.

`co/rsk/rpc/modules/rsk/RskModuleImpl.java:61-62` can force the same flush used by
block processing (`co/rsk/core/bc/BlockChainFlusher.java:89-145`).
`org/ethereum/datasource/DataSourceWithCache.java:232-249` calls the backing
batch writer even for an empty batch. A RocksDB point read at
`RocksDbDataSource.java:159` does not use this path.

The batch and options now share one try-with-resources scope per attempt.
`RocksDbDataSourceTest` captures real JNI objects across a simulated write failure
and successful retry and checks that all four handles relinquish ownership.

### Medium · Database options outlived the database

**Native memory.** `org/ethereum/datasource/RocksDbDataSource.java:56,111-115,343-355,366-373`
allocated a native `Options` at construction. Closing the database left this separate
handle open. Failed initialization also lacked cleanup. The multiplier is data
source creation, including store rotation
(`co/rsk/trie/MultiTrieStore.java:143-148`, `co/rsk/trie/TrieStoreImpl.java:228-229`).

Options now belong to a single open database under the existing lifecycle lock.
They close after the database, or immediately if opening fails. Reopening allocates
fresh options with the same settings. `RocksDbDataSourceTest` checks ownership on
close, reopen and a failed open.

### Medium · Historical sync hashes had no eviction

**Java heap, independent of RPC.** The peer message visitor at
`co/rsk/net/messages/MessageVisitor.java:146` calls
`co/rsk/net/NodeBlockProcessor.java:276-304`. A map at line 57 retained a hash
per distinct eligible historical height (`NodeBlockProcessor.java:318-335`).
Restricting the length of one response left the union of all ranges unbounded.

The access-ordered `MaxSizeHashMap` holds at most one full response worth of
hashes, `maxSkeletonChunks + 1` including the final block. The default is 21
(`rskj-core/src/main/resources/reference.conf:383`). Older ranges may need another
block-store lookup. The near-tip bypass and message construction are unchanged.
`NodeBlockProcessorTest` verifies a hit, eviction, refetch and response delivery.

### Low · Exception responses abandoned their first output buffer

**Netty heap buffer.** `co/rsk/rpc/netty/JsonRpcWeb3ServerHandler.java:72-116`
allocated an unpooled output buffer. Payload, JSON stream, timeout, size and
unexpected errors replaced it with a separately encoded error. Closing
`ByteBufOutputStream` left the original reference count at one. The backing heap
array was eligible for GC once unreachable. This is a release defect with no
evidence of persistent direct-memory growth on this path.

The normal output is now either transferred in a `Web3Result` or released before
propagating an exception or error. `JsonRpcWeb3ServerHandlerTest` captures the
discarded buffer on a response-limit error, checks zero remaining references
and verifies that the outgoing error still has one owner and code `-32011`.

### Low · Failed RPC startup left event loops without an owner

**Netty threads, selectors and associated heap/native resources.**
`co/rsk/rpc/netty/Web3HttpServer.java:52-53,91-96,105-108` and
`co/rsk/rpc/netty/Web3WebSocketServer.java:66-67,93-112` created both event-loop
groups in their constructors and shut them down only in `stop()`.
`co/rsk/NodeRunnerImpl.java:106-120,142-145` tracks a service for rollback only
after its start returns. A failed bind could therefore strand the groups in a
surviving JVM. An interrupted bind was logged and treated as a successful start.

Both transports now use `Web3ServerBinding` to allocate on start, shut down
both groups on failure and close the listening channel on stop. Bind failures
propagate as startup errors so the node runner can roll back earlier services.
Interruption preserves the interrupt flag. `Web3ServerBindingTest` stubs Netty
binding and verifies lazy allocation and shutdown on failure and interruption.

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
already did. A rejected request stays with the rejecting handler. The server
borrows its input until automatic release. HTTP and WebSocket result handlers
transfer the output to Netty in a response or frame and flush on read completion
(`Web3ResultHttpResponseHandler.java:42-60`,
`Web3ResultWebSocketResponseHandler.java:27-33`). Embedded-channel tests check
individual handoffs and the full HTTP path using a literal `eth_blockNumber` result.

The subscription handler in this revision is `RskWebSocketJsonRpcHandler`.
There is no separate `RskJsonRpcHandler` class. Explicit unsubscribe and
`channelInactive` at `RskWebSocketJsonRpcHandler.java:126-134` reach all four
maps via `co/rsk/rpc/EthSubscriptionNotificationEmitter.java:75-91`.
In `co/rsk/rpc/modules/eth/subscribe/`, see
`BlockHeaderNotificationEmitter.java:40-61`, `LogsNotificationEmitter.java:51-79`,
`PendingTransactionsNotificationEmitter.java:40-61` and
`SyncNotificationEmitter.java:42-75`. These hold active subscriptions. The log
emitter also keeps a single last block. The listener registrations belong to
the shared services assembled in `co/rsk/RskContext.java:1022-1032,2134-2198`.
Neither an ordinary poll nor a new subscription installs a new Ethereum listener.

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
| `eth_syncing`, `eth_blockNumber`, coinbase, mining and gas price | `Web3Impl.java:305-349,381-403` reads current service state and creates scalar results or a sync DTO. These reads do not enqueue sync work. |
| `net_peerCount`, `net_peerList` | `Web3Impl.java:253-265,372-377` consumes the active peer snapshot. The list of strings belongs to the response. |
| `eth_hashrate`, `eth_netHashrate` | `Web3Impl.java:352-368` requests one hour. `co/rsk/metrics/HashRateCalculator.java:56-99` walks parents and reuses headers. The 60-second idle TTL is refreshed on access and swept periodically, with timer shutdown on stop (`co/rsk/RskContext.java:710`, `co/rsk/util/RskCustomCache.java:46-78`, `Web3Impl.java:188-194`). Frequent reads keep the working set warm. This is time-based eviction. |
| `eth_getBlockByNumber`, `eth_getBlockByHash`, block counts, uncles, transactions and receipts | `Web3Impl.java:617-768,774-963` builds local DTOs, potentially including all transactions. The block and sender caches have size limits listed below. |
| `eth_getLogs` and log filters | `org/ethereum/rpc/LogFilter.java:104-108,230-309,317-334,343-351` scans blocks and receipts with configurable range and result checks. Missing complete, confirmed bloom ranges can be written to `co/rsk/logfilter/BlocksBloomStore.java:104-107`. That index is keyed by range. Query results have the lifetimes described above. |
| `eth_call`, `eth_estimateGas`, account, code and storage reads including `rsk_getStorageBytesAt` | `Web3Impl.java:412-575,1193-1210`, `eth/EthModule.java:151-207,228-258` and `co/rsk/core/ReversibleTransactionExecutor.java:65,128` use request-scoped overrides and tracking repositories. `co/rsk/rpc/ExecutionBlockRetriever.java:60,119-164,194-207` caches one pending result, invalidates it on chain or pending events and removes its listener on stop. |
| `txpool_status`, `txpool_content`, `txpool_inspect`, `eth_pendingTransactions` | `txpool/TxPoolModuleImpl.java:62-84,145-165` and `Web3Impl.java:902-906` group or render current transactions for the caller. Pool membership and cleanup are handled by `co/rsk/core/bc/TransactionPoolImpl.java:367-439`. |
| `rsk_*` headers, raw receipts, receipt nodes, shutdown and flush | `rsk/RskModuleImpl.java:61-161` delegates lifecycle operations or returns locally encoded values and receipt proof nodes. The explicit flush path is covered above. |
| `debug_*` queue, quota and transaction or block tracing | `debug/DebugModuleImpl.java:50-113` reads the queue size or account quota, or delegates to a tracer. `co/rsk/net/handler/quota/TxQuotaChecker.java:46-54,173` has a 400,000-entry cap. `debug/trace/RskTracer.java:76,114` and `debug/trace/call/CallTracer.java:89,158` create trace processors for the current execution. |
| `trace_transaction`, `trace_block`, `trace_filter`, `trace_get` | `trace/TraceModuleImpl.java:88-141,186,247` builds local trace trees or lists. Replay and serialization can allocate heavily. No shared result history was found in these methods. |
| `mnr_getWork` and the three Bitcoin block submission methods | `mnr/MnrModuleImpl.java:55-105` reads work or parses a submission. The bitcoinj context slot is replaced per thread. `co/rsk/mine/MinerServerImpl.java:88,189-198,518` limits work by hash to 20 entries. |
| `sco_peerList`, `sco_reputationSummary`, banned addresses, ban, unban and clear | `Web3Impl.java:1257-1346` renders scoring data or deliberately changes policy state. Reading scores does not register a new peer. Address history is discussed below. |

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
- `co/rsk/net/SyncProcessor.java:50,123-132,410-414,524-525` removes responses,
  clears pending messages on sync teardown and caps the map at 100,000.
  `co/rsk/net/sync/PeersInformation.java:54,81,233` limits failure records to ten
  and prunes expired statuses. `co/rsk/net/BlockNodeInformation.java:42-47`
  limits the number of block keys. `co/rsk/net/BlockSyncService.java:141-149`
  releases old stored blocks.
- **Live work can accumulate.** `co/rsk/net/NodeMessageHandler.java:55,132,296,344`
  limits the recent-message cache to 5,000 by default, but its work queue and
  `co/rsk/net/AsyncNodeBlockProcessor.java:54,166,217` use unbounded queues.
  Consumers remove work. A growing backlog while producers outpace consumers
  needs queue-depth measurements before attributing it to retained completed work.
- **Address reputation has no automatic size limit.**
  `co/rsk/scoring/PeerScoringManager.java:83-92,116-122,270-277,296-305` bounds
  node IDs but keeps address scores until explicit removal. Peer events add keys.
  This is observable reputation and punishment state. Eviction would change policy
  and RPC results, so this audit leaves it intact.
  `co/rsk/scoring/PeerScoringReporterService.java:34-52` schedules one captured
  list and shuts down its executor. The list can become stale but does not multiply
  on each report.

### Repositories, caches and native reads

- `co/rsk/db/StateRootHandler.java:41-52` translates a header to a root.
  `co/rsk/db/RepositoryLocator.java:52-85,94-104` builds a trie view and
  `org/ethereum/db/MutableRepository.java:354-355` creates tracking layers.
  These are Java views. No RocksDB snapshot handle is acquired.
  `co/rsk/core/SnapshotManager.java:53-59,85-92` separately records block heights
  for explicit EVM snapshots until reset or revert.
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
  `ReceivedTxSignatureCache.java:27` set limits of 900 and 6,000 respectively.
  These are entry limits, so the bytes retained can vary.
- `org/ethereum/datasource/DataSourceWithCache.java:62-63,139-143,247-249,308-316`
  limits the committed cache, flushes oversized pending changes and clears
  successfully written entries. `co/rsk/RskContext.java:1309-1341` disposes
  the trie store and closes state roots, receipts, blocks, blooms and wallet.
- `org/ethereum/datasource/RocksDbDataSource.java:159,242-257` uses plain
  `db.get(key)` and scopes the `keys()` iterator with try-with-resources.
  The separate `RocksDbKeyIterator.java:30-36` transfers close responsibility
  to the caller. `co/rsk/cli/tools/DbMigrate.java:193` uses it in a resource scope.
  No application-created `ReadOptions` or RocksDB `Snapshot` was found in the
  audited reads. The original batch itself was already scoped.

## Verification and remaining evidence

The regression checks observe Netty reference counts, JNI handle ownership,
filter expiry at an injected time, history contents, store lookups after eviction
and event-loop shutdown requests. They avoid GC timing and RSS thresholds.
The original handler chain passed the ordinary HTTP request test while the
isolated handoffs and discarded response failed. The original store tests with
the new ownership assertions also exposed handles remaining open.

The affected Java 17 suites ran in three Gradle invocations with 1,351 passes,
33 skips and no failures across 121 suites. Running `RskContextTest` before
`Web3ImplTest.eth_sign_testSignatureGenerationToBeAlways32BytesLength` in the
same JVM produced a signing failure, also reproduced on the unmodified revision.
The context and RPC tests both passed in separate JVMs. The verification included
assembly, Checkstyle for main and test sources, Spotless and `git diff --check`.

To attribute an operator's memory graph, compare method counts, subscription
churn, installed filter counts, block imports and flushes over the same interval.
Separate the live heap after GC from Netty direct allocator usage and process RSS.
A heap dominator path through `FilterManager.installedFilters` distinguishes
filter history from temporary JSON trees. RocksDB JNI allocations require native
evidence. A high RSS value alone cannot distinguish in-use resources from memory
held for reuse by allocators.
