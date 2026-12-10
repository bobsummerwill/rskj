/*
 * This file is part of RskJ
 * Copyright (C) 2017 RSK Labs Ltd.
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Lesser General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
 * GNU Lesser General Public License for more details.
 *
 * You should have received a copy of the GNU Lesser General Public License
 * along with this program. If not, see <http://www.gnu.org/licenses/>.
 */
package co.rsk.net;

import co.rsk.core.DifficultyCalculator;
import co.rsk.core.bc.BlockChainStatus;
import co.rsk.core.bc.ConsensusValidationMainchainView;
import co.rsk.net.messages.*;
import co.rsk.net.sync.*;
import co.rsk.scoring.EventType;
import co.rsk.validators.BlockHeaderValidationRule;
import co.rsk.validators.SyncBlockValidatorRule;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import org.apache.commons.lang3.ArrayUtils;
import org.ethereum.core.*;
import org.ethereum.crypto.HashUtil;
import org.ethereum.db.BlockStore;
import org.ethereum.listener.EthereumListener;
import org.ethereum.validator.DifficultyRule;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.net.InetAddress;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * This class' methods are executed one at a time because NodeMessageHandler is synchronized.
 */
public class SyncProcessor implements SyncEventsHandler {
    private static final int MAX_PENDING_MESSAGES = 100_000;

    private static final int ROUNDTRIP_TIME_TO_WARN_PERIOD = 10; // seconds
    private static final int ROUNDTRIP_TIME_TO_WARN_LIMIT = 4; // seconds

    private static final Logger logger = LoggerFactory.getLogger("syncprocessor");

    private final SyncConfiguration syncConfiguration;
    private final Blockchain blockchain;
    private final BlockStore blockStore;
    private final ConsensusValidationMainchainView consensusValidationMainchainView;
    private final BlockSyncService blockSyncService;
    private final BlockFactory blockFactory;
    private final BlockHeaderValidationRule blockHeaderValidationRule;
    private final SyncBlockValidatorRule blockValidationRule;
    private final DifficultyRule difficultyRule;
    private final Genesis genesis;
    private final EthereumListener ethereumListener;

    private final PeersInformation peersInformation;
    private final Map<Long, MessageInfo> pendingMessages;
    private final Cache<Long, NodeID> retiredSkeletonRequests;
    private final AtomicBoolean isSyncing = new AtomicBoolean();
    private final SnapshotProcessor snapshotProcessor;
    private final AtomicLong lastRequestId = new AtomicLong();

    private volatile long initialBlockNumber;
    private volatile long highestBlockNumber;

    private volatile long lastDelayWarn = System.currentTimeMillis();

    private SyncState syncState;

    @VisibleForTesting
    public SyncProcessor(Blockchain blockchain,
                         BlockStore blockStore,
                         ConsensusValidationMainchainView consensusValidationMainchainView,
                         BlockSyncService blockSyncService,
                         SyncConfiguration syncConfiguration,
                         BlockFactory blockFactory,
                         BlockHeaderValidationRule blockHeaderValidationRule,
                         SyncBlockValidatorRule syncBlockValidatorRule,
                         DifficultyCalculator difficultyCalculator,
                         PeersInformation peersInformation,
                         Genesis genesis,
                         EthereumListener ethereumListener) {

        this(blockchain, blockStore, consensusValidationMainchainView, blockSyncService, syncConfiguration, blockFactory, blockHeaderValidationRule, syncBlockValidatorRule, difficultyCalculator, peersInformation, genesis, ethereumListener, null);
    }

    public SyncProcessor(Blockchain blockchain,
                         BlockStore blockStore,
                         ConsensusValidationMainchainView consensusValidationMainchainView,
                         BlockSyncService blockSyncService,
                         SyncConfiguration syncConfiguration,
                         BlockFactory blockFactory,
                         BlockHeaderValidationRule blockHeaderValidationRule,
                         SyncBlockValidatorRule syncBlockValidatorRule,
                         DifficultyCalculator difficultyCalculator,
                         PeersInformation peersInformation,
                         Genesis genesis,
                         EthereumListener ethereumListener,
                         SnapshotProcessor snapshotProcessor) {
        this.blockchain = blockchain;
        this.blockStore = blockStore;
        this.consensusValidationMainchainView = consensusValidationMainchainView;
        this.blockSyncService = blockSyncService;
        this.syncConfiguration = syncConfiguration;
        this.blockFactory = blockFactory;
        this.blockHeaderValidationRule = blockHeaderValidationRule;
        this.blockValidationRule = syncBlockValidatorRule;
        this.difficultyRule = new DifficultyRule(difficultyCalculator);
        this.genesis = genesis;
        this.ethereumListener = ethereumListener;
        this.retiredSkeletonRequests = CacheBuilder.newBuilder().maximumSize(MAX_PENDING_MESSAGES)
                .expireAfterWrite(Math.max(0, syncConfiguration.getTimeoutWaitingRequest().getSeconds()), TimeUnit.SECONDS)
                .build();
        this.pendingMessages = Collections.synchronizedMap(new LinkedHashMap<>() {
            @Override
            protected boolean removeEldestEntry(Map.Entry<Long, MessageInfo> eldest) {
                boolean shouldDiscard = size() > MAX_PENDING_MESSAGES;
                if (shouldDiscard) {
                    logger.trace("Pending {}@{} DISCARDED", eldest.getValue(), eldest.getKey());
                }
                return shouldDiscard;
            }
        });

        this.peersInformation = peersInformation;
        this.snapshotProcessor = snapshotProcessor;
        setSyncState(new PeerAndModeDecidingSyncState(syncConfiguration, this, peersInformation, blockStore));
    }

    public void processStatus(Peer sender, Status status) {
        logger.debug("Receiving syncState from node {} block {} {}", sender.getPeerNodeID(), status.getBestBlockNumber(), HashUtil.toPrintableHash(status.getBestBlockHash()));
        peersInformation.registerPeer(sender, status);
        syncState.newPeerStatus();
    }

    public void processSkeletonResponse(Peer peer, SkeletonResponseMessage message) {
        logger.debug("Process skeleton response from node {}", peer.getPeerNodeID());
        peersInformation.getOrRegisterPeer(peer);

        long messageId = message.getId();
        MessageType messageType = message.getMessageType();
        if (takePendingResponse(peer, messageId, messageType)) {
            syncState.newSkeleton(message.getBlockIdentifiers(), peer);
        } else if (!retiredSkeletonRequests.asMap().remove(messageId, peer.getPeerNodeID())) {
            notifyUnexpectedMessageToPeerScoring(peer, "skeleton");
        }
    }

    public void processBlockHashResponse(Peer peer, BlockHashResponseMessage message) {
        NodeID nodeID = peer.getPeerNodeID();
        logger.debug("Process block hash response from node {} hash {}", nodeID, HashUtil.toPrintableHash(message.getHash()));
        peersInformation.getOrRegisterPeer(peer);

        long messageId = message.getId();
        MessageType messageType = message.getMessageType();
        if (takePendingResponse(peer, messageId, messageType)) {
            syncState.newConnectionPointData(message.getHash());
        } else {
            notifyUnexpectedMessageToPeerScoring(peer, "block hash");
        }
    }

    public void processBlockHeadersResponse(Peer peer, BlockHeadersResponseMessage message) {
        logger.debug("Process block headers response from node {}", peer.getPeerNodeID());
        peersInformation.getOrRegisterPeer(peer);

        long messageId = message.getId();
        MessageType messageType = message.getMessageType();
        if (takePendingResponse(peer, messageId, messageType)) {
            syncState.newBlockHeaders(peer, message);
        } else {
            notifyUnexpectedMessageToPeerScoring(peer, "block headers");
        }
    }

    public void processBodyResponse(Peer peer, BodyResponseMessage message) {
        logger.debug("Process body response from node {}", peer.getPeerNodeID());
        peersInformation.getOrRegisterPeer(peer);

        long messageId = message.getId();
        MessageType messageType = message.getMessageType();
        if (takePendingResponse(peer, messageId, messageType)) {
            syncState.newBody(message, peer);
        } else {
            notifyUnexpectedMessageToPeerScoring(peer, "body");
        }
    }

    public void processNewBlockHash(Peer peer, NewBlockHashMessage message) {
        NodeID nodeID = peer.getPeerNodeID();
        logger.debug("Process new block hash from node {} hash {}", nodeID, HashUtil.toPrintableHash(message.getBlockHash()));
        byte[] hash = message.getBlockHash();

        if (syncState instanceof PeerAndModeDecidingSyncState && blockSyncService.getBlockFromStoreOrBlockchain(hash) == null) {
            peersInformation.getOrRegisterPeer(peer);
            sendMessage(peer, new BlockRequestMessage(nextMessageId(), hash));
        }
    }

    public void processBlockResponse(Peer peer, BlockResponseMessage message) {
        NodeID nodeID = peer.getPeerNodeID();
        logger.debug("Process block response from node {} block {} {}", nodeID, message.getBlock().getNumber(), message.getBlock().getPrintableHash());
        peersInformation.getOrRegisterPeer(peer);

        long messageId = message.getId();
        MessageType messageType = message.getMessageType();
        if (takePendingResponse(peer, messageId, messageType)) {
            blockSyncService.processBlock(message.getBlock(), peer, false);
        } else {
            notifyUnexpectedMessageToPeerScoring(peer, "block");
        }
    }

    public void processSnapStatusResponse(Peer peer, SnapStatusResponseMessage responseMessage) {
        peersInformation.getOrRegisterPeer(peer);

        long messageId = responseMessage.getId();
        MessageType messageType = responseMessage.getMessageType();
        if (takePendingResponse(peer, messageId, messageType)) {
            syncState.onSnapStatus(peer, responseMessage);
        } else {
            notifyUnexpectedMessageToPeerScoring(peer, "snap status");
        }
    }

    public void processSnapBlocksResponse(Peer peer, SnapBlocksResponseMessage responseMessage) {
        peersInformation.getOrRegisterPeer(peer);

        long messageId = responseMessage.getId();
        MessageType messageType = responseMessage.getMessageType();
        if (takePendingResponse(peer, messageId, messageType)) {
            syncState.onSnapBlocks(peer, responseMessage);
        } else {
            notifyUnexpectedMessageToPeerScoring(peer, "snap blocks");
        }
    }

    public void processStateChunkResponse(Peer peer, SnapStateChunkResponseMessage responseMessage) {
        peersInformation.getOrRegisterPeer(peer);

        long messageId = responseMessage.getId();
        MessageType messageType = responseMessage.getMessageType();
        if (takePendingResponse(peer, messageId, messageType)) {
            syncState.onSnapStateChunk(peer, responseMessage);
        } else {
            notifyUnexpectedMessageToPeerScoring(peer, "snap state chunk");
        }
    }

    @Override
    public boolean tryAcquireForwardRequest(Peer peer) {
        return peersInformation.tryAcquireRequest(peer);
    }

    @Override
    public void sendSkeletonRequest(Peer peer, long height) {
        logger.debug("Send skeleton request to node {} height {}", peer.getPeerNodeID(), height);
        MessageWithId message = new SkeletonRequestMessage(nextMessageId(), height);
        sendMessage(peer, message);
    }

    @Override
    public void sendBlockHashRequest(Peer peer, long height) {
        logger.debug("Send hash request to node {} height {}", peer.getPeerNodeID(), height);
        BlockHashRequestMessage message = new BlockHashRequestMessage(nextMessageId(), height);
        sendMessage(peer, message);
    }

    @Override
    public long sendBlockHeadersRequest(Peer peer, ChunkDescriptor chunk) {
        logger.debug("Send headers request to node {}", peer.getPeerNodeID());

        BlockHeadersRequestMessage message =
                new BlockHeadersRequestMessage(nextMessageId(), chunk.getHash(), chunk.getCount());
        sendMessage(peer, message);
        return message.getId();
    }

    @Override
    public long sendBodyRequest(Peer peer, @Nonnull BlockHeader header) {
        logger.debug("Send body request block {} hash {} to peer {}", header.getNumber(),
                HashUtil.toPrintableHash(header.getHash().getBytes()), peer.getPeerNodeID());

        BodyRequestMessage message = new BodyRequestMessage(nextMessageId(), header.getHash().getBytes());
        sendMessage(peer, message);
        return message.getId();
    }

    public Set<NodeID> getKnownPeersNodeIDs() {
        return this.peersInformation.knownNodeIds();
    }

    public void onTimePassed(Duration timePassed) {
        this.syncState.tick(timePassed);
    }

    @Override
    public void startBlockForwardSyncing(Peer peer) {
        NodeID nodeID = peer.getPeerNodeID();
        logger.info("Start syncing with node {}", nodeID);
        SyncPeerStatus peerStatus = peersInformation.getPeer(peer);
        Status status = peerStatus == null ? null : peerStatus.getStatus();
        if (status == null) {
            onSyncIssue(peer, "Missing peer status before starting forward sync");
            return;
        }
        byte[] bestBlockHash = status.getBestBlockHash();
        setSyncState(new CheckingBestHeaderSyncState(
                syncConfiguration,
                this,
                blockHeaderValidationRule, peer, bestBlockHash));
    }

    @Override
    public void startSnapSync(Peer peer) {
        logger.info("Start Snap syncing with {}", peer.getPeerNodeID());
        setSyncState(new SnapSyncState(this, snapshotProcessor, syncConfiguration));
    }

    @Override
    public void startDownloadingBodies(
            List<Deque<BlockHeader>> pendingHeaders, Map<Peer, List<BlockIdentifier>> skeletons, Peer peer) {
        BlockHeader first = pendingHeaders.get(0).getFirst();
        Block parent = blockchain.getBlockByHash(first.getParentHash().getBytes());
        if (parent == null || parent.getNumber() != first.getNumber() - 1) {
            onSyncIssue(peer, "Connection point changed before downloading block {}", first.getNumber());
            return;
        }
        long peerBestBlockNumber = pendingHeaders.get(pendingHeaders.size() - 1).getLast().getNumber();

        if (peerBestBlockNumber > blockSyncService.getLastKnownBlockNumber()) {
            blockSyncService.setLastKnownBlockNumber(peerBestBlockNumber);
        }

        setSyncState(new DownloadingBodiesSyncState(syncConfiguration,
                this,
                peersInformation,
                blockchain,
                blockFactory,
                blockSyncService,
                blockValidationRule,
                pendingHeaders,
                skeletons));
    }

    @Override
    public void startDownloadingHeaders(Map<Peer, List<BlockIdentifier>> skeletons, long connectionPoint, Peer peer) {
        retirePendingSkeletonRequests();
        setSyncState(new DownloadingHeadersSyncState(
                syncConfiguration,
                this,
                consensusValidationMainchainView,
                difficultyRule,
                blockHeaderValidationRule,
                peer,
                skeletons,
                connectionPoint));
    }

    @Override
    public void startDownloadingSkeleton(long connectionPoint, Peer peer) {
        setSyncState(new DownloadingSkeletonSyncState(
                syncConfiguration,
                this,
                peersInformation,
                peer,
                connectionPoint));
    }

    @Override
    public void startFindingConnectionPoint(Peer peer) {
        NodeID peerId = peer.getPeerNodeID();
        logger.debug("Find connection point with node {}", peerId);
        SyncPeerStatus peerStatus = peersInformation.getPeer(peer);
        Status status = peerStatus == null ? null : peerStatus.getStatus();
        if (status == null) {
            onSyncIssue(peer, "Missing peer status before finding connection point");
            return;
        }
        long bestBlockNumber = status.getBestBlockNumber();
        setSyncState(new FindingConnectionPointSyncState(
                syncConfiguration, this, blockStore, peer, bestBlockNumber));
    }

    @Override
    public void backwardSyncing(Peer peer) {
        NodeID peerId = peer.getPeerNodeID();
        logger.debug("Starting backwards synchronization with node {}", peerId);
        setSyncState(new DownloadingBackwardsHeadersSyncState(
                syncConfiguration,
                this,
                blockStore,
                peer
        ));
    }

    @Override
    public void backwardDownloadBodies(Block child, List<BlockHeader> toRequest, Peer peer) {
        logger.debug("Starting backwards body download with node {}", peer.getPeerNodeID());
        setSyncState(new DownloadingBackwardsBodiesSyncState(
                syncConfiguration,
                this,
                peersInformation,
                genesis,
                blockFactory,
                blockStore,
                child,
                toRequest,
                peer
        ));
    }

    @Override
    public void stopSyncing() {
        int pendingMessagesCount = pendingMessages.size();
        retirePendingSkeletonRequests();
        pendingMessages.clear();
        logger.trace("Pending {} CLEAR", pendingMessagesCount);
        consensusValidationMainchainView.setPendingHeaders(Collections.emptyMap());
        // always that a syncing process ends unexpectedly the best block number is reset
        blockSyncService.setLastKnownBlockNumber(blockchain.getBestBlock().getNumber());
        peersInformation.clearOldFailedPeers();

        // The wait for the expected peers was served before the round that just ended.
        setSyncState(new PeerAndModeDecidingSyncState(syncConfiguration,
                this,
                peersInformation,
                blockStore,
                syncConfiguration.getTimeoutWaitingPeers()));
    }

    public long getInitialBlockNumber() {
        return initialBlockNumber;
    }

    public long getHighestBlockNumber() {
        return highestBlockNumber;
    }

    public boolean isSyncing() {
        return isSyncing.get();
    }

    @Override
    public void onLongSyncUpdate(boolean isSyncing, @Nullable Long peerBestBlockNumber) {
        boolean wasSyncing = this.isSyncing.getAndSet(isSyncing);
        boolean startedSyncing = !wasSyncing && isSyncing;
        boolean finishedSyncing = wasSyncing && !isSyncing;
        if (startedSyncing) {
            initialBlockNumber = blockchain.getBestBlock().getNumber();
            highestBlockNumber = Optional.ofNullable(peerBestBlockNumber).orElse(initialBlockNumber);
            ethereumListener.onLongSyncStarted();
        } else if (finishedSyncing) {
            ethereumListener.onLongSyncDone();
        }
    }

    @Override
    public void onPeerError(Peer peer, EventType eventType, String message, Object... arguments) {
        peersInformation.processSyncingError(peer, eventType, message, arguments);
    }

    @Override
    public void onErrorSyncing(Peer peer, EventType eventType, String message, Object... arguments) {
        onPeerError(peer, eventType, message, arguments);
        stopSyncing();
    }

    @Override
    public void onSyncIssue(Peer peer, String message, Object... messageArgs) {
        logSyncIssue(peer, message, messageArgs);
        stopSyncing();
    }

    private void sendMessage(Peer peer, MessageWithId message) {
        MessageType messageType = message.getResponseMessageType();
        long messageId = message.getId();
        pendingMessages.put(messageId, new MessageInfo(messageType, peer));
        logger.trace("Pending {}@{} ADDED for {}", messageType, messageId, peer.getPeerNodeID());
        peer.sendMessage(message);
    }

    private void setSyncState(SyncState syncState) {
        this.syncState = syncState;
        this.syncState.onEnter();
    }

    // A helper can answer after the skeleton grace window or after the last body was imported.
    private void retirePendingSkeletonRequests() {
        pendingMessages.entrySet().removeIf(entry -> {
            MessageInfo request = entry.getValue();
            if (request.type != MessageType.SKELETON_RESPONSE_MESSAGE || request.peer == null) {
                return false;
            }
            retiredSkeletonRequests.put(entry.getKey(), request.peer.getPeerNodeID());
            return true;
        });
    }

    private void notifyUnexpectedMessageToPeerScoring(Peer peer, String messageType) {
        String message = "Unexpected " + messageType + " response received on {}";
        peersInformation.reportEventToPeerScoring(peer, EventType.UNEXPECTED_MESSAGE,
                message, this.getClass());
    }

    @VisibleForTesting
    int getPeersCount() {
        return this.peersInformation.count();
    }

    @VisibleForTesting
    int getNoAdvancedPeers() {
        BlockChainStatus chainStatus = this.blockchain.getStatus();

        if (chainStatus == null) {
            return this.peersInformation.count();
        }

        return this.peersInformation.countIf(s -> chainStatus.hasLowerTotalDifficultyThan(s.getStatus()));
    }

    public long nextMessageId() {
        return lastRequestId.incrementAndGet();
    }

    @Override
    public void registerPendingMessage(@Nonnull MessageWithId message) {
        pendingMessages.put(message.getId(), new MessageInfo(message.getResponseMessageType(), null));
    }

    @VisibleForTesting
    public void registerExpectedMessage(MessageWithId message) {
        pendingMessages.put(message.getId(), new MessageInfo(message.getMessageType(), null));
    }

    @VisibleForTesting
    public SyncState getSyncState() {
        return this.syncState;
    }

    @VisibleForTesting
    public Map<Long, MessageInfo> getExpectedResponses() {
        return pendingMessages;
    }

    private boolean takePendingResponse(Peer peer, long messageId, MessageType messageType) {
        MessageInfo expected = pendingMessages.get(messageId);
        if (expected == null || expected.type != messageType || (expected.peer != null && !expected.peer.equals(peer))
                || !pendingMessages.remove(messageId, expected)) {
            return false;
        }
        long taskWaitTimeInSeconds = expected.getLifeTimeInSeconds();
        logger.trace("Pending {}@{} REMOVED after [{}]s", messageType, messageId, taskWaitTimeInSeconds);
        logDelays(messageId, messageType, taskWaitTimeInSeconds);
        return true;
    }

    private void logDelays(long messageId, MessageType messageType, long taskWaitTimeInSeconds) {
        if (taskWaitTimeInSeconds < ROUNDTRIP_TIME_TO_WARN_LIMIT) {
            return;
        }

        long now = System.currentTimeMillis();
        Duration timeDelayWarn = Duration.ofMillis(now - lastDelayWarn);
        if (timeDelayWarn.getSeconds() > ROUNDTRIP_TIME_TO_WARN_PERIOD) {
            logger.warn("{}-{} round-trip took too much (either slow peer response or task waited too much on the queue): [{}]s", messageType, messageId, taskWaitTimeInSeconds);
            lastDelayWarn = now;
        }
    }

    private void logSyncIssue(Peer peer, String message, Object[] messageArgs) {
        String completeMessage = "Node [{}] " + message;
        String nodeInfo = peer.getPeerNodeID() + " - " + Optional.ofNullable(peer.getAddress()).map(InetAddress::getHostAddress).orElse("unknown");
        Object[] completeArguments = ArrayUtils.add(messageArgs, 0, nodeInfo);
        logger.trace(completeMessage, completeArguments);
    }

    private static class MessageInfo {
        private final MessageType type;
        private final long creationTime;
        private final Peer peer;

        MessageInfo(MessageType type, @Nullable Peer peer) {
            this.peer = peer;
            this.type = type;
            this.creationTime = System.currentTimeMillis();
        }

        public long getLifeTimeInSeconds() {
            return (System.currentTimeMillis() - creationTime) / 1000;
        }
    }
}
