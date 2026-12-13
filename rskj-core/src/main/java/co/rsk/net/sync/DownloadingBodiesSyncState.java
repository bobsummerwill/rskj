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
package co.rsk.net.sync;

import co.rsk.crypto.Keccak256;
import co.rsk.net.BlockSyncService;
import co.rsk.net.NodeID;
import co.rsk.net.Peer;
import co.rsk.net.messages.BodyResponseMessage;
import co.rsk.scoring.EventType;
import co.rsk.validators.SyncBlockValidatorRule;
import com.google.common.annotations.VisibleForTesting;
import org.ethereum.core.*;
import org.ethereum.util.ByteUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.*;
import java.util.stream.Collectors;

public class DownloadingBodiesSyncState extends BaseSyncState {

    private static final Logger logger = LoggerFactory.getLogger("syncprocessor");

    private final PeersInformation peersInformation;
    private final Blockchain blockchain;
    private final BlockFactory blockFactory;

    // responses on wait
    private final Map<Long, PendingBodyResponse> pendingBodyResponses;

    // in-flight request IDs per peer in dispatch order (oldest first)
    private final Map<Peer, Set<Long>> inFlightByPeer;

    // headers waiting to be completed by bodies divided by chunks
    private final List<Deque<BlockHeader>> pendingHeaders;

    // a skeleton from each suitable peer
    private final Map<Peer, List<BlockIdentifier>> skeletons;

    // segment a peer belongs to
    private final Map<Peer, Integer> segmentByNode;

    // chunks divided by segments, ordered by ascending chunk index
    private final List<NavigableSet<Integer>> chunksBySegment;
    private final Map<Integer, Integer> segmentByChunk;

    // chain-order import queue and out-of-order validated bodies awaiting earlier blocks
    private final Deque<OrderedHeader> importQueue;
    private final Set<Keccak256> queuedHashes;
    private final Map<Keccak256, DownloadedBody> readyBodies;

    // peers that can be used to download blocks
    private final List<Peer> suitablePeers;
    // maximum time waiting for a peer to answer
    private final Duration limit;
    // maximum concurrent body requests in flight per peer
    private final int maxInFlightPerPeer;
    private final SyncBlockValidatorRule blockValidationRule;
    private final BlockSyncService blockSyncService;

    public DownloadingBodiesSyncState(SyncConfiguration syncConfiguration,
                                      SyncEventsHandler syncEventsHandler,
                                      PeersInformation peersInformation,
                                      Blockchain blockchain,
                                      BlockFactory blockFactory,
                                      BlockSyncService blockSyncService,
                                      SyncBlockValidatorRule blockValidationRule,
                                      List<Deque<BlockHeader>> pendingHeaders,
                                      Map<Peer, List<BlockIdentifier>> skeletons) {

        super(syncEventsHandler, syncConfiguration);
        this.peersInformation = peersInformation;
        this.blockchain = blockchain;
        this.blockFactory = blockFactory;
        this.limit = syncConfiguration.getTimeoutWaitingRequest();
        this.maxInFlightPerPeer = Math.max(1, syncConfiguration.getMaxRequestedBodies());
        this.blockSyncService = blockSyncService;
        this.blockValidationRule = blockValidationRule;
        this.pendingBodyResponses = new HashMap<>();
        this.inFlightByPeer = new HashMap<>();
        this.pendingHeaders = pendingHeaders;
        this.skeletons = skeletons;
        this.segmentByNode = new HashMap<>();
        this.chunksBySegment = new ArrayList<>();
        this.segmentByChunk = new HashMap<>();
        this.importQueue = new ArrayDeque<>();
        this.queuedHashes = new HashSet<>();
        this.readyBodies = new HashMap<>();

        initializeSegments();
        initializeImportQueue();
        this.suitablePeers = new ArrayList<>(segmentByNode.keySet());
    }

    @Override
    public void newBody(BodyResponseMessage message, Peer peer) {
        NodeID peerId = peer.getPeerNodeID();
        long requestId = message.getId();
        if (!isExpectedBody(requestId, peerId)) {
            handleUnexpectedBody(peer);
            return;
        }

        // we already checked that this message was expected
        PendingBodyResponse pending = pendingBodyResponses.remove(requestId);
        BlockHeader header = pending.header;
        Block block;
        try {
            // setExtension is inside the try on purpose: a mismatched extension
            // (wrong version for this header, or missing where one is required)
            // must land in handleInvalidBody with the peer scored, not escape
            // to the broad catch in NodeMessageHandler.
            header.setExtension(message.getBlockHeaderExtension());
            block = blockFactory.newBlock(header, message.getTransactions(), message.getUncles());
            block.seal();
        } catch (IllegalArgumentException ex) {
            logger.warn("Rejected body from {} for block {}: {}",
                    peer.getPeerNodeID(), header.getNumber(), ex.getMessage());
            handleInvalidBody(peer, requestId, pending);
            return;
        }

        if (!blockValidationRule.isValid(block)) {
            handleInvalidBody(peer, requestId, pending);
            return;
        }

        // The body request succeeded; release this in-flight slot before importing or refilling.
        removeInFlightRequest(peer, requestId);

        // handle block
        // this is a controled place where we ask for blocks, we never should look for missing hashes
        Keccak256 blockHash = header.getHash();
        if (!queuedHashes.contains(blockHash)) {
            if (blockSyncService.processBlock(block, peer, true).isInvalidBlock()) {
                handleUnqueuedInvalidBlock(peer, header);
                return;
            }
        } else {
            readyBodies.put(blockHash, new DownloadedBody(block, peer));
            if (!drainReadyBodies()) {
                return;
            }
        }

        // refill pipelined requests across eligible peers
        startDownloading();
        // check if this was the last block to download
        verifyDownloadIsFinished();
    }

    private boolean drainReadyBodies() {
        while (!importQueue.isEmpty()) {
            OrderedHeader next = importQueue.peekFirst();
            Keccak256 nextHash = next.header().getHash();
            if (isBlockKnown(nextHash)) {
                importQueue.removeFirst();
                queuedHashes.remove(nextHash);
                readyBodies.remove(nextHash);
                continue;
            }

            DownloadedBody downloaded = readyBodies.remove(nextHash);
            if (downloaded == null) {
                return true;
            }

            // Deliver blocks in chain order so INVALID_BLOCK always attributes to the actual sender.
            if (blockSyncService.processBlock(downloaded.block(), downloaded.peer(), true).isInvalidBlock()) {
                return handleInvalidBlock(downloaded.peer(), next);
            }

            importQueue.removeFirst();
            queuedHashes.remove(nextHash);
        }
        return true;
    }

    private void verifyDownloadIsFinished() {
        // all headers have been requested and either no requests remain in flight or all queued blocks are imported
        if ((inFlightByPeer.isEmpty() || importQueue.isEmpty()) &&
                readyBodies.isEmpty() &&
                pendingHeaders.stream().allMatch(Collection::isEmpty)) {
            // Finished syncing
            logger.info("Completed syncing phase");
            syncEventsHandler.stopSyncing();
        }
    }

    private boolean tryRequestNextBody(Peer peer) {
        Optional<OrderedHeader> next = tryFindBlockHeader(peer);
        if (next.isEmpty()) {
            return false;
        }
        tryRequestBody(peer, next.get());
        return true;
    }

    private void removeInFlightRequest(Peer peer, long requestId) {
        Set<Long> inFlight = inFlightByPeer.get(peer);
        if (inFlight != null) {
            inFlight.remove(requestId);
            if (inFlight.isEmpty()) {
                inFlightByPeer.remove(peer);
            }
        }
    }

    private int getInFlightCount(Peer peer) {
        Set<Long> inFlight = inFlightByPeer.get(peer);
        return inFlight == null ? 0 : inFlight.size();
    }

    private boolean handleInvalidBlock(Peer peer, OrderedHeader orderedHeader) {
        BlockHeader header = orderedHeader.header();
        peersInformation.reportEventToPeerScoring(
                peer, EventType.INVALID_BLOCK,
                "Invalid block received on {}, no {}, hash {}",
                this.getClass(), header.getNumber(), header.getPrintableHash());

        clearPeerInfo(peer);
        if (suitablePeers.isEmpty()) {
            syncEventsHandler.stopSyncing();
            return false;
        }

        cancelAndRequeuePeerRequests(peer, -1L, null);
        requeueHeader(orderedHeader.chunkNumber(), orderedHeader.segmentNumber(), header);
        return true;
    }

    private void handleUnqueuedInvalidBlock(Peer peer, BlockHeader header) {
        peersInformation.reportEventToPeerScoring(
                peer, EventType.INVALID_BLOCK,
                "Invalid block received on {}, no {}, hash {}",
                this.getClass(), header.getNumber(), header.getPrintableHash());

        clearPeerInfo(peer);
        if (suitablePeers.isEmpty()) {
            syncEventsHandler.stopSyncing();
            return;
        }
        cancelAndRequeuePeerRequests(peer, -1L, null);
        startDownloading();
    }

    private void handleInvalidBody(Peer peer, long requestId, PendingBodyResponse failedRequest) {
        BlockHeader header = failedRequest.header;
        peersInformation.reportEventToPeerScoring(
                peer, EventType.INVALID_MESSAGE,
                "Invalid body received on {}, no {}, hash {}",
                this.getClass(), header.getNumber(), header.getPrintableHash());

        clearPeerInfo(peer);
        if (suitablePeers.isEmpty()) {
            syncEventsHandler.stopSyncing();
            return;
        }
        cancelAndRequeuePeerRequests(peer, requestId, failedRequest);
        startDownloading();
    }

    private void handleUnexpectedBody(Peer peer) {
        peersInformation.reportEventToPeerScoring(peer, EventType.UNEXPECTED_MESSAGE,
                "Unexpected body received on {}", this.getClass());

        clearPeerInfo(peer);
        if (suitablePeers.isEmpty()) {
            syncEventsHandler.stopSyncing();
            return;
        }
        cancelAndRequeuePeerRequests(peer, -1L, null);
        startDownloading();
    }

    private void cancelAndRequeuePeerRequests(Peer peer, long alreadyRemovedId, PendingBodyResponse alreadyRemovedRequest) {
        Set<Long> inFlight = inFlightByPeer.remove(peer);
        if (inFlight == null || inFlight.isEmpty()) {
            if (alreadyRemovedRequest != null && alreadyRemovedRequest.chunkNumber >= 0) {
                requeueHeader(alreadyRemovedRequest.chunkNumber, alreadyRemovedRequest.segmentNumber, alreadyRemovedRequest.header);
            }
            return;
        }

        List<PendingBodyResponse> toRequeue = new ArrayList<>(inFlight.size());
        boolean includedRemoved = false;
        for (Long messageId : inFlight) {
            PendingBodyResponse pending;
            if (alreadyRemovedRequest != null && messageId == alreadyRemovedId) {
                pending = alreadyRemovedRequest;
                includedRemoved = true;
            } else {
                pending = pendingBodyResponses.remove(messageId);
            }
            if (pending != null && pending.chunkNumber >= 0) {
                toRequeue.add(pending);
            }
        }

        // Requeue in reverse dispatch order so addFirst restores ascending chain order.
        for (int i = toRequeue.size() - 1; i >= 0; i--) {
            PendingBodyResponse pending = toRequeue.get(i);
            requeueHeader(pending.chunkNumber, pending.segmentNumber, pending.header);
        }
        if (!includedRemoved && alreadyRemovedRequest != null && alreadyRemovedRequest.chunkNumber >= 0) {
            requeueHeader(alreadyRemovedRequest.chunkNumber, alreadyRemovedRequest.segmentNumber, alreadyRemovedRequest.header);
        }
    }

    private void requeueHeader(int chunkNumber, int segmentNumber, BlockHeader header) {
        Deque<BlockHeader> headers = pendingHeaders.get(chunkNumber);
        if (headers.isEmpty()) {
            chunksBySegment.get(segmentNumber).add(chunkNumber);
        }
        headers.addFirst(header);
    }

    private void clearPeerInfo(Peer peer) {
        suitablePeers.remove(peer);
    }

    private Optional<OrderedHeader> tryFindBlockHeader(Peer peer) {
        // Share the earliest eligible chunk so peers request adjacent bodies, even on a short final chunk.
        for (int segment = 0; segment <= segmentByNode.get(peer); segment++) {
            NavigableSet<Integer> chunks = chunksBySegment.get(segment);
            while (!chunks.isEmpty()) {
                int chunk = chunks.first();
                Deque<BlockHeader> headers = pendingHeaders.get(chunk);
                BlockHeader header = headers.removeFirst();
                if (headers.isEmpty()) {
                    chunks.remove(chunk);
                }
                if (!isBlockKnown(header.getHash())) {
                    return Optional.of(new OrderedHeader(header, chunk, segment));
                }
            }
        }
        return Optional.empty();
    }

    private boolean isBlockKnown(Keccak256 hash) {
        return blockchain.getBlockByHash(hash.getBytes()) != null;
    }

    @Override
    public void onEnter() {
        startDownloading();
    }

    private void startDownloading() {
        boolean requestedAny;
        do {
            requestedAny = false;
            for (Peer peer : suitablePeers) {
                if (getInFlightCount(peer) < maxInFlightPerPeer && tryRequestNextBody(peer)) {
                    requestedAny = true;
                }
            }
        } while (requestedAny);
    }

    @Override
    public void tick(Duration duration) {
        timeElapsed = timeElapsed.plus(duration);

        List<Peer> timedOutPeers = new ArrayList<>();
        for (Map.Entry<Peer, Set<Long>> entry : inFlightByPeer.entrySet()) {
            Set<Long> requestIds = entry.getValue();
            if (requestIds.isEmpty()) {
                continue;
            }
            PendingBodyResponse oldest = pendingBodyResponses.get(requestIds.iterator().next());
            if (oldest != null && timeElapsed.minus(oldest.sentAt).compareTo(limit) >= 0) {
                timedOutPeers.add(entry.getKey());
            }
        }

        timedOutPeers.forEach(this::handleTimeoutMessage);

        if (suitablePeers.isEmpty()) {
            syncEventsHandler.stopSyncing();
            return;
        }

        startDownloading();

        if (inFlightByPeer.isEmpty()) {
            syncEventsHandler.stopSyncing();
        }
    }

    private void handleTimeoutMessage(Peer peer) {
        peersInformation.reportEventToPeerScoring(peer, EventType.TIMEOUT_MESSAGE,
                "Timeout waiting body on {}", this.getClass());
        clearPeerInfo(peer);
        cancelAndRequeuePeerRequests(peer, -1L, null);
    }

    /**
     * This method finds with the skeletons from each node, the segments we can divide chunks.
     * Each chunk belongs to a single segment, and each node associated to a segment can answer
     * for each block inside the chunks belonging to a segment.
     * Also each node on a superior segment can answer for every block on lower segments.
     * The idea is to find the "min common chunks" between nodes to find when a new segment starts
     */
    private void initializeSegments() {
        NavigableSet<Integer> segmentChunks = new TreeSet<>();
        int segmentNumber = 0;
        int chunkNumber = 0;
        List<Peer> nodes = getAvailableNodesIDSFor(chunkNumber);
        List<Peer> prevNodes = nodes;
        segmentChunks.add(chunkNumber);
        chunkNumber++;

        for (; chunkNumber < pendingHeaders.size(); chunkNumber++) {
            nodes = getAvailableNodesIDSFor(chunkNumber);
            if (prevNodes.size() != nodes.size()) {
                final List<Peer> filteringNodes = nodes;
                List<Peer> insertedNodes = prevNodes.stream()
                        .filter(k -> !filteringNodes.contains(k)).collect(Collectors.toList());
                insertSegment(segmentChunks, insertedNodes, segmentNumber);
                segmentNumber++;
                prevNodes = nodes;
                segmentChunks = new TreeSet<>();
            }
            segmentChunks.add(chunkNumber);
        }

        // last segment should be added always
        insertSegment(segmentChunks, nodes, segmentNumber);
    }

    private List<Peer> getAvailableNodesIDSFor(Integer chunkNumber) {
        return skeletons.entrySet().stream()
                .filter(e -> e.getValue().size() > chunkNumber + 1)
                .filter(e -> ByteUtil.fastEquals(
                    // the hash of the start of next chunk
                    e.getValue().get(chunkNumber + 1).getHash(),
                    // the first header of chunk
                    pendingHeaders.get(chunkNumber).getLast().getHash().getBytes()))
                .map(Map.Entry::getKey)
                .collect(Collectors.toList());
    }

    private void insertSegment(NavigableSet<Integer> segmentChunks, List<Peer> nodes, Integer segmentNumber) {
        chunksBySegment.add(segmentChunks);
        segmentChunks.forEach(chunk -> segmentByChunk.put(chunk, segmentNumber));
        nodes.forEach(peer -> segmentByNode.put(peer, segmentNumber));
    }

    private void initializeImportQueue() {
        for (int chunk = 0; chunk < pendingHeaders.size(); chunk++) {
            int segment = segmentByChunk.get(chunk);
            for (BlockHeader header : pendingHeaders.get(chunk)) {
                importQueue.addLast(new OrderedHeader(header, chunk, segment));
                queuedHashes.add(header.getHash());
            }
        }
    }

    private void tryRequestBody(Peer peer, OrderedHeader orderedHeader) {
        BlockHeader header = orderedHeader.header();
        long messageId = syncEventsHandler.sendBodyRequest(peer, header);
        pendingBodyResponses.put(
                messageId,
                new PendingBodyResponse(
                        peer.getPeerNodeID(),
                        header,
                        orderedHeader.chunkNumber(),
                        orderedHeader.segmentNumber(),
                        timeElapsed));
        inFlightByPeer.computeIfAbsent(peer, ignored -> new LinkedHashSet<>()).add(messageId);
    }

    private boolean isExpectedBody(long requestId, NodeID peerId) {
        PendingBodyResponse expected = pendingBodyResponses.get(requestId);
        return expected != null && expected.nodeID.equals(peerId);
    }

    @VisibleForTesting
    public void expectBodyResponseFor(long requestId, NodeID nodeID, BlockHeader header) {
        pendingBodyResponses.put(requestId, new PendingBodyResponse(nodeID, header));
    }

    private record OrderedHeader(BlockHeader header, int chunkNumber, int segmentNumber) { }

    private record DownloadedBody(Block block, Peer peer) { }

    @VisibleForTesting
    protected static class PendingBodyResponse {
        private final NodeID nodeID;
        private final BlockHeader header;
        private final int chunkNumber;
        private final int segmentNumber;
        private final Duration sentAt;

        PendingBodyResponse(NodeID nodeID, BlockHeader header) {
            this(nodeID, header, -1, -1, Duration.ZERO);
        }

        PendingBodyResponse(NodeID nodeID, BlockHeader header, int chunkNumber, int segmentNumber, Duration sentAt) {
            this.nodeID = nodeID;
            this.header = header;
            this.chunkNumber = chunkNumber;
            this.segmentNumber = segmentNumber;
            this.sentAt = sentAt;
        }
    }
}
