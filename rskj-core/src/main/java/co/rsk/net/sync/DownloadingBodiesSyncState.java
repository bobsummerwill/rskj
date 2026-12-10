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

    // messages on wait from a peer (pipelined up to maxInFlightPerPeer)
    private final Map<Peer, Set<Long>> messagesByPeers;
    // segment index owning each chunk
    private final Map<Integer, Integer> segmentByChunk;
    // chunks currently being downloaded
    private final Map<Peer, Integer> chunksBeingDownloaded;
    // segments currently being downloaded (many nodes can be downloading same segment)
    private final Map<Peer, Integer> segmentsBeingDownloaded;

    // headers waiting to be completed by bodies divided by chunks
    private final List<Deque<BlockHeader>> pendingHeaders;

    // a skeleton from each suitable peer
    private final Map<Peer, List<BlockIdentifier>> skeletons;

    // segment a peer belongs to
    private final Map<Peer, Integer> segmentByNode;

    // time elapse registered for each active peer
    private final Map<Peer, Duration> timeElapsedByPeer;

    // chunks divided by segments
    private final List<Deque<Integer>> chunksBySegment;

    // peers that can be used to download blocks
    private final List<Peer> suitablePeers;
    // maximum time waiting for a peer to answer
    private final Duration limit;
    // maximum concurrent in-flight body requests per peer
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
        this.pendingHeaders = pendingHeaders;
        this.skeletons = skeletons;
        this.segmentByNode = new LinkedHashMap<>();
        this.chunksBySegment = new ArrayList<>();
        this.chunksBeingDownloaded = new HashMap<>();
        this.segmentsBeingDownloaded = new HashMap<>();
        this.timeElapsedByPeer = new HashMap<>();
        this.messagesByPeers = new HashMap<>();
        this.segmentByChunk = new HashMap<>();

        initializeSegments();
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
        Set<Long> peerMessages = messagesByPeers.get(peer);
        if (peerMessages != null) {
            peerMessages.remove(requestId);
        }
        timeElapsedByPeer.put(peer, Duration.ZERO);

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
            handleInvalidBody(peer, pending);
            return;
        }

        if (!blockValidationRule.isValid(block)) {
            handleInvalidBody(peer, pending);
            return;
        }

        // handle block
        // this is a controled place where we ask for blocks, we never should look for missing hashes
        if (blockSyncService.processBlock(block, peer, true).isInvalidBlock()){
            handleInvalidBlock(peer, pending);
            return;
        }
        // refill peer pipeline up to maxInFlightPerPeer
        tryFillPeerPipeline(peer);
        // check if this was the last block to download
        verifyDownloadIsFinished();
    }

    private void verifyDownloadIsFinished() {
        // all headers have been requested, no responses are in flight, and no chunk is still in process
        if (pendingBodyResponses.isEmpty() &&
                chunksBeingDownloaded.isEmpty() &&
                pendingHeaders.stream().allMatch(Collection::isEmpty)) {
            // Finished syncing
            logger.info("Completed syncing phase");
            syncEventsHandler.stopSyncing();

        }
    }

    private void tryFillPeerPipeline(Peer peer) {
        Set<Long> inFlight = messagesByPeers.computeIfAbsent(peer, k -> new LinkedHashSet<>());
        while (inFlight.size() < maxInFlightPerPeer && canSendMoreToPeer(peer)) {
            Optional<BlockHeader> nextHeader = pollNextHeader(peer);
            if (!nextHeader.isPresent()) {
                break;
            }
            int chunkNumber = chunksBeingDownloaded.get(peer);
            int segmentNumber = segmentsBeingDownloaded.get(peer);
            tryRequestBody(peer, nextHeader.get(), chunkNumber, segmentNumber);
        }
        if (inFlight.isEmpty()) {
            chunksBeingDownloaded.remove(peer);
            segmentsBeingDownloaded.remove(peer);
            messagesByPeers.remove(peer);
            timeElapsedByPeer.remove(peer);
        }
    }

    private boolean canSendMoreToPeer(Peer peer) {
        return peersInformation == null || peersInformation.canSendRequest(peer);
    }

    private void handleInvalidBlock(Peer peer, PendingBodyResponse failedResponse) {
        BlockHeader header = failedResponse.header;
        peersInformation.reportEventToPeerScoring(
                peer, EventType.INVALID_BLOCK,
                "Invalid block received on {}, no {}, hash {}",
                this.getClass(), header.getNumber(), header.getPrintableHash());

        clearPeerInfo(peer);
        resetPeerWork(peer, failedResponse);
        if (suitablePeers.isEmpty()){
            syncEventsHandler.stopSyncing();
            return;
        }
        startDownloading(getInactivePeers());
    }

    private void handleInvalidBody(Peer peer, PendingBodyResponse failedResponse) {
        BlockHeader header = failedResponse.header;
        peersInformation.reportEventToPeerScoring(
                peer, EventType.INVALID_MESSAGE,
                "Invalid body received on {}, no {}, hash {}",
                this.getClass(), header.getNumber(), header.getPrintableHash());

        clearPeerInfo(peer);
        resetPeerWork(peer, failedResponse);
        if (suitablePeers.isEmpty()){
            syncEventsHandler.stopSyncing();
            return;
        }
        startDownloading(getInactivePeers());
    }

    private void handleUnexpectedBody(Peer peer) {
        peersInformation.reportEventToPeerScoring(peer, EventType.UNEXPECTED_MESSAGE,
                "Unexpected body received on {}", this.getClass());

        clearPeerInfo(peer);
        resetPeerWork(peer, null);
        if (suitablePeers.isEmpty()) {
            syncEventsHandler.stopSyncing();
            return;
        }
        startDownloading(getInactivePeers());
    }

    private void resetPeerWork(Peer peer, PendingBodyResponse failedResponse) {
        Integer currentChunk = chunksBeingDownloaded.remove(peer);
        Integer currentSegment = segmentsBeingDownloaded.remove(peer);
        Set<Long> remainingIds = messagesByPeers.remove(peer);

        List<PendingBodyResponse> toRestore = new ArrayList<>();
        if (failedResponse != null) {
            toRestore.add(failedResponse);
        }
        if (remainingIds != null) {
            for (Long id : remainingIds) {
                PendingBodyResponse pending = pendingBodyResponses.remove(id);
                if (pending != null) {
                    toRestore.add(pending);
                }
            }
        }

        // Restore in reverse order to addFirst so headers preserve ascending block order
        for (int i = toRestore.size() - 1; i >= 0; i--) {
            PendingBodyResponse pending = toRestore.get(i);
            Integer chunk = pending.chunkNumber >= 0 ? Integer.valueOf(pending.chunkNumber) : currentChunk;
            Integer segment = pending.segmentNumber >= 0 ? Integer.valueOf(pending.segmentNumber) : currentSegment;
            if (chunk != null && chunk >= 0 && chunk < pendingHeaders.size()) {
                pendingHeaders.get(chunk).addFirst(pending.header);
                if (segment != null && segment >= 0 && segment < chunksBySegment.size()
                        && !chunksBySegment.get(segment).contains(chunk)) {
                    chunksBySegment.get(segment).push(chunk);
                }
            }
        }

        if (currentChunk != null && currentChunk >= 0 && currentChunk < pendingHeaders.size()
                && !pendingHeaders.get(currentChunk).isEmpty()
                && currentSegment != null && currentSegment >= 0 && currentSegment < chunksBySegment.size()
                && !chunksBySegment.get(currentSegment).contains(currentChunk)) {
            chunksBySegment.get(currentSegment).push(currentChunk);
        }
    }

    private void clearPeerInfo(Peer peer) {
        suitablePeers.remove(peer);
        timeElapsedByPeer.remove(peer);
    }

    private Optional<BlockHeader> pollNextHeader(Peer peer) {
        Integer currentChunk = chunksBeingDownloaded.get(peer);
        if (currentChunk != null) {
            Deque<BlockHeader> headers = pendingHeaders.get(currentChunk);
            BlockHeader header = headers.poll();
            while (header != null) {
                // we double check if the header was not downloaded or obtained by another way
                if (!isKnownBlock(header.getHash())) {
                    return Optional.of(header);
                }
                header = headers.poll();
            }
        }

        return tryFindBlockHeader(peer);
    }

    private boolean isKnownBlock(Keccak256 hash) {
        return blockchain.getBlockByHash(hash.getBytes()) != null;
    }

    private Optional<BlockHeader> tryFindBlockHeader(Peer peer) {
        Integer startSegment = segmentByNode.get(peer);
        if (startSegment == null) {
            return Optional.empty();
        }
        // Prefer lowest segments/chunks first so BlockSyncService connects blocks continuously
        for (int segmentNumber = 0; segmentNumber <= startSegment; segmentNumber++){
            Deque<Integer> chunks = chunksBySegment.get(segmentNumber);
            while (!chunks.isEmpty()) {
                int chunkNumber = chunks.pollLast();
                Deque<BlockHeader> headers = pendingHeaders.get(chunkNumber);
                BlockHeader header = headers.poll();
                while (header != null) {
                    if (!isBlockKnown(header.getHash())) {
                        chunksBeingDownloaded.put(peer, chunkNumber);
                        segmentsBeingDownloaded.put(peer, segmentNumber);
                        return Optional.of(header);
                    }
                    header = headers.poll();
                }
            }
        }
        // Work-stealing: help drain earliest chunks still holding unrequested headers
        for (int chunkNumber = 0; chunkNumber < pendingHeaders.size(); chunkNumber++) {
            Integer seg = segmentByChunk.get(chunkNumber);
            if (seg == null || seg > startSegment) {
                continue;
            }
            Deque<BlockHeader> headers = pendingHeaders.get(chunkNumber);
            BlockHeader header = headers.poll();
            while (header != null) {
                if (!isBlockKnown(header.getHash())) {
                    chunksBeingDownloaded.put(peer, chunkNumber);
                    segmentsBeingDownloaded.put(peer, seg);
                    return Optional.of(header);
                }
                header = headers.poll();
            }
        }
        return Optional.empty();
    }

    private boolean isBlockKnown(Keccak256 hash) {
        return blockchain.getBlockByHash(hash.getBytes()) != null;
    }

    @Override
    public void onEnter() {
        startDownloading(suitablePeers);
    }

    private void startDownloading(List<Peer> peers) {
        peers.forEach(this::tryFillPeerPipeline);
    }

    @Override
    public void tick(Duration duration) {
        // first we update all the nodes that are expected to be working
        List<Peer> updatedNodes = timeElapsedByPeer.keySet().stream()
            .filter(p -> chunksBeingDownloaded.containsKey(p) || hasInFlightMessages(p))
            .collect(Collectors.toList());

        updatedNodes.forEach(k -> timeElapsedByPeer.put(k, timeElapsedByPeer.get(k).plus(duration)));

        // we get the nodes that got beyond timeout limit and remove them
        updatedNodes.stream()
            .filter(k -> timeElapsedByPeer.get(k).compareTo(limit) >= 0)
            .forEach(this::handleTimeoutMessage);

        if (suitablePeers.isEmpty()){
            syncEventsHandler.stopSyncing();
            return;
        }

        startDownloading(getInactivePeers());

        if (pendingBodyResponses.isEmpty() && chunksBeingDownloaded.isEmpty()
                && pendingHeaders.stream().allMatch(Collection::isEmpty)){
            syncEventsHandler.stopSyncing();
        }
    }

    private boolean hasInFlightMessages(Peer peer) {
        Set<Long> inFlight = messagesByPeers.get(peer);
        return inFlight != null && !inFlight.isEmpty();
    }

    private void handleTimeoutMessage(Peer peer) {
        peersInformation.reportEventToPeerScoring(peer, EventType.TIMEOUT_MESSAGE,
                "Timeout waiting body on {}", this.getClass());
        clearPeerInfo(peer);
        resetPeerWork(peer, null);
    }

    private List<Peer> getInactivePeers() {
        return suitablePeers.stream()
                .filter(p -> !chunksBeingDownloaded.containsKey(p) && !hasInFlightMessages(p))
                .collect(Collectors.toList());
    }

    /**
     * This method finds with the skeletons from each node, the segments we can divide chunks.
     * Each chunk belongs to a single segment, and each node associated to a segment can answer
     * for each block inside the chunks belonging to a segment.
     * Also each node on a superior segment can answer for every block on lower segments.
     * The idea is to find the "min common chunks" between nodes to find when a new segment starts
     */
    private void initializeSegments() {
        Deque<Integer> segmentChunks = new ArrayDeque<>();
        int segmentNumber = 0;
        int chunkNumber = 0;
        List<Peer> nodes = getAvailableNodesIDSFor(chunkNumber);
        List<Peer> prevNodes = nodes;
        segmentChunks.push(chunkNumber);
        chunkNumber++;

        for (; chunkNumber < pendingHeaders.size(); chunkNumber++){
            nodes = getAvailableNodesIDSFor(chunkNumber);
            if (prevNodes.size() != nodes.size()){
                final List<Peer> filteringNodes = nodes;
                List<Peer> insertedNodes = prevNodes.stream()
                        .filter(k -> !filteringNodes.contains(k)).collect(Collectors.toList());
                insertSegment(segmentChunks, insertedNodes, segmentNumber);
                segmentNumber++;
                prevNodes = nodes;
                segmentChunks = new ArrayDeque<>();
            }
            segmentChunks.push(chunkNumber);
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

    private void insertSegment(Deque<Integer> segmentChunks, List<Peer> nodes, Integer segmentNumber) {
        chunksBySegment.add(segmentChunks);
        segmentChunks.forEach(chunk -> segmentByChunk.put(chunk, segmentNumber));
        nodes.forEach(peer -> segmentByNode.put(peer, segmentNumber));
    }

    private void tryRequestBody(Peer peer, BlockHeader header, int chunkNumber, int segmentNumber){
        long messageId = syncEventsHandler.sendBodyRequest(peer, header);
        pendingBodyResponses.put(messageId, new PendingBodyResponse(peer.getPeerNodeID(), header, chunkNumber, segmentNumber));
        timeElapsedByPeer.putIfAbsent(peer, Duration.ZERO);
        messagesByPeers.computeIfAbsent(peer, k -> new LinkedHashSet<>()).add(messageId);
        if (peersInformation != null) {
            peersInformation.recordOutboundRequest(peer);
        }
    }

    private boolean isExpectedBody(long requestId, NodeID peerId) {
        PendingBodyResponse expected = pendingBodyResponses.get(requestId);
        return expected != null && expected.nodeID.equals(peerId);
    }

    @VisibleForTesting
    public void expectBodyResponseFor(long requestId, NodeID nodeID, BlockHeader header) {
        List<Long> replacedIds = pendingBodyResponses.entrySet().stream()
                .filter(e -> e.getValue().nodeID.equals(nodeID) && e.getValue().header.equals(header))
                .map(Map.Entry::getKey)
                .collect(Collectors.toList());
        for (Long oldId : replacedIds) {
            pendingBodyResponses.remove(oldId);
            messagesByPeers.values().forEach(ids -> ids.remove(oldId));
        }
        pendingBodyResponses.put(requestId, new PendingBodyResponse(nodeID, header));
    }

    @VisibleForTesting
    protected static class PendingBodyResponse {
        private final NodeID nodeID;
        private final BlockHeader header;
        private final int chunkNumber;
        private final int segmentNumber;

        PendingBodyResponse(NodeID nodeID, BlockHeader header) {
            this(nodeID, header, -1, -1);
        }

        PendingBodyResponse(NodeID nodeID, BlockHeader header, int chunkNumber, int segmentNumber) {
            this.nodeID = nodeID;
            this.header = header;
            this.chunkNumber = chunkNumber;
            this.segmentNumber = segmentNumber;
        }
    }
}
