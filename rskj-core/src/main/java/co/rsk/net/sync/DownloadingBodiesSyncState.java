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

import co.rsk.net.BlockProcessResult;
import co.rsk.net.BlockSyncService;
import co.rsk.net.NodeID;
import co.rsk.net.Peer;
import co.rsk.net.Status;
import co.rsk.net.messages.BodyResponseMessage;
import co.rsk.scoring.EventType;
import co.rsk.validators.SyncBlockValidatorRule;
import org.ethereum.core.Block;
import org.ethereum.core.BlockFactory;
import org.ethereum.core.BlockHeader;
import org.ethereum.core.BlockIdentifier;
import org.ethereum.core.Blockchain;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.PriorityQueue;
import java.util.Queue;
import java.util.Set;

public class DownloadingBodiesSyncState extends BaseSyncState {

    private static final Logger logger = LoggerFactory.getLogger("syncprocessor");

    private final PeersInformation peersInformation;
    private final Blockchain blockchain;
    private final BlockFactory blockFactory;
    private final SyncBlockValidatorRule blockValidationRule;
    private final BlockSyncService blockSyncService;
    private final int maxInFlightPerPeer;
    private final long connectionPoint;
    private final List<ChunkWork> allChunks = new ArrayList<>();
    private final Map<Peer, PeerDownload> downloads = new LinkedHashMap<>();
    // Each node gets one skeleton lookup per phase, across connection changes.
    private final Set<NodeID> queriedPeers = new HashSet<>();
    private final Map<Peer, Duration> pendingSkeletons = new LinkedHashMap<>();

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
        this.blockValidationRule = blockValidationRule;
        this.blockSyncService = blockSyncService;
        this.maxInFlightPerPeer = Math.max(1, syncConfiguration.getMaxRequestedBodies());

        for (Deque<BlockHeader> headers : pendingHeaders) {
            if (!headers.isEmpty()) {
                allChunks.add(new ChunkWork(headers));
            }
        }
        connectionPoint = allChunks.isEmpty() ? 0 : allChunks.get(0).headers.element().getNumber() - 1;
        skeletons.forEach((peer, skeleton) -> {
            queriedPeers.add(peer.getPeerNodeID());
            enrollPeer(peer, skeleton);
        });
    }

    @Override
    public void newBody(BodyResponseMessage message, Peer peer) {
        PeerDownload download = downloads.get(peer);
        PendingBody pending = download == null ? null : download.inFlight.get(message.getId());
        if (pending == null) {
            if (download != null) {
                peersInformation.reportEventToPeerScoring(peer, EventType.UNEXPECTED_MESSAGE,
                        "Unexpected body received on {}", getClass());
            }
            return;
        }

        BlockHeader header = pending.header;
        Block block;
        try {
            header.setExtension(message.getBlockHeaderExtension());
            block = blockFactory.newBlock(header, message.getTransactions(), message.getUncles());
            block.seal();
        } catch (IllegalArgumentException ex) {
            logger.warn("Rejected body from {} for block {}: {}", peer.getPeerNodeID(), header.getNumber(), ex.getMessage());
            rejectBody(peer, EventType.INVALID_MESSAGE, header);
            return;
        }
        if (!blockValidationRule.isValid(block)) {
            rejectBody(peer, EventType.INVALID_MESSAGE, header);
            return;
        }

        BlockProcessResult result = blockSyncService.processBlock(block, peer, true);
        if (result.isInvalidBlock(block)) {
            rejectBody(peer, EventType.INVALID_BLOCK, header);
            return;
        }
        if (result.isInvalidBlock()) {
            // Importing a parent can also validate descendants previously supplied by another peer.
            syncEventsHandler.onSyncIssue(peer, "Stored block failed validation while connecting {}", header.getNumber());
            return;
        }

        download.inFlight.remove(message.getId());
        pending.chunk.remainingBodies--;
        fillPipeline(peer, download);
        if (download.inFlight.isEmpty()) {
            checkForRemainingWork();
        }
    }

    private void rejectBody(Peer peer, EventType event, BlockHeader header) {
        peersInformation.reportEventToPeerScoring(peer, event,
                "Invalid body or block received on {}, no {}, hash {}", getClass(), header.getNumber(), header.getPrintableHash());
        restorePeerWork(peer);
        startDownloading();
    }

    private void restorePeerWork(Peer peer) {
        PeerDownload removed = downloads.remove(peer);
        if (removed == null) {
            return;
        }
        for (PendingBody pending : removed.inFlight.values()) {
            pending.chunk.headers.add(pending.header);
        }
    }

    private void fillPipeline(Peer peer, PeerDownload download) {
        for (ChunkWork chunk : download.chunks) {
            while (!chunk.headers.isEmpty() && download.inFlight.size() < maxInFlightPerPeer) {
                BlockHeader header = chunk.headers.element();
                if (blockchain.getBlockByHash(header.getHash().getBytes()) != null) {
                    chunk.headers.remove();
                    chunk.remainingBodies--;
                    continue;
                }
                if (!syncEventsHandler.tryAcquireForwardRequest(peer)) {
                    return;
                }
                long id = syncEventsHandler.sendBodyRequest(peer, header);
                chunk.headers.remove();
                download.inFlight.put(id, new PendingBody(header, chunk, timeElapsed));
            }
            if (download.inFlight.size() == maxInFlightPerPeer) {
                return;
            }
        }
    }

    @Override
    public void onEnter() {
        startDownloading();
        queryNewPeers();
    }

    @Override
    public void newPeerStatus() {
        queryNewPeers();
    }

    private void queryNewPeers() {
        OptionalLong firstRemainingTipHeight = allChunks.stream().filter(ChunkWork::hasRemainingBodies)
                .mapToLong(chunk -> chunk.tip.getNumber()).findFirst();
        if (downloads.isEmpty() || firstRemainingTipHeight.isEmpty()) {
            return;
        }
        for (Peer candidate : peersInformation.getBestPeerCandidates()) {
            NodeID id = candidate.getPeerNodeID();
            if (queriedPeers.contains(id)) {
                continue;
            }
            SyncPeerStatus peerStatus = peersInformation.getPeer(candidate);
            Status status = peerStatus != null ? peerStatus.getStatus() : null;
            if (status != null && status.getBestBlockNumber() >= firstRemainingTipHeight.getAsLong()
                    && syncEventsHandler.tryAcquireForwardRequest(candidate)) {
                queriedPeers.add(id);
                pendingSkeletons.put(candidate, timeElapsed);
                syncEventsHandler.sendSkeletonRequest(candidate, connectionPoint);
            }
        }
    }

    @Override
    public void newSkeleton(List<BlockIdentifier> skeleton, Peer peer) {
        if (pendingSkeletons.remove(peer) == null) {
            return;
        }
        if (peersInformation.getBestPeerCandidates().contains(peer)) {
            enrollPeer(peer, skeleton);
        }
        startDownloading();
    }

    private void enrollPeer(Peer peer, List<BlockIdentifier> skeleton) {
        Map<Long, byte[]> advertisedHashes = new HashMap<>();
        for (int i = 1; i < skeleton.size() && i <= syncConfiguration.getMaxSkeletonChunks(); i++) {
            BlockIdentifier link = skeleton.get(i);
            advertisedHashes.put(link.getNumber(), link.getHash());
        }
        for (ChunkWork chunk : allChunks) {
            byte[] advertisedHash = advertisedHashes.get(chunk.tip.getNumber());
            if (chunk.hasRemainingBodies() && Arrays.equals(chunk.tip.getHash().getBytes(), advertisedHash)) {
                downloads.computeIfAbsent(peer, ignored -> new PeerDownload()).chunks.add(chunk);
            }
        }
    }

    private void startDownloading() {
        downloads.forEach(this::fillPipeline);
        checkForRemainingWork();
    }

    private void checkForRemainingWork() {
        for (PeerDownload download : downloads.values()) {
            if (download.chunks.stream().anyMatch(ChunkWork::hasRemainingBodies)) {
                return;
            }
        }
        downloads.clear();
        if (!pendingSkeletons.isEmpty() && allChunks.stream().anyMatch(ChunkWork::hasRemainingBodies)) {
            return;
        }
        pendingSkeletons.clear();
        syncEventsHandler.stopSyncing();
    }

    @Override
    public void tick(Duration duration) {
        timeElapsed = timeElapsed.plus(duration);
        Duration deadline = timeElapsed.minus(syncConfiguration.getTimeoutWaitingRequest());
        pendingSkeletons.values().removeIf(sentAt -> sentAt.compareTo(deadline) <= 0);
        List<Peer> expired = downloads.entrySet().stream()
                .filter(entry -> entry.getValue().hasExpiredRequest(deadline))
                .map(Map.Entry::getKey).toList();
        for (Peer peer : expired) {
            peersInformation.reportEventToPeerScoring(peer, EventType.TIMEOUT_MESSAGE, "Timeout waiting body on {}", getClass());
            restorePeerWork(peer);
        }
        startDownloading();
        queryNewPeers();
    }

    private static class PeerDownload {
        // Peers advertising the same chunk draw from one queue, including retried headers.
        private final List<ChunkWork> chunks = new ArrayList<>();
        private final Map<Long, PendingBody> inFlight = new LinkedHashMap<>();

        private boolean hasExpiredRequest(Duration deadline) {
            return !inFlight.isEmpty() && inFlight.values().iterator().next().sentAt.compareTo(deadline) <= 0;
        }
    }

    private static class ChunkWork {
        private final BlockHeader tip;
        private final Queue<BlockHeader> headers;
        // Includes bodies in flight, which can return to this queue after peer failure.
        private int remainingBodies;

        private ChunkWork(Deque<BlockHeader> headers) {
            this.tip = headers.getLast();
            this.headers = new PriorityQueue<>(headers.size(), Comparator.comparingLong(BlockHeader::getNumber));
            this.headers.addAll(headers);
            this.remainingBodies = headers.size();
        }

        private boolean hasRemainingBodies() {
            return remainingBodies > 0;
        }
    }

    private record PendingBody(BlockHeader header, ChunkWork chunk, Duration sentAt) { }
}
