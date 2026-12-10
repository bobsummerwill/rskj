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
import org.ethereum.util.ByteUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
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
    private final List<ChunkWork> allChunks = new ArrayList<>();
    private final Map<Peer, PeerDownload> downloads = new LinkedHashMap<>();
    private final Set<Peer> excludedPeers = new HashSet<>();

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

        for (int index = 0; index < pendingHeaders.size(); index++) {
            Deque<BlockHeader> headers = pendingHeaders.get(index);
            if (headers.isEmpty()) {
                continue;
            }
            BlockHeader tip = headers.getLast();
            Queue<BlockHeader> chunk = new PriorityQueue<>(headers.size(), Comparator.comparingLong(BlockHeader::getNumber));
            chunk.addAll(headers);
            allChunks.add(new ChunkWork(tip.getNumber(), chunk));
            for (Map.Entry<Peer, List<BlockIdentifier>> entry : skeletons.entrySet()) {
                List<BlockIdentifier> skeleton = entry.getValue();
                if (skeleton.size() > index + 1) {
                    BlockIdentifier link = skeleton.get(index + 1);
                    if (link.getNumber() == tip.getNumber() && ByteUtil.fastEquals(link.getHash(), tip.getHash().getBytes())) {
                        downloads.computeIfAbsent(entry.getKey(), peer -> new PeerDownload()).chunks.add(chunk);
                    }
                }
            }
        }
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
        excludedPeers.add(peer);
        PeerDownload removed = downloads.remove(peer);
        if (removed == null) {
            return;
        }
        for (PendingBody pending : removed.inFlight.values()) {
            pending.chunk.add(pending.header);
        }
    }

    private void fillPipeline(Peer peer, PeerDownload download) {
        for (Queue<BlockHeader> chunk : download.chunks) {
            while (!chunk.isEmpty() && download.inFlight.size() < maxInFlightPerPeer) {
                BlockHeader header = chunk.element();
                if (blockchain.getBlockByHash(header.getHash().getBytes()) != null) {
                    chunk.remove();
                    continue;
                }
                if (!syncEventsHandler.tryAcquireForwardRequest(peer)) {
                    return;
                }
                long id = syncEventsHandler.sendBodyRequest(peer, header);
                chunk.remove();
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
    }

    @Override
    public void newPeerStatus() {
        if (enrollNewPeers()) {
            startDownloading();
        }
    }

    private boolean enrollNewPeers() {
        if (allChunks.isEmpty()) {
            return false;
        }
        List<Peer> candidates = peersInformation.getBestPeerCandidates();
        if (candidates == null || candidates.isEmpty()) {
            return false;
        }
        boolean enrolledAny = false;
        for (Peer candidate : candidates) {
            if (downloads.containsKey(candidate) || excludedPeers.contains(candidate)) {
                continue;
            }
            SyncPeerStatus peerStatus = peersInformation.getPeer(candidate);
            Status status = peerStatus != null ? peerStatus.getStatus() : null;
            if (status == null) {
                continue;
            }
            long peerBestBlockNumber = status.getBestBlockNumber();
            PeerDownload download = null;
            for (ChunkWork chunk : allChunks) {
                if (!chunk.headers().isEmpty() && peerBestBlockNumber >= chunk.tipBlockNumber()) {
                    if (download == null) {
                        download = new PeerDownload();
                    }
                    download.chunks.add(chunk.headers());
                }
            }
            if (download != null) {
                downloads.put(candidate, download);
                enrolledAny = true;
            }
        }
        return enrolledAny;
    }

    private void startDownloading() {
        downloads.forEach(this::fillPipeline);
        checkForRemainingWork();
    }

    private void checkForRemainingWork() {
        for (PeerDownload download : downloads.values()) {
            if (!download.inFlight.isEmpty() || download.chunks.stream().anyMatch(chunk -> !chunk.isEmpty())) {
                return;
            }
        }
        syncEventsHandler.stopSyncing();
    }

    @Override
    public void tick(Duration duration) {
        timeElapsed = timeElapsed.plus(duration);
        Duration deadline = timeElapsed.minus(syncConfiguration.getTimeoutWaitingRequest());
        List<Peer> expired = downloads.entrySet().stream()
                .filter(entry -> entry.getValue().hasExpiredRequest(deadline))
                .map(Map.Entry::getKey).toList();
        for (Peer peer : expired) {
            peersInformation.reportEventToPeerScoring(peer, EventType.TIMEOUT_MESSAGE, "Timeout waiting body on {}", getClass());
            restorePeerWork(peer);
        }
        startDownloading();
    }

    private static class PeerDownload {
        // Peers advertising the same chunk draw from one queue, including retried headers.
        private final List<Queue<BlockHeader>> chunks = new ArrayList<>();
        private final Map<Long, PendingBody> inFlight = new LinkedHashMap<>();

        private boolean hasExpiredRequest(Duration deadline) {
            return !inFlight.isEmpty() && inFlight.values().iterator().next().sentAt.compareTo(deadline) <= 0;
        }
    }

    private record ChunkWork(long tipBlockNumber, Queue<BlockHeader> headers) { }

    private record PendingBody(BlockHeader header, Queue<BlockHeader> chunk, Duration sentAt) { }
}
