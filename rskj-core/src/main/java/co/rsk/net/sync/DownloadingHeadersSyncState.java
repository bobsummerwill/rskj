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

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import org.ethereum.core.BlockHeader;
import org.ethereum.core.BlockIdentifier;

import org.ethereum.crypto.HashUtil;

import org.ethereum.util.ByteUtil;
import org.ethereum.validator.DependentBlockHeaderRule;

import com.google.common.annotations.VisibleForTesting;

import co.rsk.core.bc.ConsensusValidationMainchainView;
import co.rsk.crypto.Keccak256;
import co.rsk.net.Peer;
import co.rsk.scoring.EventType;
import co.rsk.validators.BlockHeaderValidationRule;

public class DownloadingHeadersSyncState extends BaseSelectedPeerSyncState {

    private static final int MAX_IN_FLIGHT_HEADER_CHUNKS_PER_PEER = 8;
    private static final int MAX_TOTAL_IN_FLIGHT_HEADER_CHUNKS = 20;

    private final Map<Peer, List<BlockIdentifier>> skeletons;
    private final List<Deque<BlockHeader>> pendingHeaders;
    private final ChunksDownloadHelper chunksDownloadHelper;
    private final DependentBlockHeaderRule blockParentValidationRule;
    private final BlockHeaderValidationRule blockHeaderValidationRule;
    private Map<Keccak256, BlockHeader> pendingHeadersByHash;
    private final List<ChunkDescriptor> plannedChunks;
    private final Map<Keccak256, Integer> inFlightChunkIndexByHash;
    private final Map<Keccak256, Peer> inFlightPeerByHash;
    private final Map<Peer, Integer> inFlightCountByPeer;
    private final Set<Peer> excludedPeers;
    private final List<Deque<BlockHeader>> completedChunks;
    private final Deque<Integer> pendingChunkIndices;
    private int completedChunkCount;
    private int peerRoundRobinCursor;

    public DownloadingHeadersSyncState(
            SyncConfiguration syncConfiguration,
            SyncEventsHandler syncEventsHandler,
            ConsensusValidationMainchainView mainchainView,
            DependentBlockHeaderRule blockParentValidationRule,
            BlockHeaderValidationRule blockHeaderValidationRule,
            Peer peer,
            Map<Peer, List<BlockIdentifier>> skeletons,
            long connectionPoint) {
        super(syncEventsHandler, syncConfiguration, peer);
        this.blockParentValidationRule = blockParentValidationRule;
        this.blockHeaderValidationRule = blockHeaderValidationRule;
        this.pendingHeaders = new ArrayList<>();
        this.skeletons = skeletons;
        this.chunksDownloadHelper = new ChunksDownloadHelper(
                syncConfiguration,
                skeletons.get(selectedPeer),
                connectionPoint);
        this.pendingHeadersByHash = new ConcurrentHashMap<>();
        this.plannedChunks = new ArrayList<>();
        this.inFlightChunkIndexByHash = new java.util.HashMap<>();
        this.inFlightPeerByHash = new java.util.HashMap<>();
        this.inFlightCountByPeer = new java.util.HashMap<>();
        this.excludedPeers = new java.util.HashSet<>();
        this.completedChunks = new ArrayList<>();
        this.pendingChunkIndices = new ArrayDeque<>();
        this.completedChunkCount = 0;
        this.peerRoundRobinCursor = 0;
        mainchainView.setPendingHeaders(pendingHeadersByHash);
    }

    @Override
    public void newBlockHeaders(Peer peer, List<BlockHeader> chunk) {
        boolean pipelined = !plannedChunks.isEmpty();
        ChunkDescriptor currentChunk;
        int chunkIndex = -1;
        Peer respondingPeer = peer != null ? peer : selectedPeer;

        if (pipelined) {
            if (chunk.isEmpty()) {
                if (respondingPeer.equals(selectedPeer)) {
                    syncEventsHandler.onErrorSyncing(selectedPeer, EventType.INVALID_MESSAGE,
                            "Unexpected empty header chunk received on {}", this.getClass());
                } else {
                    excludeAndRequeuePeer(respondingPeer);
                }
                return;
            }
            Keccak256 tipHash = chunk.get(0).getHash();
            Integer idx = inFlightChunkIndexByHash.remove(tipHash);
            if (idx == null) {
                syncEventsHandler.onErrorSyncing(respondingPeer, EventType.INVALID_MESSAGE,
                        "Unexpected chunk header hash received on {}: hash: {}",
                        this.getClass(), HashUtil.toPrintableHash(tipHash.getBytes()));
                return;
            }
            Peer assignedPeer = inFlightPeerByHash.remove(tipHash);
            if (assignedPeer != null) {
                decrementInFlight(assignedPeer);
            }
            chunkIndex = idx;
            currentChunk = plannedChunks.get(chunkIndex);
        } else {
            Optional<ChunkDescriptor> currentChunkOpt = chunksDownloadHelper.getCurrentChunk();
            if (!currentChunkOpt.isPresent()) {
                syncEventsHandler.onSyncIssue(selectedPeer, "Current chunk not present on {}", this.getClass());
                return;
            }
            currentChunk = currentChunkOpt.get();
        }

        boolean unexpectedChunkSize = chunk.size() != currentChunk.getCount();
        if (unexpectedChunkSize) {
            if (pipelined && !respondingPeer.equals(selectedPeer)) {
                excludeAndRequeueChunk(respondingPeer, chunkIndex);
                return;
            }
            syncEventsHandler.onErrorSyncing(selectedPeer, EventType.INVALID_MESSAGE,
                    "Unexpected chunk size received on {}: hash: {}",
                    this.getClass(), HashUtil.toPrintableHash(currentChunk.getHash()));
            return;
        }

        boolean unexpectedHeader = !ByteUtil.fastEquals(chunk.get(0).getHash().getBytes(), currentChunk.getHash());
        if (unexpectedHeader) {
            if (pipelined && !respondingPeer.equals(selectedPeer)) {
                excludeAndRequeueChunk(respondingPeer, chunkIndex);
                return;
            }
            syncEventsHandler.onErrorSyncing(selectedPeer, EventType.INVALID_MESSAGE,
                    "Unexpected chunk header hash received on {}: hash: {}",
                    this.getClass(), HashUtil.toPrintableHash(currentChunk.getHash()));

            return;
        }

        Deque<BlockHeader> headers = new ArrayDeque<>();
        // the headers come ordered by block number desc
        // we start adding the first parent header
        BlockHeader headerToAdd = chunk.get(chunk.size() - 1);
        headers.add(headerToAdd);
        pendingHeadersByHash.put(headerToAdd.getHash(), headerToAdd);

        for (int k = 1; k < chunk.size(); ++k) {
            BlockHeader parentHeader = chunk.get(chunk.size() - k);
            BlockHeader header = chunk.get(chunk.size() - k - 1);

            if (!blockHeaderIsValid(header, parentHeader)) {
                if (pipelined && !respondingPeer.equals(selectedPeer)) {
                    excludeAndRequeueChunk(respondingPeer, chunkIndex);
                    return;
                }
                syncEventsHandler.onErrorSyncing(selectedPeer, EventType.INVALID_HEADER,
                        "Invalid header received on {}, no: {}, hash: {}",
                        this.getClass(), header.getNumber(), header.getPrintableHash());
                return;
            }

            headers.add(header);
            pendingHeadersByHash.put(header.getHash(), header);
        }

        if (pipelined) {
            completedChunks.set(chunkIndex, headers);
            completedChunkCount++;
            if (completedChunkCount == plannedChunks.size()) {
                pendingHeaders.addAll(completedChunks);
                syncEventsHandler.startDownloadingBodies(pendingHeaders, skeletons, selectedPeer);
                return;
            }
            resetTimeElapsed();
            tryFillHeaderPipeline();
            return;
        }

        pendingHeaders.add(headers);

        if (!chunksDownloadHelper.hasNextChunk()) {
            // Finished verifying headers
            syncEventsHandler.startDownloadingBodies(pendingHeaders, skeletons, selectedPeer);
            return;
        }

        resetTimeElapsed();
        trySendRequest();
    }

    @Override
    public void onEnter() {
        int idx = 0;
        while (chunksDownloadHelper.hasNextChunk()) {
            plannedChunks.add(chunksDownloadHelper.getNextChunk());
            completedChunks.add(null);
            pendingChunkIndices.add(idx++);
        }
        tryFillHeaderPipeline();
    }

    @VisibleForTesting
    public List<BlockIdentifier> getSkeleton() {
        return chunksDownloadHelper.getSkeleton();
    }

    private void tryFillHeaderPipeline() {
        int attempts = pendingChunkIndices.size();
        while (attempts-- > 0
                && !pendingChunkIndices.isEmpty()
                && inFlightChunkIndexByHash.size() < MAX_TOTAL_IN_FLIGHT_HEADER_CHUNKS) {
            int idx = pendingChunkIndices.poll();
            ChunkDescriptor chunk = plannedChunks.get(idx);
            Peer targetPeer = pickPeerForChunk(idx, chunk.getHash());
            if (targetPeer == null) {
                pendingChunkIndices.addLast(idx);
                break;
            }
            Keccak256 key = new Keccak256(chunk.getHash());
            inFlightChunkIndexByHash.put(key, idx);
            inFlightPeerByHash.put(key, targetPeer);
            inFlightCountByPeer.merge(targetPeer, 1, Integer::sum);
            syncEventsHandler.sendBlockHeadersRequest(targetPeer, chunk);
        }
    }

    private Peer pickPeerForChunk(int chunkIndex, byte[] chunkHash) {
        List<Peer> eligible = new ArrayList<>();
        if (skeletons != null) {
            for (Map.Entry<Peer, List<BlockIdentifier>> entry : skeletons.entrySet()) {
                Peer candidate = entry.getKey();
                List<BlockIdentifier> skel = entry.getValue();
                if (candidate == null || skel == null || excludedPeers.contains(candidate)) {
                    continue;
                }
                if (skel.size() > chunkIndex + 1
                        && ByteUtil.fastEquals(skel.get(chunkIndex + 1).getHash(), chunkHash)
                        && inFlightCountByPeer.getOrDefault(candidate, 0) < MAX_IN_FLIGHT_HEADER_CHUNKS_PER_PEER) {
                    eligible.add(candidate);
                }
            }
        }
        if (eligible.isEmpty()) {
            if (inFlightCountByPeer.getOrDefault(selectedPeer, 0) < MAX_IN_FLIGHT_HEADER_CHUNKS_PER_PEER) {
                return selectedPeer;
            }
            return null;
        }
        Peer chosen = eligible.get(peerRoundRobinCursor % eligible.size());
        peerRoundRobinCursor++;
        return chosen;
    }

    private void decrementInFlight(Peer peer) {
        int remaining = inFlightCountByPeer.getOrDefault(peer, 0) - 1;
        if (remaining <= 0) {
            inFlightCountByPeer.remove(peer);
        } else {
            inFlightCountByPeer.put(peer, remaining);
        }
    }

    private void excludeAndRequeueChunk(Peer badPeer, int chunkIndex) {
        excludedPeers.add(badPeer);
        pendingChunkIndices.addFirst(chunkIndex);
        excludeAndRequeuePeer(badPeer);
    }

    private void excludeAndRequeuePeer(Peer badPeer) {
        excludedPeers.add(badPeer);
        List<Keccak256> toRequeue = new ArrayList<>();
        for (Map.Entry<Keccak256, Peer> e : inFlightPeerByHash.entrySet()) {
            if (badPeer.equals(e.getValue())) {
                toRequeue.add(e.getKey());
            }
        }
        for (Keccak256 key : toRequeue) {
            inFlightPeerByHash.remove(key);
            Integer idx = inFlightChunkIndexByHash.remove(key);
            if (idx != null) {
                pendingChunkIndices.addFirst(idx);
            }
        }
        inFlightCountByPeer.remove(badPeer);
        tryFillHeaderPipeline();
    }

    private void trySendRequest() {
        syncEventsHandler.sendBlockHeadersRequest(selectedPeer, chunksDownloadHelper.getNextChunk());
    }

    private boolean blockHeaderIsValid(BlockHeader header, BlockHeader parentHeader) {
        if (!parentHeader.getHash().equals(header.getParentHash())) {
            return false;
        }

        if (header.getNumber() != parentHeader.getNumber() + 1) {
            return false;
        }

        if (!blockHeaderValidationRule.isValid(header)) {
            return false;
        }

        return blockParentValidationRule.validate(header, parentHeader);
    }
}
