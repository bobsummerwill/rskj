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

import co.rsk.core.bc.ConsensusValidationMainchainView;
import co.rsk.crypto.Keccak256;
import co.rsk.net.Peer;
import co.rsk.scoring.EventType;
import co.rsk.validators.BlockHeaderValidationRule;
import org.ethereum.core.BlockHeader;
import org.ethereum.core.BlockIdentifier;
import org.ethereum.util.ByteUtil;
import org.ethereum.validator.DependentBlockHeaderRule;

import javax.annotation.Nullable;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;

public class DownloadingHeadersSyncState extends BaseSelectedPeerSyncState {

    // Share the pipeline across peers while bounding the number of full header chunks in transit.
    private static final int MAX_IN_FLIGHT_HEADER_CHUNKS_PER_PEER = 8;
    private static final int MAX_TOTAL_IN_FLIGHT_HEADER_CHUNKS = 20;

    private final Map<Peer, List<BlockIdentifier>> skeletons;
    private final List<Peer> peers;
    private final long connectionPoint;
    private final DependentBlockHeaderRule blockParentValidationRule;
    private final BlockHeaderValidationRule blockHeaderValidationRule;
    private final Map<Keccak256, BlockHeader> pendingHeadersByHash = new ConcurrentHashMap<>();
    private final List<ChunkDescriptor> chunks = new ArrayList<>();
    private final List<Deque<BlockHeader>> completedChunks = new ArrayList<>();
    private final Set<Integer> pendingChunks = new TreeSet<>();
    private final Map<Long, HeaderRequest> inFlight = new LinkedHashMap<>();
    private int nextPeer;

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
        this.skeletons = new LinkedHashMap<>(skeletons);
        this.peers = new ArrayList<>(skeletons.keySet());
        this.connectionPoint = connectionPoint;
        mainchainView.setPendingHeaders(pendingHeadersByHash);
    }

    @Override
    public void onEnter() {
        ChunksDownloadHelper plan = new ChunksDownloadHelper(syncConfiguration, skeletons.get(selectedPeer), connectionPoint);
        while (plan.hasNextChunk()) {
            pendingChunks.add(chunks.size());
            chunks.add(plan.getNextChunk());
            completedChunks.add(null);
        }
        if (pendingChunks.isEmpty()) {
            syncEventsHandler.onSyncIssue(selectedPeer, "No header chunks after connection point {}", connectionPoint);
            return;
        }
        fillPipeline();
    }

    @Override
    public void newBlockHeaders(Peer peer, long requestId, List<BlockHeader> headers) {
        HeaderRequest request = inFlight.get(requestId);
        if (request == null || !request.peer.equals(peer)) {
            // A late reply to a reassigned request cannot complete its replacement.
            return;
        }

        int index = request.chunkIndex;
        ChunkDescriptor chunk = chunks.get(index);
        BlockIdentifier previous = skeletons.get(selectedPeer).get(index);
        BlockIdentifier tip = skeletons.get(selectedPeer).get(index + 1);
        if (headers.size() != chunk.getCount()
                || headers.get(0).getNumber() != tip.getNumber()
                || !ByteUtil.fastEquals(headers.get(0).getHash().getBytes(), chunk.getHash())) {
            rejectResponse(peer, EventType.INVALID_MESSAGE);
            return;
        }

        BlockHeader first = headers.get(headers.size() - 1);
        if (!blockHeaderValidationRule.isValid(first) || (previous.getNumber() >= connectionPoint
                && !ByteUtil.fastEquals(first.getParentHash().getBytes(), previous.getHash()))) {
            rejectResponse(peer, EventType.INVALID_HEADER);
            return;
        }
        Deque<BlockHeader> ascending = new ArrayDeque<>();
        ascending.add(first);
        for (int i = headers.size() - 2; i >= 0; i--) {
            BlockHeader header = headers.get(i);
            if (!blockHeaderIsValid(header, ascending.getLast())) {
                rejectResponse(peer, EventType.INVALID_HEADER);
                return;
            }
            ascending.addLast(header);
        }

        inFlight.remove(requestId);
        completedChunks.set(index, ascending);
        ascending.forEach(header -> pendingHeadersByHash.put(header.getHash(), header));
        if (pendingChunks.isEmpty() && inFlight.isEmpty()) {
            if (!chunkBoundariesAreValid()) {
                pendingHeadersByHash.clear();
                syncEventsHandler.onErrorSyncing(selectedPeer, EventType.INVALID_HEADER,
                        "Invalid chunk boundary header from selected peer on {}", getClass());
                return;
            }
            syncEventsHandler.startDownloadingBodies(completedChunks, skeletons, selectedPeer);
            return;
        }
        fillPipeline();
    }

    private void rejectResponse(Peer peer, EventType event) {
        if (selectedPeer.equals(peer)) {
            pendingHeadersByHash.clear();
            syncEventsHandler.onErrorSyncing(peer, event, "Invalid header chunk from selected peer on {}", getClass());
            return;
        }
        excludePeer(peer, event);
        fillPipeline();
    }

    @Override
    public void tick(Duration duration) {
        timeElapsed = timeElapsed.plus(duration);
        Duration deadline = timeElapsed.minus(syncConfiguration.getTimeoutWaitingRequest());
        List<Peer> expired = inFlight.values().stream()
                .filter(request -> request.sentAt.compareTo(deadline) <= 0)
                .map(HeaderRequest::peer).distinct().toList();
        if (expired.contains(selectedPeer)) {
            pendingHeadersByHash.clear();
            onMessageTimeOut();
            return;
        }
        expired.forEach(peer -> excludePeer(peer, EventType.TIMEOUT_MESSAGE));
        fillPipeline();
    }

    private void excludePeer(Peer peer, EventType event) {
        syncEventsHandler.onPeerError(peer, event, "Reassigning header requests on {}", getClass());
        skeletons.remove(peer);
        peers.remove(peer);
        inFlight.values().removeIf(request -> {
            if (request.peer.equals(peer)) {
                pendingChunks.add(request.chunkIndex);
                return true;
            }
            return false;
        });
    }

    private void fillPipeline() {
        Iterator<Integer> pending = pendingChunks.iterator();
        while (pending.hasNext() && inFlight.size() < MAX_TOTAL_IN_FLIGHT_HEADER_CHUNKS) {
            int index = pending.next();
            Peer peer = reservePeer(index);
            if (peer != null) {
                long requestId = syncEventsHandler.sendBlockHeadersRequest(peer, chunks.get(index));
                inFlight.put(requestId, new HeaderRequest(peer, index, timeElapsed));
                pending.remove();
            }
        }
    }

    @Nullable
    private Peer reservePeer(int index) {
        BlockIdentifier tip = skeletons.get(selectedPeer).get(index + 1);
        for (int i = 0; i < peers.size(); i++) {
            int position = (nextPeer + i) % peers.size();
            Peer peer = peers.get(position);
            List<BlockIdentifier> skeleton = skeletons.get(peer);
            if (skeleton.size() <= index + 1) {
                continue;
            }
            BlockIdentifier candidate = skeleton.get(index + 1);
            if (candidate.getNumber() == tip.getNumber() && ByteUtil.fastEquals(candidate.getHash(), tip.getHash())
                    && inFlight.values().stream().filter(request -> request.peer.equals(peer)).count() < MAX_IN_FLIGHT_HEADER_CHUNKS_PER_PEER
                    && syncEventsHandler.tryAcquireForwardRequest(peer)) {
                nextPeer = (position + 1) % peers.size();
                return peer;
            }
        }
        return null;
    }

    private boolean chunkBoundariesAreValid() {
        for (int i = 1; i < completedChunks.size(); i++) {
            BlockHeader parent = completedChunks.get(i - 1).getLast();
            BlockHeader child = completedChunks.get(i).getFirst();
            if (!parent.getHash().equals(child.getParentHash())
                    || child.getNumber() != parent.getNumber() + 1
                    || !blockParentValidationRule.validate(child, parent)) {
                return false;
            }
        }
        return true;
    }

    private boolean blockHeaderIsValid(BlockHeader header, BlockHeader parent) {
        return parent.getHash().equals(header.getParentHash())
                && header.getNumber() == parent.getNumber() + 1
                && blockHeaderValidationRule.isValid(header)
                && blockParentValidationRule.validate(header, parent);
    }

    private record HeaderRequest(Peer peer, int chunkIndex, Duration sentAt) { }
}
