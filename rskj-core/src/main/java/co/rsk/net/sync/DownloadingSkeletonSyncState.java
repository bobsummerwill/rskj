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
import co.rsk.net.Peer;
import co.rsk.scoring.EventType;
import org.ethereum.core.BlockIdentifier;

import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class DownloadingSkeletonSyncState extends BaseSelectedPeerSyncState {

    // Give helpers a short opportunity to join once the selected chain is available.
    private static final Duration SKELETON_GRACE_WINDOW = Duration.ofSeconds(2);

    private final PeersInformation peersInformation;
    private final long connectionPoint;
    private final Set<Peer> candidates = new LinkedHashSet<>();
    private final Set<Peer> pending = new LinkedHashSet<>();
    private final Map<Peer, List<BlockIdentifier>> skeletons = new HashMap<>();
    private Duration timeSinceSelectedAnswered = Duration.ZERO;
    private boolean requestsSent;

    public DownloadingSkeletonSyncState(SyncConfiguration syncConfiguration,
                                        SyncEventsHandler syncEventsHandler,
                                        PeersInformation peersInformation,
                                        Peer peer,
                                        long connectionPoint) {
        super(syncEventsHandler, syncConfiguration, peer);
        this.connectionPoint = connectionPoint;
        this.peersInformation = peersInformation;
        candidates.add(selectedPeer);
        candidates.addAll(peersInformation.getBestPeerCandidates());
    }

    @Override
    public void onEnter() {
        if (!syncEventsHandler.tryAcquireForwardRequest(selectedPeer)) {
            return;
        }
        requestsSent = true;
        for (Peer peer : candidates) {
            if (selectedPeer.equals(peer) || syncEventsHandler.tryAcquireForwardRequest(peer)) {
                pending.add(peer);
            }
        }
        for (Peer peer : List.copyOf(pending)) {
            if (pending.contains(peer)) {
                syncEventsHandler.sendSkeletonRequest(peer, connectionPoint);
            }
        }
    }

    @Override
    public void newSkeleton(List<BlockIdentifier> skeleton, Peer peer) {
        if (!pending.remove(peer)) {
            return;
        }
        if (!isValidSkeleton(skeleton)) {
            if (selectedPeer.equals(peer)) {
                pending.clear();
                syncEventsHandler.onErrorSyncing(peer, EventType.INVALID_MESSAGE, "Invalid skeleton received on {}", getClass());
                return;
            }
            peersInformation.reportEventToPeerScoring(peer, EventType.INVALID_MESSAGE, "Invalid skeleton received on {}", getClass());
        } else if (skeleton.size() > 1 && skeleton.get(1).getNumber() > connectionPoint) {
            skeletons.put(peer, skeleton);
        } else if (selectedPeer.equals(peer)) {
            pending.clear();
            syncEventsHandler.onSyncIssue(peer, "Selected chain ends at connection point {}", connectionPoint);
            return;
        }
        if (pending.isEmpty()) {
            startHeaders();
        }
    }

    private boolean isValidSkeleton(List<BlockIdentifier> skeleton) {
        if (skeleton.isEmpty()) {
            return false;
        }
        long previousHeight = skeleton.get(0).getNumber();
        if (previousHeight < 0 || previousHeight > connectionPoint || (skeleton.size() == 1 && previousHeight != connectionPoint)) {
            return false;
        }
        Set<Keccak256> hashes = new HashSet<>();
        for (int i = 0; i < skeleton.size() && i <= syncConfiguration.getMaxSkeletonChunks(); i++) {
            BlockIdentifier link = skeleton.get(i);
            byte[] hash = link.getHash();
            if (hash == null || hash.length != Keccak256.HASH_LEN || !hashes.add(new Keccak256(hash))) {
                return false;
            }
            if (i > 0) {
                long height = link.getNumber();
                if (height <= previousHeight || height < connectionPoint || height - previousHeight > syncConfiguration.getChunkSize()
                        || (height == connectionPoint && skeleton.size() > 2)) {
                    return false;
                }
                previousHeight = height;
            }
        }
        return true;
    }

    @Override
    public void tick(Duration duration) {
        if (!requestsSent) {
            onEnter();
            return;
        }
        if (pending.isEmpty()) {
            return;
        }
        timeElapsed = timeElapsed.plus(duration);
        if (skeletons.containsKey(selectedPeer)) {
            timeSinceSelectedAnswered = timeSinceSelectedAnswered.plus(duration);
            if (timeSinceSelectedAnswered.compareTo(SKELETON_GRACE_WINDOW) >= 0) {
                startHeaders();
                return;
            }
        }
        if (timeElapsed.compareTo(syncConfiguration.getTimeoutWaitingRequest()) >= 0) {
            boolean selectedTimedOut = pending.remove(selectedPeer);
            pending.forEach(peer -> peersInformation.reportEventToPeerScoring(peer, EventType.TIMEOUT_MESSAGE,
                    "Timeout waiting skeleton on {}", getClass()));
            if (selectedTimedOut) {
                pending.clear();
                onMessageTimeOut();
            } else {
                startHeaders();
            }
        }
    }

    private void startHeaders() {
        pending.clear();
        Map<Peer, List<BlockIdentifier>> ordered = new LinkedHashMap<>();
        for (Peer peer : candidates) {
            if (skeletons.containsKey(peer)) {
                ordered.put(peer, skeletons.get(peer));
            }
        }
        syncEventsHandler.startDownloadingHeaders(ordered, connectionPoint, selectedPeer);
    }
}
