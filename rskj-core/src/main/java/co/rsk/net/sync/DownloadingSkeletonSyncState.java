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

import co.rsk.net.Peer;
import co.rsk.scoring.EventType;
import org.ethereum.core.BlockIdentifier;

import java.time.Duration;
import java.util.List;
import java.util.Map;

public class DownloadingSkeletonSyncState extends BaseSelectedPeerSyncState {

    private final PeersInformation peersInformation;
    private final List<Peer> candidates;
    private final long connectionPoint;

    public DownloadingSkeletonSyncState(SyncConfiguration syncConfiguration,
                                        SyncEventsHandler syncEventsHandler,
                                        PeersInformation peersInformation,
                                        Peer peer,
                                        long connectionPoint) {
        super(syncEventsHandler, syncConfiguration, peer);
        this.connectionPoint = connectionPoint;
        this.peersInformation = peersInformation;
        this.candidates = peersInformation.getBestPeerCandidates();
    }

    @Override
    public void newSkeleton(List<BlockIdentifier> skeleton, Peer peer) {
        if (skeleton.size() < 2) {
            peersInformation.reportEventToPeerScoring(peer, EventType.INVALID_MESSAGE,
                    "Invalid skeleton received on {}", this.getClass());
            syncEventsHandler.stopSyncing();
            return;
        }

        // Start immediately. Matching replies can join while the headers are in flight.
        syncEventsHandler.startDownloadingHeaders(Map.of(peer, skeleton), connectionPoint, peer);
    }

    @Override
    public void tick(Duration duration) {
        timeElapsed = timeElapsed.plus(duration);
        if (timeElapsed.compareTo(syncConfiguration.getTimeoutWaitingRequest()) >= 0) {
            candidates.forEach(peer -> peersInformation.reportEventToPeerScoring(peer, EventType.TIMEOUT_MESSAGE,
                    "Timeout waiting skeleton on {}", this.getClass()));
            syncEventsHandler.stopSyncing();
        }
    }

    @Override
    public void onEnter() {
        candidates.forEach(peer -> syncEventsHandler.sendSkeletonRequest(peer, connectionPoint));
    }
}
