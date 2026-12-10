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
import org.ethereum.core.Block;
import org.ethereum.db.BlockStore;

public class FindingConnectionPointSyncState extends BaseSelectedPeerSyncState {

    private final BlockStore blockStore;
    private final long minNumber;
    private final long upperBound;
    private final long peerBestBlockNumber;
    private final ConnectionPointFinder finder;
    private long requestedHeight;

    public FindingConnectionPointSyncState(SyncConfiguration syncConfiguration,
                                           SyncEventsHandler syncEventsHandler,
                                           BlockStore blockStore,
                                           Peer selectedPeer,
                                           long peerBestBlockNumber) {
        super(syncEventsHandler, syncConfiguration, selectedPeer);
        this.blockStore = blockStore;
        this.minNumber = blockStore.getMinNumber();
        this.peerBestBlockNumber = peerBestBlockNumber;
        this.upperBound = Math.min(blockStore.getMaxNumber(), peerBestBlockNumber);
        this.finder = new ConnectionPointFinder(minNumber, upperBound);
    }

    @Override
    public void onEnter() {
        if (upperBound < minNumber) {
            noConnectionPoint();
            return;
        }
        probe(upperBound);
    }

    private void probe(long height) {
        // Peers do not serve hash requests for genesis.
        if (height == 0) {
            foundConnectionPoint(0);
            return;
        }
        requestedHeight = height;
        sendWhenAvailable(() -> syncEventsHandler.sendBlockHashRequest(selectedPeer, height));
    }

    @Override
    public void newConnectionPointData(byte[] hash) {
        if (hash == null || hash.length != Keccak256.HASH_LEN) {
            invalidResponse();
            return;
        }
        Block block = blockStore.getBlockByHash(hash);
        if (block != null && block.getNumber() != requestedHeight) {
            invalidResponse();
            return;
        }

        if (requestedHeight == minNumber || finder.getConnectionPoint().isPresent()) {
            if (block == null) {
                noConnectionPoint();
            } else {
                foundConnectionPoint(requestedHeight);
            }
            return;
        }

        if (requestedHeight == upperBound) {
            if (block != null) {
                foundConnectionPoint(requestedHeight);
                return;
            }
        } else if (block == null) {
            finder.updateNotFound();
        } else {
            finder.updateFound();
            if (finder.getConnectionPoint().isPresent()) {
                foundConnectionPoint(requestedHeight);
                return;
            }
        }
        probe(finder.getFindingHeight());
    }

    private void invalidResponse() {
        syncEventsHandler.onErrorSyncing(selectedPeer, EventType.INVALID_MESSAGE, "Invalid hash response for height {}", requestedHeight);
    }

    private void foundConnectionPoint(long height) {
        if (height == peerBestBlockNumber) {
            syncEventsHandler.stopSyncing();
        } else {
            syncEventsHandler.startDownloadingSkeleton(height, selectedPeer);
        }
    }

    private void noConnectionPoint() {
        syncEventsHandler.onSyncIssue(selectedPeer, "Connection point not found on {}", getClass());
    }
}
