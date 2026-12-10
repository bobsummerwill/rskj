/*
 * This file is part of RskJ
 * Copyright (C) 2022 RSK Labs Ltd.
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
import org.ethereum.core.Block;
import org.ethereum.db.BlockStore;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.mockito.Mockito.*;

class FindingConnectionPointSyncStateTest {
    private final SyncEventsHandler events = mock(SyncEventsHandler.class);
    private final BlockStore store = mock(BlockStore.class);
    private final Peer peer = mock(Peer.class);

    @BeforeEach
    void setUp() {
        when(events.tryAcquireForwardRequest(peer)).thenReturn(true);
    }

    @Test
    void commonLocalTipNeedsOnlyOneHashRequest() {
        FindingConnectionPointSyncState state = start(0, 500, 9_000_000);
        verify(events).sendBlockHashRequest(peer, 500);
        state.newConnectionPointData(known(500));
        verify(events).startDownloadingSkeleton(500, peer);
        verify(events, times(1)).sendBlockHashRequest(any(), anyLong());
    }

    @Test
    void forkFallsBackWithinRetainedHeightsAndConfirmsTheCommonBlock() {
        FindingConnectionPointSyncState state = start(10, 18, 100);
        state.newConnectionPointData(new byte[32]);
        verify(events).sendBlockHashRequest(peer, 14);
        byte[] shared = known(14);
        state.newConnectionPointData(shared);
        verify(events).sendBlockHashRequest(peer, 16);
        state.newConnectionPointData(new byte[32]);
        verify(events).sendBlockHashRequest(peer, 15);
        state.newConnectionPointData(new byte[32]);
        verify(events, times(2)).sendBlockHashRequest(peer, 14);
        state.newConnectionPointData(shared);
        verify(events).startDownloadingSkeleton(14, peer);
    }

    @Test
    void reorgRemovingTheFinalCandidateRestartsSync() {
        FindingConnectionPointSyncState state = start(10, 14, 100);
        state.newConnectionPointData(new byte[32]);
        byte[] shared = known(12);
        state.newConnectionPointData(shared);
        state.newConnectionPointData(new byte[32]);
        when(store.getBlockByHash(shared)).thenReturn(null);
        state.newConnectionPointData(shared);
        verify(events).onSyncIssue(eq(peer), anyString(), any());
        verify(events, never()).startDownloadingSkeleton(anyLong(), any());
    }

    @Test
    void unknownPrunedFloorCannotBeUsedAsAConnectionPoint() {
        FindingConnectionPointSyncState state = start(20, 20, 500);
        state.newConnectionPointData(new byte[32]);
        verify(events).sendBlockHashRequest(peer, 20);
        verify(events).onSyncIssue(eq(peer), anyString(), any());
    }

    @Test
    void disjointPrunedRangesNeedNoProbe() {
        start(20, 50, 19);
        verify(events).onSyncIssue(eq(peer), anyString(), any());
        verify(events, never()).sendBlockHashRequest(any(), anyLong());
    }

    @Test
    void genesisOnlyStoreStartsAtGenesisWithoutAHashRequest() {
        start(0, 0, 100);
        verify(events).startDownloadingSkeleton(0, peer);
        verify(events, never()).sendBlockHashRequest(any(), anyLong());
    }

    @Test
    void peerAtGenesisHasNothingToDownload() {
        start(0, 50, 0);
        verify(events).stopSyncing();
        verify(events, never()).sendBlockHashRequest(any(), anyLong());
    }

    @Test
    void peerTipBelowLocalTipBoundsTheProbe() {
        FindingConnectionPointSyncState state = start(0, 50, 20);
        verify(events).sendBlockHashRequest(peer, 20);
        state.newConnectionPointData(known(20));
        verify(events).stopSyncing();
    }

    @Test
    void knownHashAtAnotherHeightCannotEstablishAConnectionPoint() {
        FindingConnectionPointSyncState state = start(0, 50, 100);
        state.newConnectionPointData(known(49));
        verify(events).onErrorSyncing(eq(peer), eq(EventType.INVALID_MESSAGE), anyString(), eq(50L));
        verify(events, never()).startDownloadingSkeleton(anyLong(), any());
    }

    @Test
    void timeoutStartsWhenTheHashRequestIsSent() {
        when(events.tryAcquireForwardRequest(peer)).thenReturn(false, true);
        FindingConnectionPointSyncState state = start(0, 50, 100);
        state.tick(Duration.ofMinutes(1));
        verify(events).sendBlockHashRequest(peer, 50);
        verify(events, never()).onErrorSyncing(any(), any(), anyString(), any());
        state.tick(Duration.ofSeconds(3));
        verify(events).onErrorSyncing(eq(peer), eq(EventType.TIMEOUT_MESSAGE), anyString(), any());
    }

    private FindingConnectionPointSyncState start(long min, long max, long peerTip) {
        when(store.getMinNumber()).thenReturn(min);
        when(store.getMaxNumber()).thenReturn(max);
        FindingConnectionPointSyncState state = new FindingConnectionPointSyncState(
                SyncConfiguration.IMMEDIATE_FOR_TESTING, events, store, peer, peerTip);
        state.onEnter();
        return state;
    }

    private byte[] known(long height) {
        byte[] hash = new byte[32];
        hash[31] = (byte) height;
        Block block = mock(Block.class);
        when(block.getNumber()).thenReturn(height);
        when(store.getBlockByHash(hash)).thenReturn(block);
        return hash;
    }
}
