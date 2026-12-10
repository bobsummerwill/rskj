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
import org.ethereum.core.BlockIdentifier;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.mockito.Mockito.*;

class DownloadingSkeletonSyncStateTest {
    private final SyncEventsHandler events = mock(SyncEventsHandler.class);
    private final PeersInformation peers = mock(PeersInformation.class);
    private final Peer selected = mock(Peer.class);
    private final Peer helper = mock(Peer.class);
    private final Peer other = mock(Peer.class);
    private final List<BlockIdentifier> skeleton = List.of(link(0), link(192));

    @BeforeEach
    void setUp() {
        when(events.tryAcquireForwardRequest(any())).thenReturn(true);
    }

    @Test
    void waitsForDistinctRequestedPeersAndKeepsTheSelectedChain() {
        DownloadingSkeletonSyncState state = start(List.of(helper, selected, selected));
        verify(events).sendSkeletonRequest(selected, 0);
        verify(events).sendSkeletonRequest(helper, 0);
        state.newSkeleton(skeleton, other);
        state.newSkeleton(skeleton, helper);
        state.newSkeleton(skeleton, helper);
        verify(events, never()).startDownloadingHeaders(any(), anyLong(), any());
        state.newSkeleton(skeleton, selected);
        verify(events).startDownloadingHeaders(eq(Map.of(selected, skeleton, helper, skeleton)), eq(0L), eq(selected));
    }

    @Test
    void graceExpiresOnceAndLateHelpersCannotAlterTheChosenSkeletons() {
        DownloadingSkeletonSyncState state = start(List.of(helper));
        state.newSkeleton(skeleton, selected);
        state.tick(Duration.ofMillis(1999));
        verify(events, never()).startDownloadingHeaders(any(), anyLong(), any());
        state.tick(Duration.ofMillis(1));
        state.newSkeleton(skeleton, helper);
        state.tick(Duration.ofSeconds(5));
        verify(events).startDownloadingHeaders(Map.of(selected, skeleton), 0, selected);
        verify(events, times(1)).startDownloadingHeaders(any(), anyLong(), any());
    }

    @Test
    void invalidHelperIsNotAlsoScoredAsTimedOut() {
        DownloadingSkeletonSyncState state = start(List.of(selected, helper, other));
        state.newSkeleton(List.of(), helper);
        state.tick(Duration.ofSeconds(3));
        verify(peers).reportEventToPeerScoring(eq(helper), eq(EventType.INVALID_MESSAGE), anyString(), any());
        verify(peers, never()).reportEventToPeerScoring(eq(helper), eq(EventType.TIMEOUT_MESSAGE), anyString(), any());
        verify(events).onErrorSyncing(eq(selected), eq(EventType.TIMEOUT_MESSAGE), anyString(), any());
    }

    @Test
    void selectedPeerMustSupplyAUsableSkeleton() {
        DownloadingSkeletonSyncState state = start(List.of(selected, helper));
        state.newSkeleton(skeleton, helper);
        state.newSkeleton(List.of(link(0), link(192), link(192)), selected);
        verify(events).onErrorSyncing(eq(selected), eq(EventType.INVALID_MESSAGE), anyString(), any());
        verify(events, never()).startDownloadingHeaders(any(), anyLong(), any());
    }

    @Test
    void unsentSkeletonsDoNotTriggerTimeouts() {
        when(events.tryAcquireForwardRequest(selected)).thenReturn(false, true);
        when(events.tryAcquireForwardRequest(helper)).thenReturn(false);
        DownloadingSkeletonSyncState state = start(List.of(helper));
        verify(events, never()).sendSkeletonRequest(any(), anyLong());
        state.tick(Duration.ofMinutes(1));
        verify(events).sendSkeletonRequest(selected, 0);
        verify(events, never()).sendSkeletonRequest(helper, 0);
        state.newSkeleton(skeleton, selected);
        verify(events).startDownloadingHeaders(Map.of(selected, skeleton), 0, selected);
        verify(events, never()).stopSyncing();
    }

    @Test
    void helperEndingAtTheConnectionPointContributesNoChunks() {
        DownloadingSkeletonSyncState state = start(List.of(helper));
        state.newSkeleton(List.of(link(0)), helper);
        state.newSkeleton(skeleton, selected);

        verify(events).startDownloadingHeaders(Map.of(selected, skeleton), 0, selected);
        verify(peers, never()).reportEventToPeerScoring(any(), any(), anyString(), any());
    }

    @Test
    void selectedTipReorganizedBackToTheConnectionPointEndsTheAttemptWithoutAPenalty() {
        DownloadingSkeletonSyncState state = new DownloadingSkeletonSyncState(SyncConfiguration.IMMEDIATE_FOR_TESTING,
                events, peers, selected, 25);
        state.onEnter();
        state.newSkeleton(List.of(link(0), link(25)), selected);

        verify(events).onSyncIssue(eq(selected), anyString(), eq(25L));
        verify(events, never()).onErrorSyncing(any(), any(), anyString(), any());
        verify(events, never()).startDownloadingHeaders(any(), anyLong(), any());
    }

    @Test
    void synchronousSelectedReplyDuringOnEnterStillRequestsHelpersBeforeStartingHeaders() {
        when(peers.getBestPeerCandidates()).thenReturn(List.of(helper));
        DownloadingSkeletonSyncState state = new DownloadingSkeletonSyncState(SyncConfiguration.IMMEDIATE_FOR_TESTING,
                events, peers, selected, 0);
        doAnswer(invocation -> {
            state.newSkeleton(skeleton, selected);
            return null;
        }).when(events).sendSkeletonRequest(selected, 0);

        state.onEnter();

        verify(events).sendSkeletonRequest(selected, 0);
        verify(events).sendSkeletonRequest(helper, 0);
        verify(events, never()).startDownloadingHeaders(any(), anyLong(), any());
        state.newSkeleton(skeleton, helper);
        verify(events).startDownloadingHeaders(eq(Map.of(selected, skeleton, helper, skeleton)), eq(0L), eq(selected));
    }

    @Test
    void synchronousSelectedFailureDuringOnEnterSkipsHelperRequests() {
        when(peers.getBestPeerCandidates()).thenReturn(List.of(helper));
        DownloadingSkeletonSyncState state = new DownloadingSkeletonSyncState(SyncConfiguration.IMMEDIATE_FOR_TESTING,
                events, peers, selected, 0);
        doAnswer(invocation -> {
            state.newSkeleton(List.of(), selected);
            return null;
        }).when(events).sendSkeletonRequest(selected, 0);

        state.onEnter();

        verify(events).sendSkeletonRequest(selected, 0);
        verify(events, never()).sendSkeletonRequest(helper, 0);
        verify(events).onErrorSyncing(eq(selected), eq(EventType.INVALID_MESSAGE), anyString(), any());
    }

    private DownloadingSkeletonSyncState start(List<Peer> candidates) {
        when(peers.getBestPeerCandidates()).thenReturn(candidates);
        DownloadingSkeletonSyncState state = new DownloadingSkeletonSyncState(SyncConfiguration.IMMEDIATE_FOR_TESTING,
                events, peers, selected, 0);
        state.onEnter();
        return state;
    }

    private static BlockIdentifier link(int height) {
        byte[] hash = new byte[32];
        hash[31] = (byte) height;
        return new BlockIdentifier(hash, height);
    }
}
