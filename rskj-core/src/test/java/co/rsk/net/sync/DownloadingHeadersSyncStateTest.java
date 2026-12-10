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

import co.rsk.core.bc.ConsensusValidationMainchainView;
import co.rsk.crypto.Keccak256;
import co.rsk.net.Peer;
import co.rsk.scoring.EventType;
import co.rsk.validators.BlockHeaderValidationRule;
import org.ethereum.core.BlockHeader;
import org.ethereum.core.BlockIdentifier;
import org.ethereum.validator.DependentBlockHeaderRule;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class DownloadingHeadersSyncStateTest {
    private final SyncEventsHandler events = mock(SyncEventsHandler.class);
    private final ConsensusValidationMainchainView mainchain = mock(ConsensusValidationMainchainView.class);
    private final BlockHeaderValidationRule validation = mock(BlockHeaderValidationRule.class);
    private final DependentBlockHeaderRule parentValidation = mock(DependentBlockHeaderRule.class);
    private final Peer selected = mock(Peer.class);
    private final Peer helper = mock(Peer.class);
    private final Map<Peer, List<BlockIdentifier>> skeletons = new LinkedHashMap<>();

    @BeforeEach
    void setUp() {
        AtomicLong ids = new AtomicLong();
        when(events.sendBlockHeadersRequest(any(), any())).thenAnswer(inv -> ids.incrementAndGet());
        when(events.tryAcquireForwardRequest(any())).thenReturn(true);
        when(validation.isValid(any())).thenReturn(true);
        when(parentValidation.validate(any(), any())).thenReturn(true);
    }

    @Test
    void requestsCompleteOnlyOnceForTheirAssignedPeerAndInSkeletonOrder() {
        List<BlockIdentifier> chain = links(0, 1, 2);
        skeletons.put(selected, chain);
        skeletons.put(helper, chain);
        DownloadingHeadersSyncState state = start();
        BlockHeader first = header(1);
        BlockHeader second = header(2);

        verify(events).sendBlockHeadersRequest(selected, descriptor(1, 1));
        verify(events).sendBlockHeadersRequest(helper, descriptor(2, 1));
        state.newBlockHeaders(helper, 1, List.of(first));
        state.newBlockHeaders(helper, 2, List.of(second));
        state.newBlockHeaders(helper, 2, List.of(second));
        state.newPeerStatus();
        verify(events, never()).startDownloadingBodies(any(), any(), any());
        state.newBlockHeaders(selected, 1, List.of(first));

        ArgumentCaptor<List<Deque<BlockHeader>>> bodies = ArgumentCaptor.captor();
        verify(events).startDownloadingBodies(bodies.capture(), eq(skeletons), eq(selected));
        assertEquals(List.of(first, second), bodies.getValue().stream().map(Deque::getFirst).toList());
        verify(events, never()).onErrorSyncing(any(), any(), anyString(), any());
    }

    @Test
    void partialInvalidChunkIsNeverPublishedAndAllHelperRequestsAreReassigned() {
        List<BlockIdentifier> chain = links(0, 1, 4, 5, 6);
        skeletons.put(selected, chain);
        skeletons.put(helper, chain);
        DownloadingHeadersSyncState state = start();
        ArgumentCaptor<Map<Keccak256, BlockHeader>> view = ArgumentCaptor.captor();
        verify(mainchain).setPendingHeaders(view.capture());
        BlockHeader first = header(1);
        state.newBlockHeaders(selected, 1, List.of(first));
        BlockHeader rejected = header(4);
        when(validation.isValid(rejected)).thenReturn(false);
        state.newBlockHeaders(helper, 2, List.of(rejected, header(3), header(2)));

        assertEquals(Map.of(hash(1), first), view.getValue());
        verify(events).onPeerError(eq(helper), eq(EventType.INVALID_HEADER), anyString(), any());
        verify(events).sendBlockHeadersRequest(selected, descriptor(4, 3));
        verify(events).sendBlockHeadersRequest(selected, descriptor(6, 1));
        state.newBlockHeaders(helper, 4, List.of(header(6)));
        state.newBlockHeaders(selected, 3, List.of(header(5)));
        state.newBlockHeaders(selected, 6, List.of(header(6)));
        verify(events, never()).startDownloadingBodies(any(), any(), any());
        state.newBlockHeaders(selected, 5, List.of(header(4), header(3), header(2)));
        verify(events).startDownloadingBodies(anyList(), eq(Map.of(selected, chain)), eq(selected));
    }

    @Test
    void helperTimeoutRequeuesOnlyItsChunksWhileAnActiveSelectedRequestKeepsItsDeadline() {
        List<BlockIdentifier> chain = links(0, 1, 2, 3);
        skeletons.put(selected, chain);
        skeletons.put(helper, chain);
        // Only the first two chunks can leave on entry.
        when(events.tryAcquireForwardRequest(selected)).thenReturn(true, false, true);
        when(events.tryAcquireForwardRequest(helper)).thenReturn(true, false, false);
        DownloadingHeadersSyncState state = start();
        state.tick(Duration.ofSeconds(2));
        state.newBlockHeaders(selected, 1, List.of(header(1)));
        state.tick(Duration.ofSeconds(1));

        verify(events).onPeerError(eq(helper), eq(EventType.TIMEOUT_MESSAGE), anyString(), any());
        verify(events).sendBlockHeadersRequest(selected, descriptor(2, 1));
        verify(events, times(1)).sendBlockHeadersRequest(selected, descriptor(3, 1));
        verify(events, never()).onErrorSyncing(any(), any(), anyString(), any());
        state.newBlockHeaders(selected, 4, List.of(header(2)));
        state.newBlockHeaders(selected, 3, List.of(header(3)));
        verify(events).startDownloadingBodies(any(), eq(Map.of(selected, chain)), eq(selected));
    }

    @Test
    void selectedTimeoutAbortsAndClearsPreviouslyAcceptedHeaders() {
        skeletons.put(selected, links(0, 1, 2));
        DownloadingHeadersSyncState state = start();
        state.tick(Duration.ofSeconds(2));
        state.newBlockHeaders(selected, 2, List.of(header(2)));
        state.tick(Duration.ofSeconds(1));
        verify(events).onErrorSyncing(eq(selected), eq(EventType.TIMEOUT_MESSAGE), anyString(), any());
        ArgumentCaptor<Map<Keccak256, BlockHeader>> view = ArgumentCaptor.captor();
        verify(mainchain).setPendingHeaders(view.capture());
        assertTrue(view.getValue().isEmpty());
        verify(events, never()).startDownloadingBodies(any(), any(), any());
    }

    @Test
    void selectedEmptyResponseFailsTheAssignedRequest() {
        skeletons.put(selected, links(0, 1));
        DownloadingHeadersSyncState state = start();
        state.newBlockHeaders(selected, 1, List.of());
        verify(events).onErrorSyncing(eq(selected), eq(EventType.INVALID_MESSAGE), anyString(), any());
    }

    @Test
    void helperCannotSubstituteAnotherChunkForItsRequest() {
        List<BlockIdentifier> chain = links(0, 1, 2);
        skeletons.put(selected, chain);
        skeletons.put(helper, chain);
        DownloadingHeadersSyncState state = start();
        state.newBlockHeaders(helper, 2, List.of(header(1)));
        verify(events).onPeerError(eq(helper), eq(EventType.INVALID_MESSAGE), anyString(), any());
        verify(events).sendBlockHeadersRequest(selected, descriptor(2, 1));
        state.newBlockHeaders(selected, 3, List.of(header(2)));
        state.newBlockHeaders(selected, 1, List.of(header(1)));
        verify(events).startDownloadingBodies(any(), eq(Map.of(selected, chain)), eq(selected));
    }

    @Test
    void selectedChunkMustConnectToThePreviousSkeletonLink() {
        skeletons.put(selected, links(0, 1, 2));
        DownloadingHeadersSyncState state = start();
        BlockHeader header = header(2);
        when(header.getParentHash()).thenReturn(hash(9));
        state.newBlockHeaders(selected, 2, List.of(header));
        verify(events).onErrorSyncing(eq(selected), eq(EventType.INVALID_HEADER), anyString(), any());
    }

    @Test
    void rateLimitedHeadersAreRetriedWithoutTimingOutAnUnsentRequest() {
        skeletons.put(selected, links(0, 1));
        when(events.tryAcquireForwardRequest(selected)).thenReturn(false, true);
        DownloadingHeadersSyncState state = start();
        verify(events, never()).sendBlockHeadersRequest(any(), any());
        state.tick(Duration.ofMinutes(1));
        verify(events).sendBlockHeadersRequest(selected, descriptor(1, 1));
        state.newBlockHeaders(selected, 1, List.of(header(1)));
        verify(events).startDownloadingBodies(any(), eq(skeletons), eq(selected));
        verify(events, never()).onErrorSyncing(any(), any(), anyString(), any());
    }

    @Test
    void singlePeerPipelineNeverExceedsEightChunks() {
        List<BlockIdentifier> chain = links(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10);
        skeletons.put(selected, chain);
        skeletons.put(helper, List.of(chain.get(0)));
        DownloadingHeadersSyncState state = start(SyncConfiguration.DEFAULT);
        verify(events, times(8)).sendBlockHeadersRequest(eq(selected), any());
        verify(events, never()).sendBlockHeadersRequest(eq(helper), any());
        state.newBlockHeaders(selected, 2, List.of(header(2)));
        verify(events).sendBlockHeadersRequest(selected, descriptor(9, 1));
        verify(events, never()).sendBlockHeadersRequest(selected, descriptor(10, 1));
    }

    @Test
    void multiPeerPipelineLimitsTotalOutstandingChunksToTwenty() {
        List<BlockIdentifier> chain = links(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21);
        Peer third = mock(Peer.class);
        skeletons.put(selected, chain);
        skeletons.put(helper, chain);
        skeletons.put(third, chain);
        DownloadingHeadersSyncState state = start(new SyncConfiguration(3, 1, 3, 1, 21, 192, 20, 10, 0, false, false, 0));
        verify(events, times(7)).sendBlockHeadersRequest(eq(selected), any());
        verify(events, times(7)).sendBlockHeadersRequest(eq(helper), any());
        verify(events, times(6)).sendBlockHeadersRequest(eq(third), any());
        state.newBlockHeaders(helper, 2, List.of(header(2)));
        verify(events).sendBlockHeadersRequest(third, descriptor(21, 1));
    }

    @Test
    void firstHeaderInAChunkMustPassIndependentValidation() {
        skeletons.put(selected, links(0, 1));
        DownloadingHeadersSyncState state = start();
        BlockHeader invalid = header(1);
        when(validation.isValid(invalid)).thenReturn(false);
        state.newBlockHeaders(selected, 1, List.of(invalid));
        verify(events).onErrorSyncing(eq(selected), eq(EventType.INVALID_HEADER), anyString(), any());
        verify(events, never()).startDownloadingBodies(any(), any(), any());
    }

    @Test
    void invalidChunkBoundaryDifficultyAbortsAndClearsPendingHeaders() {
        List<BlockIdentifier> chain = links(0, 1, 2);
        skeletons.put(selected, chain);
        skeletons.put(helper, chain);
        DownloadingHeadersSyncState state = start();
        ArgumentCaptor<Map<Keccak256, BlockHeader>> view = ArgumentCaptor.captor();
        verify(mainchain).setPendingHeaders(view.capture());
        BlockHeader first = header(1);
        BlockHeader second = header(2);
        when(parentValidation.validate(second, first)).thenReturn(false);

        state.newBlockHeaders(helper, 2, List.of(second));
        state.newBlockHeaders(selected, 1, List.of(first));

        verify(events).onErrorSyncing(eq(selected), eq(EventType.INVALID_HEADER), anyString(), any());
        verify(events, never()).startDownloadingBodies(any(), any(), any());
        assertTrue(view.getValue().isEmpty());
    }

    private DownloadingHeadersSyncState start() {
        return start(SyncConfiguration.IMMEDIATE_FOR_TESTING);
    }

    private DownloadingHeadersSyncState start(SyncConfiguration config) {
        DownloadingHeadersSyncState state = new DownloadingHeadersSyncState(config,
                events, mainchain, parentValidation, validation, selected, skeletons, 0);
        state.onEnter();
        return state;
    }

    private static List<BlockIdentifier> links(int... heights) {
        List<BlockIdentifier> result = new ArrayList<>();
        for (int height : heights) {
            result.add(new BlockIdentifier(hash(height).getBytes(), height));
        }
        return result;
    }

    private static ChunkDescriptor descriptor(int tip, int size) {
        return new ChunkDescriptor(hash(tip).getBytes(), size);
    }

    private static BlockHeader header(int height) {
        BlockHeader header = mock(BlockHeader.class);
        when(header.getNumber()).thenReturn((long) height);
        when(header.getHash()).thenReturn(hash(height));
        when(header.getParentHash()).thenReturn(hash(height - 1));
        return header;
    }

    private static Keccak256 hash(int height) {
        byte[] bytes = new byte[32];
        bytes[31] = (byte) height;
        return new Keccak256(bytes);
    }
}
