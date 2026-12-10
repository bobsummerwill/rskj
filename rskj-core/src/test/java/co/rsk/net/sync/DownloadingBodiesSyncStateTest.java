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

import co.rsk.core.BlockDifficulty;
import co.rsk.core.Coin;
import co.rsk.crypto.Keccak256;
import co.rsk.net.BlockProcessResult;
import co.rsk.net.BlockSyncService;
import co.rsk.net.NodeID;
import co.rsk.net.Peer;
import co.rsk.net.Status;
import co.rsk.net.messages.BodyResponseMessage;
import co.rsk.scoring.EventType;
import co.rsk.validators.SyncBlockValidatorRule;
import org.ethereum.TestUtils;
import org.ethereum.core.Block;
import org.ethereum.core.BlockFactory;
import org.ethereum.core.BlockHeader;
import org.ethereum.core.BlockHeaderExtensionV2;
import org.ethereum.core.BlockHeaderV1;
import org.ethereum.core.BlockIdentifier;
import org.ethereum.core.Blockchain;
import org.ethereum.crypto.HashUtil;
import org.ethereum.util.RLP;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;

import java.math.BigInteger;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class DownloadingBodiesSyncStateTest {
    private final SyncConfiguration config = new SyncConfiguration(1, 1, 3, 1, 5, 192, 2, 10, 0, false, false, 0);
    private final SyncEventsHandler events = mock(SyncEventsHandler.class);
    private final PeersInformation scoring = mock(PeersInformation.class);
    private final BlockFactory blockFactory = mock(BlockFactory.class);
    private final SyncBlockValidatorRule validation = mock(SyncBlockValidatorRule.class);
    private final Blockchain blockchain = mock(Blockchain.class);
    private final BlockSyncService blockSyncService = mock(BlockSyncService.class);
    private final Block block = mock(Block.class);
    private final BlockProcessResult result = mock(BlockProcessResult.class);
    private final Peer first = mock(Peer.class);
    private final Peer second = mock(Peer.class);
    private final Map<Peer, List<BlockIdentifier>> skeletons = new LinkedHashMap<>();

    @BeforeEach
    void setUp() {
        when(first.getPeerNodeID()).thenReturn(new NodeID(new byte[]{1}));
        when(second.getPeerNodeID()).thenReturn(new NodeID(new byte[]{2}));
        AtomicLong ids = new AtomicLong();
        when(events.tryAcquireForwardRequest(any())).thenReturn(true);
        when(events.sendBodyRequest(any(), any())).thenAnswer(inv -> ids.incrementAndGet());
        when(blockFactory.newBlock(any(), anyList(), anyList())).thenReturn(block);
        when(validation.isValid(block)).thenReturn(true);
        when(blockSyncService.processBlock(eq(block), any(), eq(true))).thenReturn(result);
    }

    @Test
    void peersShareOneChunkAndWaitForTheLastOutstandingResponse() {
        BlockHeader one = header(1);
        BlockHeader two = header(2);
        BlockHeader three = header(3);
        BlockHeader four = header(4);
        BlockHeader five = header(5);
        skeletons.put(first, skeleton(five));
        skeletons.put(second, skeleton(five));
        DownloadingBodiesSyncState state = start(List.of(chunk(one, two, three, four, five)));

        InOrder sent = inOrder(events);
        sent.verify(events).sendBodyRequest(first, one);
        sent.verify(events).sendBodyRequest(first, two);
        sent.verify(events).sendBodyRequest(second, three);
        sent.verify(events).sendBodyRequest(second, four);
        state.newBody(response(4), second);
        sent.verify(events).sendBodyRequest(second, five);
        state.newBody(response(5), second);
        state.newBody(response(3), second);
        state.newBody(response(2), first);
        verify(events, never()).stopSyncing();
        state.newBody(response(1), first);
        verify(events).stopSyncing();
        verify(events, times(5)).sendBodyRequest(any(), any());
    }

    @Test
    void emptyPipelineRetriesAtTheExactRollingWindowBoundary() {
        BlockHeader one = header(1);
        BlockHeader two = header(2);
        skeletons.put(first, skeleton(two));
        AtomicLong nanos = new AtomicLong();
        PeersInformation budget = new PeersInformation(null, config, blockchain, null, new Random(1), nanos::get);
        for (int i = 0; i < 849; i++) {
            assertTrue(budget.tryAcquireRequest(first));
        }
        when(events.tryAcquireForwardRequest(first)).thenAnswer(inv -> budget.tryAcquireRequest(first));
        DownloadingBodiesSyncState state = start(List.of(chunk(one, two)));
        verify(events).sendBodyRequest(first, one);
        state.newBody(response(1), first);

        nanos.set(59_999_999_999L);
        state.tick(Duration.ofNanos(59_999_999_999L));
        verify(events, never()).sendBodyRequest(first, two);
        verify(events, never()).stopSyncing();
        verify(scoring, never()).reportEventToPeerScoring(any(), any(), anyString(), any(Object[].class));

        nanos.incrementAndGet();
        state.tick(Duration.ofNanos(1));
        verify(events).sendBodyRequest(first, two);
        state.newBody(response(2), first);
        verify(events).stopSyncing();
    }

    @Test
    void aLostBodyTimesOutEvenWhenItsPeerReturnsNewerBodies() {
        BlockHeader one = header(1);
        BlockHeader two = header(2);
        BlockHeader three = header(3);
        BlockHeader four = header(4);
        skeletons.put(first, skeleton(four));
        skeletons.put(second, skeleton(four));
        DownloadingBodiesSyncState state = start(List.of(chunk(one, two, three, four)));

        state.tick(Duration.ofSeconds(2));
        state.newBody(response(2), first);
        state.newBody(response(3), second);
        state.newBody(response(4), second);
        state.tick(Duration.ofSeconds(1));

        verify(scoring).reportEventToPeerScoring(eq(first), eq(EventType.TIMEOUT_MESSAGE), anyString(), any());
        verify(events).sendBodyRequest(second, one);
        state.newBody(response(1), first);
        verify(events, never()).stopSyncing();
        state.newBody(response(5), second);
        verify(events).stopSyncing();
        verify(events, times(5)).sendBodyRequest(any(), any());
    }

    @Test
    void rejectingALaterBodyRestoresAllOfItsPeersWorkToTheRightChunks() {
        BlockHeader one = header(1);
        BlockHeader two = header(2);
        BlockHeader three = header(3);
        skeletons.put(first, skeleton(one, three));
        skeletons.put(second, skeleton(one, three));
        DownloadingBodiesSyncState state = start(List.of(chunk(one), chunk(two, three)));
        when(result.isInvalidBlock(block)).thenReturn(true);
        state.newBody(response(2), first);

        InOrder sent = inOrder(events);
        sent.verify(events).sendBodyRequest(second, three);
        sent.verify(events).sendBodyRequest(second, one);
        verify(scoring).reportEventToPeerScoring(eq(first), eq(EventType.INVALID_BLOCK), anyString(), any(), eq(2L), any());
        when(result.isInvalidBlock(block)).thenReturn(false);
        state.newBody(response(3), second);
        sent.verify(events).sendBodyRequest(second, two);
        state.newBody(response(5), second);
        state.newBody(response(4), second);
        verify(events).stopSyncing();
    }

    @Test
    void stopsWhenRemainingPeersCannotServeTheOutstandingChunk() {
        BlockHeader one = header(1);
        BlockHeader two = header(2);
        skeletons.put(first, skeleton(one, two));
        skeletons.put(second, skeleton(one));
        DownloadingBodiesSyncState state = start(List.of(chunk(one), chunk(two)));
        state.newBody(response(1), first);
        state.tick(Duration.ofSeconds(3));
        verify(events, never()).sendBodyRequest(second, two);
        verify(events).stopSyncing();
    }

    @Test
    void skipsAlreadyImportedBodiesWithoutReservingQuota() {
        BlockHeader one = header(1);
        when(blockchain.getBlockByHash(one.getHash().getBytes())).thenReturn(block);
        skeletons.put(first, skeleton(one));
        start(List.of(chunk(one)));
        verify(events, never()).tryAcquireForwardRequest(any());
        verify(events, never()).sendBodyRequest(any(), any());
        verify(events).stopSyncing();
    }

    @Test
    void mismatchedBodyExtensionScoresOnlyTheSendingPeer() {
        BlockHeaderV1 header = createHeaderV1();
        skeletons.put(first, skeleton(header));
        DownloadingBodiesSyncState state = start(List.of(chunk(header)));
        BlockHeaderExtensionV2 extension = new BlockHeaderExtensionV2(new byte[256], new short[]{1}, new byte[]{1});
        state.newBody(new BodyResponseMessage(1, List.of(), List.of(), extension), first);
        verify(scoring).reportEventToPeerScoring(eq(first), eq(EventType.INVALID_MESSAGE), anyString(),
                any(), eq(1L), eq(header.getPrintableHash()));
        verify(events).stopSyncing();
        verifyNoInteractions(blockSyncService);
    }

    @Test
    void invalidStoredDescendantDoesNotPenalizeThePeerThatSuppliedItsParent() {
        BlockHeader one = header(1);
        skeletons.put(first, skeleton(one));
        DownloadingBodiesSyncState state = start(List.of(chunk(one)));
        when(result.isInvalidBlock()).thenReturn(true);
        state.newBody(response(1), first);
        verify(events).onSyncIssue(eq(first), anyString(), eq(1L));
        verify(scoring, never()).reportEventToPeerScoring(any(), any(), anyString(), any(Object[].class));
    }

    @Test
    void wrongPeerAndUnsolicitedResponsesLeaveTheExpectedBodyPending() {
        BlockHeader one = header(1);
        skeletons.put(first, skeleton(one));
        skeletons.put(second, skeleton(one));
        DownloadingBodiesSyncState state = start(List.of(chunk(one)));
        state.newBody(response(1), second);
        state.newBody(response(99), first);
        verifyNoInteractions(blockSyncService);
        verify(scoring).reportEventToPeerScoring(eq(second), eq(EventType.UNEXPECTED_MESSAGE), anyString(), any());
        verify(scoring).reportEventToPeerScoring(eq(first), eq(EventType.UNEXPECTED_MESSAGE), anyString(), any());
        state.newBody(response(1), first);
        verify(events).stopSyncing();
    }

    @Test
    void enrollsNewlyConnectedPeerMidPhaseToShareRemainingBodies() {
        BlockHeader firstHeader = header(193);
        BlockHeader secondHeader = header(194);
        BlockHeader tip = header(195);
        List<BlockIdentifier> matching = List.of(new BlockIdentifier(new byte[32], 192), new BlockIdentifier(tip.getHash().getBytes(), 195));
        skeletons.put(first, matching);
        DownloadingBodiesSyncState state = start(List.of(chunk(firstHeader, secondHeader, tip)));
        verify(events).sendBodyRequest(first, firstHeader);
        verify(events).sendBodyRequest(first, secondHeader);
        verify(events, never()).sendBodyRequest(eq(second), any());

        announce(second, 195);
        when(events.tryAcquireForwardRequest(second)).thenReturn(false, true, true);
        state.newPeerStatus();
        verify(events, never()).sendSkeletonRequest(eq(second), anyLong());
        state.newPeerStatus();
        state.newPeerStatus();
        verify(events).sendSkeletonRequest(second, 192);
        verify(events, never()).sendBodyRequest(eq(second), any());
        state.newSkeleton(matching, second);
        state.newSkeleton(matching, second);
        verify(events).sendBodyRequest(second, tip);

        state.newBody(response(1), first);
        state.newBody(response(2), first);
        state.newBody(response(3), second);
        verify(events).stopSyncing();
    }

    @Test
    void doesNotReenrollPeerExcludedAfterTimeout() {
        BlockHeader one = header(1);
        BlockHeader two = header(2);
        BlockHeader three = header(3);
        BlockHeader four = header(4);
        BlockHeader five = header(5);
        skeletons.put(first, skeleton(five));
        DownloadingBodiesSyncState state = start(List.of(chunk(one, two, three, four, five)));
        announce(second, 10);
        state.newPeerStatus();
        state.newSkeleton(skeleton(five), second);
        state.tick(Duration.ofSeconds(2));
        state.newBody(response(1), first);
        state.newBody(response(2), first);

        state.tick(Duration.ofSeconds(1));
        verify(scoring).reportEventToPeerScoring(eq(second), eq(EventType.TIMEOUT_MESSAGE), anyString(), any());
        state.newPeerStatus();
        Peer reconnected = mock(Peer.class);
        when(reconnected.getPeerNodeID()).thenReturn(new NodeID(new byte[]{2}));
        announce(reconnected, 10);
        state.newPeerStatus();
        verify(events).sendSkeletonRequest(second, 0);
        verify(events, never()).sendSkeletonRequest(eq(reconnected), anyLong());
        verify(events, never()).stopSyncing();
        verify(events).sendBodyRequest(first, three);
        state.newBody(response(5), first);
        verify(events).sendBodyRequest(first, four);
        state.newBody(response(6), first);
        state.newBody(response(7), first);
        verify(events).stopSyncing();
    }

    @Test
    void heightCannotOverrideAKnownForkOrAMissingChunkHash() {
        BlockHeader one = header(1);
        BlockHeader two = header(2);
        BlockHeader three = header(3);
        skeletons.put(first, skeleton(three));
        skeletons.put(second, List.of(new BlockIdentifier(new byte[32], 0), new BlockIdentifier(new byte[32], 3)));
        DownloadingBodiesSyncState state = start(List.of(chunk(one, two, three)));
        announce(second, 10);
        state.newPeerStatus();
        verify(events, never()).sendSkeletonRequest(eq(second), anyLong());
        verify(events, never()).sendBodyRequest(eq(second), any());

        Peer late = mock(Peer.class);
        when(late.getPeerNodeID()).thenReturn(new NodeID(new byte[]{3}));
        announce(late, 10);
        state.newPeerStatus();
        state.newSkeleton(List.of(new BlockIdentifier(new byte[32], 0), new BlockIdentifier(null, 3)), late);
        state.newPeerStatus();
        verify(events).sendSkeletonRequest(late, 0);
        verify(events, never()).sendBodyRequest(eq(late), any());
        verify(events, never()).stopSyncing();
    }

    @Test
    void onlyActivePeersWithSufficientHeightCanJoin() {
        BlockHeader one = header(1);
        BlockHeader two = header(2);
        BlockHeader three = header(3);
        skeletons.put(first, skeleton(three));
        DownloadingBodiesSyncState state = start(List.of(chunk(one, two, three)));
        when(scoring.getBestPeerCandidates()).thenReturn(List.of(second));
        state.newPeerStatus();
        announce(second, 2);
        state.newPeerStatus();
        verify(events, never()).sendSkeletonRequest(eq(second), anyLong());

        announce(second, 3);
        state.newPeerStatus();
        when(scoring.getBestPeerCandidates()).thenReturn(List.of(first));
        state.newSkeleton(skeleton(three), second);
        verify(events).sendSkeletonRequest(second, 0);
        verify(events, never()).sendBodyRequest(eq(second), any());
        verify(events, never()).stopSyncing();
    }

    @Test
    void aLatePeerOnlyDownloadsChunksWithMatchingTips() {
        BlockHeader one = header(1);
        BlockHeader two = header(2);
        BlockHeader three = header(3);
        BlockHeader four = header(4);
        skeletons.put(first, skeleton(three, four));
        DownloadingBodiesSyncState state = start(List.of(chunk(one, two, three), chunk(four)));
        announce(second, 4);
        state.newPeerStatus();
        List<BlockIdentifier> otherFork = skeleton(one, three);
        otherFork.add(new BlockIdentifier(new byte[32], 4));
        state.newSkeleton(otherFork, second);
        state.newBody(response(3), second);

        verify(events).sendBodyRequest(second, three);
        verify(events, never()).sendBodyRequest(second, four);
        verify(events, never()).stopSyncing();
    }

    @Test
    void aPeerJoiningWhileTheQueueDrainsCanRecoverAnInvalidBody() {
        BlockHeader one = header(1);
        skeletons.put(first, skeleton(one));
        DownloadingBodiesSyncState state = start(List.of(chunk(one)));
        announce(second, 1);
        state.newPeerStatus();
        state.newSkeleton(skeleton(one), second);
        verify(events, never()).sendBodyRequest(eq(second), any());

        when(validation.isValid(block)).thenReturn(false, true);
        state.newBody(response(1), first);
        verify(events).sendBodyRequest(second, one);
        announce(first, 10);
        state.newPeerStatus();
        verify(events, never()).sendSkeletonRequest(eq(first), anyLong());
        verify(events, never()).stopSyncing();
        state.newBody(response(2), second);
        verify(events).stopSyncing();
    }

    @Test
    void absentSkeletonCannotHoldACompletedPhaseOpen() {
        BlockHeader one = header(1);
        skeletons.put(first, skeleton(one));
        DownloadingBodiesSyncState state = start(List.of(chunk(one)));
        announce(second, 1);
        state.newPeerStatus();
        state.newBody(response(1), first);
        state.newSkeleton(skeleton(one), second);
        state.newPeerStatus();
        verify(events).sendSkeletonRequest(second, 0);
        verify(events, never()).sendBodyRequest(eq(second), any());
        verify(events).stopSyncing();
    }

    @Test
    void matchingSkeletonCanTakeOverAfterTheLastDownloaderTimesOut() {
        BlockHeader one = header(1);
        skeletons.put(first, skeleton(one));
        DownloadingBodiesSyncState state = start(List.of(chunk(one)));
        state.tick(Duration.ofSeconds(2));
        announce(second, 1);
        state.newPeerStatus();
        state.tick(Duration.ofSeconds(1));
        state.newPeerStatus();
        verify(events, never()).stopSyncing();

        state.newSkeleton(skeleton(one), second);
        verify(events).sendSkeletonRequest(second, 0);
        verify(events).sendBodyRequest(second, one);
        state.newBody(response(2), second);
        verify(events).stopSyncing();
    }

    @Test
    void lastDownloadCanWaitOnlyUntilTheOutstandingSkeletonDeadline() {
        BlockHeader one = header(1);
        skeletons.put(first, skeleton(one));
        DownloadingBodiesSyncState state = start(List.of(chunk(one)));
        state.tick(Duration.ofSeconds(2));
        announce(second, 1);
        state.newPeerStatus();
        state.tick(Duration.ofSeconds(1));
        verify(events, never()).stopSyncing();

        state.tick(Duration.ofSeconds(2));
        state.newSkeleton(skeleton(one), second);
        verify(events, never()).sendBodyRequest(eq(second), any());
        verify(events).stopSyncing();
    }

    @Test
    void queriesAlreadyActiveCandidatesOnEnterAndNewlyPromotedCandidatesOnTick() {
        BlockHeader one = header(1);
        BlockHeader two = header(2);
        BlockHeader three = header(3);
        BlockHeader four = header(4);
        Peer third = mock(Peer.class);
        when(third.getPeerNodeID()).thenReturn(new NodeID(new byte[]{3}));
        skeletons.put(first, skeleton(four));

        // second was already active before entering DownloadingBodiesSyncState.
        announce(second, 4);
        DownloadingBodiesSyncState state = start(List.of(chunk(one, two, three, four)));
        verify(events).sendSkeletonRequest(second, 0);
        state.newSkeleton(skeleton(four), second);
        verify(events).sendBodyRequest(second, three);
        verify(events).sendBodyRequest(second, four);

        // third delivered its status before promotion (or while rate-limited), then became eligible before the next tick.
        SyncPeerStatus thirdStatus = new SyncPeerStatus();
        thirdStatus.setStatus(new Status(4, new byte[32], new byte[32], BlockDifficulty.ONE));
        when(scoring.getPeer(third)).thenReturn(thirdStatus);
        when(scoring.getBestPeerCandidates()).thenReturn(List.of(second));
        state.newPeerStatus();
        verify(events, never()).sendSkeletonRequest(eq(third), anyLong());

        when(scoring.getBestPeerCandidates()).thenReturn(List.of(second, third));
        state.tick(Duration.ofSeconds(1));
        verify(events).sendSkeletonRequest(third, 0);
    }

    private void announce(Peer peer, long height) {
        SyncPeerStatus peerStatus = new SyncPeerStatus();
        peerStatus.setStatus(new Status(height, new byte[32], new byte[32], BlockDifficulty.ONE));
        when(scoring.getBestPeerCandidates()).thenReturn(List.of(peer));
        when(scoring.getPeer(peer)).thenReturn(peerStatus);
    }

    private DownloadingBodiesSyncState start(List<Deque<BlockHeader>> chunks) {
        DownloadingBodiesSyncState state = new DownloadingBodiesSyncState(config, events, scoring,
                blockchain, blockFactory, blockSyncService, validation, chunks, skeletons);
        state.onEnter();
        return state;
    }

    private static Deque<BlockHeader> chunk(BlockHeader... headers) {
        return new ArrayDeque<>(List.of(headers));
    }

    private static List<BlockIdentifier> skeleton(BlockHeader... tips) {
        List<BlockIdentifier> links = new ArrayList<>();
        links.add(new BlockIdentifier(new byte[32], 0));
        for (BlockHeader tip : tips) {
            links.add(new BlockIdentifier(tip.getHash().getBytes(), tip.getNumber()));
        }
        return links;
    }

    private static BodyResponseMessage response(long requestId) {
        return new BodyResponseMessage(requestId, List.of(), List.of(), null);
    }

    private static BlockHeader header(int height) {
        BlockHeader header = mock(BlockHeader.class);
        byte[] hash = new byte[32];
        hash[31] = (byte) height;
        when(header.getHash()).thenReturn(new Keccak256(hash));
        when(header.getNumber()).thenReturn((long) height);
        return header;
    }

    private BlockHeaderV1 createHeaderV1() {
        return new BlockHeaderV1(
                TestUtils.generateHash("parentHash").getBytes(),
                HashUtil.keccak256(RLP.encodeList()),
                TestUtils.generateAddress("coinbase"),
                HashUtil.EMPTY_TRIE_HASH,
                new byte[32],
                HashUtil.EMPTY_TRIE_HASH,
                TestUtils.generateBytes("logsBloom", 256),
                BlockDifficulty.ONE,
                1L,
                BigInteger.valueOf(6800000).toByteArray(),
                3000000L,
                7731067L,
                new byte[0],
                Coin.ZERO,
                new byte[80],
                new byte[0],
                new byte[0],
                new byte[0],
                Coin.valueOf(10L),
                0,
                false,
                false,
                false,
                null,
                new short[0],
                false
        );
    }

}
