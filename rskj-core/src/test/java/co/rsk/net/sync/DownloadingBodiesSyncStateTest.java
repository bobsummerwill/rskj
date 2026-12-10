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
import co.rsk.net.BlockSyncService;
import co.rsk.net.NodeID;
import co.rsk.net.Peer;
import co.rsk.net.messages.BodyResponseMessage;
import co.rsk.scoring.EventType;
import co.rsk.validators.SyncBlockValidatorRule;
import org.ethereum.TestUtils;
import org.ethereum.core.BlockFactory;
import org.ethereum.core.BlockHeader;
import org.ethereum.core.BlockHeaderExtension;
import org.ethereum.core.BlockHeaderExtensionV2;
import org.ethereum.core.BlockHeaderV1;
import org.ethereum.core.Blockchain;
import org.ethereum.crypto.HashUtil;
import org.ethereum.util.RLP;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.*;

import static org.mockito.Mockito.*;

class DownloadingBodiesSyncStateTest {

    // TODO Test missing logic

    private SyncConfiguration syncConfiguration;
    private SyncEventsHandler syncEventsHandler;
    private PeersInformation peersInformation;
    private BlockFactory blockFactory;
    private SyncBlockValidatorRule syncBlockValidatorRule;
    private Blockchain blockchain;
    private BlockSyncService blockSyncService;
    private Peer peer;

    @BeforeEach
    void setUp() throws UnknownHostException {
        syncConfiguration = SyncConfiguration.IMMEDIATE_FOR_TESTING;
        syncEventsHandler = mock(SyncEventsHandler.class);
        peersInformation = mock(PeersInformation.class);
        blockFactory = mock(BlockFactory.class);
        syncBlockValidatorRule = mock(SyncBlockValidatorRule.class);
        blockchain = mock(Blockchain.class);
        blockSyncService = mock(BlockSyncService.class);
        peer = mock(Peer.class);

        when(peer.getPeerNodeID()).thenReturn(new NodeID(new byte[]{2}));
        when(peer.getAddress()).thenReturn(InetAddress.getByName("127.0.0.1"));
        when(peersInformation.canSendRequest(any())).thenReturn(true);
    }

    @Test
    void newBodyWhenUnexpectedMessageLogEvent() {
        DownloadingBodiesSyncState state = new DownloadingBodiesSyncState(syncConfiguration,
                syncEventsHandler,
                peersInformation,
                blockchain,
                blockFactory,
                blockSyncService,
                syncBlockValidatorRule,
                Collections.emptyList(),
                Collections.emptyMap());

        BlockHeader header = mock(BlockHeader.class);
        DownloadingBodiesSyncState.PendingBodyResponse pendingBodyResponse = new DownloadingBodiesSyncState.PendingBodyResponse(peer.getPeerNodeID(), header);
        Map<Long, DownloadingBodiesSyncState.PendingBodyResponse> pendingBodyResponses = new HashMap<>();
        long messageId = 2L;
        pendingBodyResponses.put(messageId, pendingBodyResponse);
        TestUtils.setInternalState(state, "pendingBodyResponses", pendingBodyResponses);

        BodyResponseMessage message = new BodyResponseMessage(33L, Collections.emptyList(), Collections.emptyList(), null);
        state.newBody(message, peer);
        verify(peersInformation, times(1))
                .reportEventToPeerScoring(peer, EventType.UNEXPECTED_MESSAGE,
                        "Unexpected body received on {}", DownloadingBodiesSyncState.class);
    }

    @Test
    void newBodyWhenUnexpectedMessageFromPeerLogEvent() {
        DownloadingBodiesSyncState state = new DownloadingBodiesSyncState(syncConfiguration,
                syncEventsHandler,
                peersInformation,
                blockchain,
                blockFactory,
                blockSyncService,
                syncBlockValidatorRule,
                Collections.emptyList(),
                Collections.emptyMap());

        BlockHeader header = mock(BlockHeader.class);
        DownloadingBodiesSyncState.PendingBodyResponse pendingBodyResponse = new DownloadingBodiesSyncState.PendingBodyResponse(mock(NodeID.class), header);
        Map<Long, DownloadingBodiesSyncState.PendingBodyResponse> pendingBodyResponses = new HashMap<>();
        long messageId = 2L;
        pendingBodyResponses.put(messageId, pendingBodyResponse);
        TestUtils.setInternalState(state, "pendingBodyResponses", pendingBodyResponses);

        BodyResponseMessage message = new BodyResponseMessage(messageId, Collections.emptyList(), Collections.emptyList(), null);
        state.newBody(message, peer);
        verify(peersInformation, times(1))
                .reportEventToPeerScoring(peer, EventType.UNEXPECTED_MESSAGE,
                        "Unexpected body received on {}", DownloadingBodiesSyncState.class);
    }

    @Test
    void newBodyWithMismatchedExtensionScoresInvalidMessage() {
        DownloadingBodiesSyncState state = new DownloadingBodiesSyncState(syncConfiguration,
                syncEventsHandler,
                peersInformation,
                blockchain,
                blockFactory,
                blockSyncService,
                syncBlockValidatorRule,
                Collections.emptyList(),
                Collections.emptyMap());

        BlockHeaderV1 header = createHeaderV1();
        DownloadingBodiesSyncState.PendingBodyResponse pendingBodyResponse = new DownloadingBodiesSyncState.PendingBodyResponse(peer.getPeerNodeID(), header);
        Map<Long, DownloadingBodiesSyncState.PendingBodyResponse> pendingBodyResponses = new HashMap<>();
        long messageId = 2L;
        pendingBodyResponses.put(messageId, pendingBodyResponse);
        TestUtils.setInternalState(state, "pendingBodyResponses", pendingBodyResponses);

        BlockHeaderExtension mismatchedExtension = new BlockHeaderExtensionV2(
                new byte[256], new short[] { 1 }, new byte[] { 1 });
        BodyResponseMessage message = new BodyResponseMessage(messageId,
                Collections.emptyList(), Collections.emptyList(), mismatchedExtension);

        state.newBody(message, peer);

        verify(peersInformation, times(1))
                .reportEventToPeerScoring(peer, EventType.INVALID_MESSAGE,
                        "Invalid body received on {}, no {}, hash {}",
                        DownloadingBodiesSyncState.class, header.getNumber(), header.getPrintableHash());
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

    @Test
    void tickOnTimeoutLogEvent() {
        Deque<BlockHeader> headers = new ArrayDeque<>();
        headers.add(mock(BlockHeader.class));

        List<Deque<BlockHeader>> pendingHeaders = new ArrayList<>();
        pendingHeaders.add(headers);

        DownloadingBodiesSyncState state = new DownloadingBodiesSyncState(syncConfiguration,
                syncEventsHandler,
                peersInformation,
                blockchain,
                blockFactory,
                blockSyncService,
                syncBlockValidatorRule,
                pendingHeaders,
                Collections.emptyMap());

        BlockHeader header = mock(BlockHeader.class);
        DownloadingBodiesSyncState.PendingBodyResponse pendingBodyResponse = new DownloadingBodiesSyncState.PendingBodyResponse(peer.getPeerNodeID(), header);
        Map<Long, DownloadingBodiesSyncState.PendingBodyResponse> pendingBodyResponses = new HashMap<>();
        long messageId = 2L;
        pendingBodyResponses.put(messageId, pendingBodyResponse);
        TestUtils.setInternalState(state, "pendingBodyResponses", pendingBodyResponses);

        Map<Peer, Integer> chunksBeingDownloaded = new HashMap<>();
        int peerChunk = 0;
        chunksBeingDownloaded.put(peer, peerChunk);
        TestUtils.setInternalState(state, "chunksBeingDownloaded", chunksBeingDownloaded);

        Map<Peer, Integer> segmentsBeingDownloaded = new HashMap<>();
        int peerSegment = 0;
        segmentsBeingDownloaded.put(peer, peerSegment);
        TestUtils.setInternalState(state, "segmentsBeingDownloaded", segmentsBeingDownloaded);

        List<Deque<Integer>> chunksBySegment = new ArrayList<>();
        Deque<Integer> segmentedChunks = new ArrayDeque<>();
        segmentedChunks.add(peerChunk);
        chunksBySegment.add(segmentedChunks);
        TestUtils.setInternalState(state, "chunksBySegment", chunksBySegment);

        Map<Peer, Duration> timeElapsedByPeer = new HashMap<>();
        timeElapsedByPeer.put(peer, Duration.ofSeconds(2));
        TestUtils.setInternalState(state, "timeElapsedByPeer", timeElapsedByPeer);

        Map<Peer, Set<Long>> messagesByPeers = new HashMap<>();
        messagesByPeers.put(peer, new LinkedHashSet<>(Collections.singletonList(messageId)));
        TestUtils.setInternalState(state, "messagesByPeers", messagesByPeers);

        state.tick(Duration.ofSeconds(1));
        verify(peersInformation, times(1))
                .reportEventToPeerScoring(peer, EventType.TIMEOUT_MESSAGE,
                        "Timeout waiting body on {}", DownloadingBodiesSyncState.class);
    }

    @Test
    void onEnterPipelinesUpToMaxRequestedBodiesPerPeer() {
        SyncConfiguration cfg = new SyncConfiguration(1, 1, 3, 1, 5, 192, 4, 10, 0, false, false, 0);
        Deque<BlockHeader> chunk = new ArrayDeque<>();
        List<BlockHeader> headers = new ArrayList<>();
        for (int i = 1; i <= 6; i++) {
            BlockHeader h = mock(BlockHeader.class);
            byte[] hashBytes = new byte[32];
            hashBytes[0] = (byte) i;
            when(h.getHash()).thenReturn(new co.rsk.crypto.Keccak256(hashBytes));
            when(h.getNumber()).thenReturn((long) i);
            chunk.add(h);
            headers.add(h);
        }
        List<Deque<BlockHeader>> pendingHeaders = new ArrayList<>();
        pendingHeaders.add(chunk);

        Map<Peer, List<org.ethereum.core.BlockIdentifier>> skeletons = new HashMap<>();
        org.ethereum.core.BlockIdentifier id0 = new org.ethereum.core.BlockIdentifier(new byte[32], 0L);
        org.ethereum.core.BlockIdentifier id1 = new org.ethereum.core.BlockIdentifier(headers.get(5).getHash().getBytes(), 6L);
        skeletons.put(peer, Arrays.asList(id0, id1));

        java.util.concurrent.atomic.AtomicLong reqId = new java.util.concurrent.atomic.AtomicLong(1L);
        when(syncEventsHandler.sendBodyRequest(eq(peer), any(BlockHeader.class)))
                .thenAnswer(inv -> reqId.getAndIncrement());

        DownloadingBodiesSyncState state = new DownloadingBodiesSyncState(cfg,
                syncEventsHandler,
                peersInformation,
                blockchain,
                blockFactory,
                blockSyncService,
                syncBlockValidatorRule,
                pendingHeaders,
                skeletons);

        state.onEnter();
        verify(syncEventsHandler, times(4)).sendBodyRequest(eq(peer), any(BlockHeader.class));
    }

    @Test
    void timeoutRestoresAllInFlightHeadersAndReassignsToOtherPeer() throws UnknownHostException {
        SyncConfiguration cfg = new SyncConfiguration(1, 1, 3, 1, 5, 192, 3, 10, 0, false, false, 0);
        Peer peer2 = mock(Peer.class);
        when(peer2.getPeerNodeID()).thenReturn(new NodeID(new byte[]{3}));
        when(peer2.getAddress()).thenReturn(InetAddress.getByName("127.0.0.2"));

        Deque<BlockHeader> chunk = new ArrayDeque<>();
        List<BlockHeader> headers = new ArrayList<>();
        for (int i = 1; i <= 3; i++) {
            BlockHeader h = mock(BlockHeader.class);
            byte[] hashBytes = new byte[32];
            hashBytes[0] = (byte) i;
            when(h.getHash()).thenReturn(new co.rsk.crypto.Keccak256(hashBytes));
            when(h.getNumber()).thenReturn((long) i);
            chunk.add(h);
            headers.add(h);
        }
        List<Deque<BlockHeader>> pendingHeaders = new ArrayList<>();
        pendingHeaders.add(chunk);

        Map<Peer, List<org.ethereum.core.BlockIdentifier>> skeletons = new LinkedHashMap<>();
        org.ethereum.core.BlockIdentifier id0 = new org.ethereum.core.BlockIdentifier(new byte[32], 0L);
        org.ethereum.core.BlockIdentifier id1 = new org.ethereum.core.BlockIdentifier(headers.get(2).getHash().getBytes(), 3L);
        skeletons.put(peer, Arrays.asList(id0, id1));
        skeletons.put(peer2, Arrays.asList(id0, id1));

        java.util.concurrent.atomic.AtomicLong reqId = new java.util.concurrent.atomic.AtomicLong(1L);
        when(syncEventsHandler.sendBodyRequest(any(Peer.class), any(BlockHeader.class)))
                .thenAnswer(inv -> reqId.getAndIncrement());

        DownloadingBodiesSyncState state = new DownloadingBodiesSyncState(cfg,
                syncEventsHandler,
                peersInformation,
                blockchain,
                blockFactory,
                blockSyncService,
                syncBlockValidatorRule,
                pendingHeaders,
                skeletons);

        state.onEnter();
        // peer grabbed the single chunk and pipelined 3 headers; peer2 is inactive
        verify(syncEventsHandler, times(3)).sendBodyRequest(eq(peer), any(BlockHeader.class));
        verify(syncEventsHandler, never()).sendBodyRequest(eq(peer2), any(BlockHeader.class));

        // Time out peer -> all 3 in-flight headers restored and peer2 picks up the chunk
        state.tick(Duration.ofSeconds(3));
        verify(peersInformation, times(1)).reportEventToPeerScoring(eq(peer), eq(EventType.TIMEOUT_MESSAGE), anyString(), eq(DownloadingBodiesSyncState.class));
        verify(syncEventsHandler, times(3)).sendBodyRequest(eq(peer2), any(BlockHeader.class));
        verify(syncEventsHandler, never()).stopSyncing();
    }

    @Test
    void workStealingAllowsSecondPeerToDrainRemainingHeadersInChunk() throws UnknownHostException {
        SyncConfiguration cfg = new SyncConfiguration(1, 1, 3, 1, 5, 192, 3, 10, 0, false, false, 0);
        Peer peer2 = mock(Peer.class);
        when(peer2.getPeerNodeID()).thenReturn(new NodeID(new byte[]{3}));
        when(peer2.getAddress()).thenReturn(InetAddress.getByName("127.0.0.2"));

        Deque<BlockHeader> chunk = new ArrayDeque<>();
        List<BlockHeader> headers = new ArrayList<>();
        for (int i = 1; i <= 5; i++) {
            BlockHeader h = mock(BlockHeader.class);
            byte[] hashBytes = new byte[32];
            hashBytes[0] = (byte) i;
            when(h.getHash()).thenReturn(new co.rsk.crypto.Keccak256(hashBytes));
            when(h.getNumber()).thenReturn((long) i);
            chunk.add(h);
            headers.add(h);
        }
        List<Deque<BlockHeader>> pendingHeaders = new ArrayList<>();
        pendingHeaders.add(chunk);

        Map<Peer, List<org.ethereum.core.BlockIdentifier>> skeletons = new LinkedHashMap<>();
        org.ethereum.core.BlockIdentifier id0 = new org.ethereum.core.BlockIdentifier(new byte[32], 0L);
        org.ethereum.core.BlockIdentifier id1 = new org.ethereum.core.BlockIdentifier(headers.get(4).getHash().getBytes(), 5L);
        skeletons.put(peer, Arrays.asList(id0, id1));
        skeletons.put(peer2, Arrays.asList(id0, id1));

        java.util.concurrent.atomic.AtomicLong reqId = new java.util.concurrent.atomic.AtomicLong(1L);
        when(syncEventsHandler.sendBodyRequest(any(Peer.class), any(BlockHeader.class)))
                .thenAnswer(inv -> reqId.getAndIncrement());

        DownloadingBodiesSyncState state = new DownloadingBodiesSyncState(cfg,
                syncEventsHandler,
                peersInformation,
                blockchain,
                blockFactory,
                blockSyncService,
                syncBlockValidatorRule,
                pendingHeaders,
                skeletons);

        state.onEnter();
        verify(syncEventsHandler, times(3)).sendBodyRequest(eq(peer), any(BlockHeader.class));
        verify(syncEventsHandler, times(2)).sendBodyRequest(eq(peer2), any(BlockHeader.class));
    }
}
