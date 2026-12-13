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
import co.rsk.net.BlockProcessResult;
import co.rsk.net.BlockSyncService;
import co.rsk.net.NodeID;
import co.rsk.net.Peer;
import co.rsk.net.messages.BodyResponseMessage;
import co.rsk.scoring.EventType;
import co.rsk.validators.SyncBlockValidatorRule;
import org.ethereum.TestUtils;
import org.ethereum.core.Block;
import org.ethereum.core.BlockFactory;
import org.ethereum.core.BlockHeader;
import org.ethereum.core.BlockHeaderExtension;
import org.ethereum.core.BlockHeaderExtensionV2;
import org.ethereum.core.BlockHeaderV1;
import org.ethereum.core.BlockIdentifier;
import org.ethereum.core.Blockchain;
import org.ethereum.crypto.HashUtil;
import org.ethereum.util.RLP;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;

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
    }

    @Test
    void singlePeerDispatchesMultipleConcurrentBodyRequestsAndImportsInChainOrder() {
        SyncConfiguration pipelinedConfig = syncConfigurationWithMaxRequestedBodies(3);
        BlockHeader h1 = createMockHeader("h1", 1L);
        BlockHeader h2 = createMockHeader("h2", 2L);
        BlockHeader h3 = createMockHeader("h3", 3L);
        BlockHeader h4 = createMockHeader("h4", 4L);
        BlockHeader h5 = createMockHeader("h5", 5L);
        List<BlockIdentifier> skeleton = List.of(
                new BlockIdentifier(new byte[32], 0),
                new BlockIdentifier(h5.getHash().getBytes(), 5));
        List<Deque<BlockHeader>> chunks = List.of(new ArrayDeque<>(List.of(h1, h2, h3, h4, h5)));
        DownloadingBodiesSyncState state = new DownloadingBodiesSyncState(pipelinedConfig, syncEventsHandler,
                peersInformation, blockchain, blockFactory, blockSyncService, syncBlockValidatorRule,
                chunks, Map.of(peer, skeleton));
        when(syncEventsHandler.sendBodyRequest(any(), any())).thenReturn(1L, 2L, 3L, 4L, 5L);

        Block b1 = mock(Block.class);
        Block b2 = mock(Block.class);
        Block b3 = mock(Block.class);
        Block b4 = mock(Block.class);
        Block b5 = mock(Block.class);
        when(blockFactory.newBlock(eq(h1), anyList(), anyList())).thenReturn(b1);
        when(blockFactory.newBlock(eq(h2), anyList(), anyList())).thenReturn(b2);
        when(blockFactory.newBlock(eq(h3), anyList(), anyList())).thenReturn(b3);
        when(blockFactory.newBlock(eq(h4), anyList(), anyList())).thenReturn(b4);
        when(blockFactory.newBlock(eq(h5), anyList(), anyList())).thenReturn(b5);
        when(syncBlockValidatorRule.isValid(any())).thenReturn(true);
        BlockProcessResult validResult = mock(BlockProcessResult.class);
        when(validResult.isInvalidBlock()).thenReturn(false);
        when(blockSyncService.processBlock(any(), eq(peer), eq(true))).thenReturn(validResult);

        // onEnter immediately fills the peer's pipeline up to maxRequestedBodies (3).
        state.onEnter();
        InOrder requests = inOrder(syncEventsHandler);
        requests.verify(syncEventsHandler).sendBodyRequest(peer, h1);
        requests.verify(syncEventsHandler).sendBodyRequest(peer, h2);
        requests.verify(syncEventsHandler).sendBodyRequest(peer, h3);
        verify(syncEventsHandler, times(3)).sendBodyRequest(eq(peer), any());

        // Out-of-order responses buffer until earlier blocks arrive and refill the pipeline.
        state.newBody(new BodyResponseMessage(3L, List.of(), List.of(), null), peer);
        requests.verify(syncEventsHandler).sendBodyRequest(peer, h4);
        verify(blockSyncService, never()).processBlock(any(), any(), anyBoolean());

        state.newBody(new BodyResponseMessage(2L, List.of(), List.of(), null), peer);
        requests.verify(syncEventsHandler).sendBodyRequest(peer, h5);
        verify(blockSyncService, never()).processBlock(any(), any(), anyBoolean());

        // Delivering block 1 drains blocks 1, 2, 3 in strict chain order.
        state.newBody(new BodyResponseMessage(1L, List.of(), List.of(), null), peer);
        InOrder imports = inOrder(blockSyncService);
        imports.verify(blockSyncService).processBlock(b1, peer, true);
        imports.verify(blockSyncService).processBlock(b2, peer, true);
        imports.verify(blockSyncService).processBlock(b3, peer, true);
        verify(blockSyncService, times(3)).processBlock(any(), any(), anyBoolean());

        // Deliver 5 then 4; both import in chain order and finish the phase.
        state.newBody(new BodyResponseMessage(5L, List.of(), List.of(), null), peer);
        verify(blockSyncService, times(3)).processBlock(any(), any(), anyBoolean());
        state.newBody(new BodyResponseMessage(4L, List.of(), List.of(), null), peer);
        imports.verify(blockSyncService).processBlock(b4, peer, true);
        imports.verify(blockSyncService).processBlock(b5, peer, true);
        requests.verify(syncEventsHandler).stopSyncing();
    }

    @Test
    void pipelinedPeerFailureRequeuesAllInFlightHeadersInOrder() {
        SyncConfiguration pipelinedConfig = syncConfigurationWithMaxRequestedBodies(2);
        Peer other = mock(Peer.class);
        when(other.getPeerNodeID()).thenReturn(new NodeID(new byte[]{3}));
        BlockHeader h1 = createMockHeader("h1", 1L);
        BlockHeader h2 = createMockHeader("h2", 2L);
        BlockHeader h3 = createMockHeader("h3", 3L);
        BlockHeader h4 = createMockHeader("h4", 4L);
        List<BlockIdentifier> skeleton = List.of(
                new BlockIdentifier(new byte[32], 0),
                new BlockIdentifier(h4.getHash().getBytes(), 4));
        List<Deque<BlockHeader>> chunks = List.of(new ArrayDeque<>(List.of(h1, h2, h3, h4)));
        DownloadingBodiesSyncState state = new DownloadingBodiesSyncState(pipelinedConfig, syncEventsHandler,
                peersInformation, blockchain, blockFactory, blockSyncService, syncBlockValidatorRule,
                chunks, Map.of(peer, skeleton, other, skeleton));
        when(syncEventsHandler.sendBodyRequest(any(), any())).thenReturn(1L, 2L, 3L, 4L, 5L, 6L);

        Block b1Bad = mock(Block.class);
        Block b1Good = mock(Block.class);
        Block b2 = mock(Block.class);
        Block b3 = mock(Block.class);
        Block b4 = mock(Block.class);
        when(blockFactory.newBlock(eq(h1), anyList(), anyList())).thenReturn(b1Bad, b1Good);
        when(blockFactory.newBlock(eq(h2), anyList(), anyList())).thenReturn(b2);
        when(blockFactory.newBlock(eq(h3), anyList(), anyList())).thenReturn(b3);
        when(blockFactory.newBlock(eq(h4), anyList(), anyList())).thenReturn(b4);
        when(syncBlockValidatorRule.isValid(b1Bad)).thenReturn(false);
        when(syncBlockValidatorRule.isValid(b1Good)).thenReturn(true);
        when(syncBlockValidatorRule.isValid(b2)).thenReturn(true);
        when(syncBlockValidatorRule.isValid(b3)).thenReturn(true);
        when(syncBlockValidatorRule.isValid(b4)).thenReturn(true);
        BlockProcessResult validResult = mock(BlockProcessResult.class);
        when(validResult.isInvalidBlock()).thenReturn(false);
        when(blockSyncService.processBlock(any(), any(), eq(true))).thenReturn(validResult);

        state.onEnter();
        InOrder requests = inOrder(syncEventsHandler);
        ArgumentCaptor<Peer> assigned = ArgumentCaptor.forClass(Peer.class);
        requests.verify(syncEventsHandler).sendBodyRequest(assigned.capture(), eq(h1));
        requests.verify(syncEventsHandler).sendBodyRequest(assigned.capture(), eq(h2));
        Peer failed = assigned.getAllValues().get(0);
        Peer remaining = assigned.getAllValues().get(1);
        requests.verify(syncEventsHandler).sendBodyRequest(failed, h3);
        requests.verify(syncEventsHandler).sendBodyRequest(remaining, h4);

        // Failed peer returns an invalid body for h1; both h1 and h3 are requeued in chain order.
        state.newBody(new BodyResponseMessage(1L, List.of(), List.of(), null), failed);
        verify(peersInformation).reportEventToPeerScoring(
                failed, EventType.INVALID_MESSAGE,
                "Invalid body received on {}, no {}, hash {}",
                DownloadingBodiesSyncState.class, 1L, "h1-hash");

        // Remaining peer frees slots by completing h2 and h4, and retries h1 before h3.
        state.newBody(new BodyResponseMessage(2L, List.of(), List.of(), null), remaining);
        requests.verify(syncEventsHandler).sendBodyRequest(remaining, h1);
        state.newBody(new BodyResponseMessage(4L, List.of(), List.of(), null), remaining);
        requests.verify(syncEventsHandler).sendBodyRequest(remaining, h3);
        verify(blockSyncService, never()).processBlock(any(), any(), anyBoolean());

        // Completing h1 drains h1 and h2; completing h3 drains h3 and h4 in chain order.
        state.newBody(new BodyResponseMessage(5L, List.of(), List.of(), null), remaining);
        InOrder imports = inOrder(blockSyncService);
        imports.verify(blockSyncService).processBlock(b1Good, remaining, true);
        imports.verify(blockSyncService).processBlock(b2, remaining, true);

        state.newBody(new BodyResponseMessage(6L, List.of(), List.of(), null), remaining);
        imports.verify(blockSyncService).processBlock(b3, remaining, true);
        imports.verify(blockSyncService).processBlock(b4, remaining, true);
        requests.verify(syncEventsHandler).stopSyncing();
    }

    @Test
    void peersShareTheFirstChunkAndRetryItsMissingBodyBeforeTheNextChunk() {
        SyncConfiguration singleInFlightConfig = syncConfigurationWithMaxRequestedBodies(1);
        Peer other = mock(Peer.class);
        when(other.getPeerNodeID()).thenReturn(new NodeID(new byte[]{3}));
        BlockHeader first = mock(BlockHeader.class);
        BlockHeader second = mock(BlockHeader.class);
        BlockHeader third = mock(BlockHeader.class);
        when(first.getHash()).thenReturn(TestUtils.generateHash("first"));
        when(second.getHash()).thenReturn(TestUtils.generateHash("second"));
        when(third.getHash()).thenReturn(TestUtils.generateHash("third"));
        List<BlockIdentifier> skeleton = List.of(new BlockIdentifier(new byte[32], 0),
                new BlockIdentifier(second.getHash().getBytes(), 2), new BlockIdentifier(third.getHash().getBytes(), 3));
        List<Deque<BlockHeader>> chunks = List.of(new ArrayDeque<>(List.of(first, second)), new ArrayDeque<>(List.of(third)));
        DownloadingBodiesSyncState state = new DownloadingBodiesSyncState(singleInFlightConfig, syncEventsHandler,
                peersInformation, blockchain, blockFactory, blockSyncService, syncBlockValidatorRule,
                chunks, Map.of(peer, skeleton, other, skeleton));
        when(syncEventsHandler.sendBodyRequest(any(), any())).thenReturn(1L, 2L, 3L, 4L);
        Block block = mock(Block.class);
        when(blockFactory.newBlock(any(), anyList(), anyList())).thenReturn(block);
        when(syncBlockValidatorRule.isValid(block)).thenReturn(false, true);
        when(blockSyncService.processBlock(eq(block), any(), eq(true))).thenReturn(mock(BlockProcessResult.class));

        state.onEnter();
        InOrder requests = inOrder(syncEventsHandler);
        ArgumentCaptor<Peer> assigned = ArgumentCaptor.forClass(Peer.class);
        requests.verify(syncEventsHandler).sendBodyRequest(assigned.capture(), eq(first));
        requests.verify(syncEventsHandler).sendBodyRequest(assigned.capture(), eq(second));
        Peer failed = assigned.getAllValues().get(0);
        Peer remaining = assigned.getAllValues().get(1);

        state.newBody(new BodyResponseMessage(1, List.of(), List.of(), null), failed);
        state.newBody(new BodyResponseMessage(2, List.of(), List.of(), null), remaining);
        requests.verify(syncEventsHandler).sendBodyRequest(remaining, first);
        state.newBody(new BodyResponseMessage(3, List.of(), List.of(), null), remaining);
        requests.verify(syncEventsHandler).sendBodyRequest(remaining, third);
        state.newBody(new BodyResponseMessage(4, List.of(), List.of(), null), remaining);
        requests.verify(syncEventsHandler).stopSyncing();
        verify(syncBlockValidatorRule, times(4)).isValid(block);
        verify(blockSyncService, times(3)).processBlock(block, remaining, true);
    }

    @Test
    void outOfOrderInvalidBlockScoresActualSenderAndRetriesBeforeLaterChunk() {
        SyncConfiguration singleInFlightConfig = syncConfigurationWithMaxRequestedBodies(1);
        Peer other = mock(Peer.class);
        when(other.getPeerNodeID()).thenReturn(new NodeID(new byte[]{3}));
        BlockHeader first = mock(BlockHeader.class);
        BlockHeader second = mock(BlockHeader.class);
        BlockHeader third = mock(BlockHeader.class);
        when(first.getHash()).thenReturn(TestUtils.generateHash("first"));
        when(second.getHash()).thenReturn(TestUtils.generateHash("second"));
        when(third.getHash()).thenReturn(TestUtils.generateHash("third"));
        when(second.getNumber()).thenReturn(2L);
        when(second.getPrintableHash()).thenReturn("second-hash");
        List<BlockIdentifier> skeleton = List.of(new BlockIdentifier(new byte[32], 0),
                new BlockIdentifier(second.getHash().getBytes(), 2), new BlockIdentifier(third.getHash().getBytes(), 3));
        List<Deque<BlockHeader>> chunks = List.of(new ArrayDeque<>(List.of(first, second)), new ArrayDeque<>(List.of(third)));
        DownloadingBodiesSyncState state = new DownloadingBodiesSyncState(singleInFlightConfig, syncEventsHandler,
                peersInformation, blockchain, blockFactory, blockSyncService, syncBlockValidatorRule,
                chunks, Map.of(peer, skeleton, other, skeleton));
        when(syncEventsHandler.sendBodyRequest(any(), any())).thenReturn(1L, 2L, 3L, 4L, 5L);

        Block firstBlock = mock(Block.class);
        Block badSecondBlock = mock(Block.class);
        Block goodSecondBlock = mock(Block.class);
        Block thirdBlock = mock(Block.class);
        when(blockFactory.newBlock(eq(first), anyList(), anyList())).thenReturn(firstBlock);
        when(blockFactory.newBlock(eq(second), anyList(), anyList())).thenReturn(badSecondBlock, goodSecondBlock);
        when(blockFactory.newBlock(eq(third), anyList(), anyList())).thenReturn(thirdBlock);
        when(syncBlockValidatorRule.isValid(any())).thenReturn(true);

        BlockProcessResult validResult = mock(BlockProcessResult.class);
        when(validResult.isInvalidBlock()).thenReturn(false);
        BlockProcessResult invalidResult = mock(BlockProcessResult.class);
        when(invalidResult.isInvalidBlock()).thenReturn(true);
        when(blockSyncService.processBlock(eq(firstBlock), any(), eq(true))).thenReturn(validResult);
        when(blockSyncService.processBlock(eq(badSecondBlock), any(), eq(true))).thenReturn(invalidResult);
        when(blockSyncService.processBlock(eq(goodSecondBlock), any(), eq(true))).thenReturn(validResult);
        when(blockSyncService.processBlock(eq(thirdBlock), any(), eq(true))).thenReturn(validResult);

        state.onEnter();
        InOrder requests = inOrder(syncEventsHandler);
        ArgumentCaptor<Peer> assigned = ArgumentCaptor.forClass(Peer.class);
        requests.verify(syncEventsHandler).sendBodyRequest(assigned.capture(), eq(first));
        requests.verify(syncEventsHandler).sendBodyRequest(assigned.capture(), eq(second));
        Peer honest = assigned.getAllValues().get(0);
        Peer malicious = assigned.getAllValues().get(1);

        // Malicious peer delivers block 2 out of order before block 1 arrives, then moves on to block 3.
        state.newBody(new BodyResponseMessage(2, List.of(), List.of(), null), malicious);
        verify(blockSyncService, never()).processBlock(any(), any(), anyBoolean());
        requests.verify(syncEventsHandler).sendBodyRequest(malicious, third);

        // Honest peer delivers valid block 1; draining block 2 must score malicious, not honest.
        state.newBody(new BodyResponseMessage(1, List.of(), List.of(), null), honest);
        InOrder imports = inOrder(blockSyncService);
        imports.verify(blockSyncService).processBlock(firstBlock, honest, true);
        imports.verify(blockSyncService).processBlock(badSecondBlock, malicious, true);
        verify(peersInformation).reportEventToPeerScoring(
                malicious, EventType.INVALID_BLOCK,
                "Invalid block received on {}, no {}, hash {}",
                DownloadingBodiesSyncState.class, 2L, "second-hash");
        verify(peersInformation, never()).reportEventToPeerScoring(eq(honest), any(), any(), any());

        // Honest peer retries block 2 first, then the re-queued block 3 from the evicted peer.
        requests.verify(syncEventsHandler).sendBodyRequest(honest, second);
        state.newBody(new BodyResponseMessage(4, List.of(), List.of(), null), honest);
        imports.verify(blockSyncService).processBlock(goodSecondBlock, honest, true);
        requests.verify(syncEventsHandler).sendBodyRequest(honest, third);
        state.newBody(new BodyResponseMessage(5, List.of(), List.of(), null), honest);
        imports.verify(blockSyncService).processBlock(thirdBlock, honest, true);
        requests.verify(syncEventsHandler).stopSyncing();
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
        BlockHeader header = createMockHeader("timeout", 1L);
        List<BlockIdentifier> skeleton = List.of(
                new BlockIdentifier(new byte[32], 0),
                new BlockIdentifier(header.getHash().getBytes(), 1));
        List<Deque<BlockHeader>> pendingHeaders = List.of(new ArrayDeque<>(List.of(header)));

        DownloadingBodiesSyncState state = new DownloadingBodiesSyncState(syncConfiguration,
                syncEventsHandler,
                peersInformation,
                blockchain,
                blockFactory,
                blockSyncService,
                syncBlockValidatorRule,
                pendingHeaders,
                Map.of(peer, skeleton));
        when(syncEventsHandler.sendBodyRequest(peer, header)).thenReturn(2L);

        state.onEnter();
        state.tick(Duration.ofSeconds(2));
        verify(peersInformation, never()).reportEventToPeerScoring(any(), any(), any(), any());

        state.tick(Duration.ofSeconds(1));
        verify(peersInformation, times(1))
                .reportEventToPeerScoring(peer, EventType.TIMEOUT_MESSAGE,
                        "Timeout waiting body on {}", DownloadingBodiesSyncState.class);
        verify(syncEventsHandler).stopSyncing();
    }

    private SyncConfiguration syncConfigurationWithMaxRequestedBodies(int maxRequestedBodies) {
        return new SyncConfiguration(1, 1, 3, 1, 5, 192, maxRequestedBodies, 10, 0, false, false, 0);
    }

    private BlockHeader createMockHeader(String name, long number) {
        BlockHeader header = mock(BlockHeader.class);
        when(header.getHash()).thenReturn(TestUtils.generateHash(name));
        when(header.getNumber()).thenReturn(number);
        when(header.getPrintableHash()).thenReturn(name + "-hash");
        return header;
    }
}
