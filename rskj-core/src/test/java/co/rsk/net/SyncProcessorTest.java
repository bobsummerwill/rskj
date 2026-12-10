package co.rsk.net;

import co.rsk.blockchain.utils.BlockGenerator;
import co.rsk.config.TestSystemProperties;
import co.rsk.core.*;
import co.rsk.core.bc.BlockExecutor;
import co.rsk.core.bc.ConsensusValidationMainchainView;
import co.rsk.crypto.Keccak256;
import co.rsk.db.RepositoryLocator;
import co.rsk.db.StateRootHandler;
import co.rsk.db.StateRootsStoreImpl;
import co.rsk.net.messages.*;
import co.rsk.net.simples.SimplePeer;
import co.rsk.net.sync.*;
import co.rsk.net.utils.StatusUtils;
import co.rsk.peg.BridgeSupportFactory;
import co.rsk.peg.RepositoryBtcBlockStoreWithCache;
import co.rsk.scoring.EventType;
import co.rsk.scoring.PeerScoringManager;
import co.rsk.test.builders.BlockChainBuilder;
import co.rsk.validators.*;
import com.typesafe.config.ConfigValueFactory;
import org.bouncycastle.util.encoders.Hex;
import org.ethereum.TestUtils;
import org.ethereum.core.*;
import org.ethereum.crypto.ECKey;
import org.ethereum.crypto.HashUtil;
import org.ethereum.datasource.HashMapDB;
import org.ethereum.db.BlockStore;
import org.ethereum.listener.EthereumListener;
import org.ethereum.net.server.ChannelManager;
import org.ethereum.rpc.Simples.SimpleChannelManager;
import org.ethereum.util.ByteUtil;
import org.ethereum.util.RskMockFactory;
import org.ethereum.vm.PrecompiledContracts;
import org.ethereum.vm.program.invoke.ProgramInvokeFactoryImpl;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;

import static org.mockito.Mockito.*;

/**
 * Created by ajlopez on 29/08/2017.
 */
class SyncProcessorTest {

    private static final TestSystemProperties config = new TestSystemProperties();
    private static final BlockFactory blockFactory = new BlockFactory(config.getActivationConfig());
    public static final DifficultyCalculator DIFFICULTY_CALCULATOR = new DifficultyCalculator(config.getActivationConfig(), config.getNetworkConstants());

    @Test
    void noPeers() {
        final NetBlockStore store = new NetBlockStore();
        Blockchain blockchain = new BlockChainBuilder().ofSize(0);
        BlockNodeInformation nodeInformation = new BlockNodeInformation();
        TestSystemProperties config = new TestSystemProperties();
        BlockSyncService blockSyncService = new BlockSyncService(config, store, blockchain, nodeInformation, SyncConfiguration.IMMEDIATE_FOR_TESTING, DummyBlockValidator.VALID_RESULT_INSTANCE);

        final EthereumListener listener = mock(EthereumListener.class);
        SyncProcessor processor = new SyncProcessor(
                blockchain, mock(org.ethereum.db.BlockStore.class), mock(ConsensusValidationMainchainView.class), blockSyncService,
                SyncConfiguration.IMMEDIATE_FOR_TESTING, blockFactory,
                new ProofOfWorkRule(config).setFallbackMiningEnabled(false),
                new SyncBlockValidatorRule(
                        new BlockUnclesHashValidationRule(), new BlockRootValidationRule(config.getActivationConfig())
                ),
                DIFFICULTY_CALCULATOR, new PeersInformation(getChannelManager(), SyncConfiguration.IMMEDIATE_FOR_TESTING, blockchain, getPeerScoringManager()),
                mock(Genesis.class),
                listener);

        Assertions.assertEquals(0, processor.getPeersCount());
        Assertions.assertEquals(0, processor.getNoAdvancedPeers());

        Assertions.assertTrue(processor.getKnownPeersNodeIDs().isEmpty());
        verify(listener, never()).onLongSyncStarted();
        verify(listener, never()).onLongSyncDone();
    }

    @Test
    void processStatusWithAdvancedPeers() {
        final NetBlockStore store = new NetBlockStore();
        BlockChainBuilder builder = new BlockChainBuilder();
        Blockchain blockchain = builder.ofSize(0);
        BlockStore blockStore = builder.getBlockStore();
        byte[] hash = TestUtils.generateBytes("hash",32);
        byte[] parentHash = TestUtils.generateBytes("parentHash",32);

        Status status = new Status(100, hash, parentHash, blockchain.getTotalDifficulty().add(new BlockDifficulty(BigInteger.TEN)));

        BlockNodeInformation nodeInformation = new BlockNodeInformation();
        TestSystemProperties config = new TestSystemProperties();
        BlockSyncService blockSyncService = new BlockSyncService(config, store, blockchain, nodeInformation, SyncConfiguration.IMMEDIATE_FOR_TESTING, DummyBlockValidator.VALID_RESULT_INSTANCE);

        SimplePeer sender = new SimplePeer(new byte[]{0x01});
        final ChannelManager channelManager = mock(ChannelManager.class);
        when(channelManager.getActivePeers()).thenReturn(Collections.singletonList(sender));

        SyncProcessor processor = new SyncProcessor(
                blockchain, blockStore, mock(ConsensusValidationMainchainView.class), blockSyncService,
                SyncConfiguration.IMMEDIATE_FOR_TESTING, blockFactory,
                new ProofOfWorkRule(config).setFallbackMiningEnabled(false),
                new SyncBlockValidatorRule(
                        new BlockUnclesHashValidationRule(), new BlockRootValidationRule(config.getActivationConfig())
                ),
                DIFFICULTY_CALCULATOR, new PeersInformation(channelManager, SyncConfiguration.IMMEDIATE_FOR_TESTING, blockchain, RskMockFactory.getPeerScoringManager()),
                mock(Genesis.class),
                mock(EthereumListener.class));
        processor.processStatus(sender, status);

        Assertions.assertEquals(1, processor.getPeersCount());
        Assertions.assertEquals(1, processor.getNoAdvancedPeers());

        Set<NodeID> ids = processor.getKnownPeersNodeIDs();
        Assertions.assertFalse(ids.isEmpty());
        Assertions.assertTrue(ids.contains(sender.getPeerNodeID()));

        List<Message> messages = sender.getMessages();
        Assertions.assertFalse(messages.isEmpty());
        Assertions.assertEquals(1, messages.size());

        Message message = messages.get(0);

        Assertions.assertEquals(MessageType.BLOCK_HEADERS_REQUEST_MESSAGE, message.getMessageType());

        BlockHeadersRequestMessage request = (BlockHeadersRequestMessage)message;

        Assertions.assertEquals(status.getBestBlockHash(), request.getHash());
    }

    @Test
    void syncWithAdvancedPeerAfterTimeoutWaitingPeers() {
        final NetBlockStore store = new NetBlockStore();
        BlockChainBuilder builder = new BlockChainBuilder();
        Blockchain blockchain = builder.ofSize(0);
        BlockStore blockStore = builder.getBlockStore();
        byte[] hash = TestUtils.generateBytes("hash",32);
        byte[] parentHash = TestUtils.generateBytes("parentHash",32);

        Status status = new Status(100, hash, parentHash, blockchain.getTotalDifficulty().add(new BlockDifficulty(BigInteger.TEN)));

        BlockNodeInformation nodeInformation = new BlockNodeInformation();
        TestSystemProperties config = new TestSystemProperties();
        BlockSyncService blockSyncService = new BlockSyncService(config, store, blockchain, nodeInformation, SyncConfiguration.IMMEDIATE_FOR_TESTING, DummyBlockValidator.VALID_RESULT_INSTANCE);
        SyncConfiguration syncConfiguration = SyncConfiguration.DEFAULT;

        SimplePeer sender = new SimplePeer(new byte[]{0x01});
        final ChannelManager channelManager = mock(ChannelManager.class);
        when(channelManager.getActivePeers()).thenReturn(Collections.singletonList(sender));

        SyncProcessor processor = new SyncProcessor(
                blockchain, blockStore, mock(ConsensusValidationMainchainView.class), blockSyncService,
                syncConfiguration, blockFactory,
                new ProofOfWorkRule(config).setFallbackMiningEnabled(false),
                new SyncBlockValidatorRule(
                        new BlockUnclesHashValidationRule(), new BlockRootValidationRule(config.getActivationConfig())
                ),
                DIFFICULTY_CALCULATOR, new PeersInformation(channelManager, syncConfiguration, blockchain, RskMockFactory.getPeerScoringManager()),
                mock(Genesis.class),
                mock(EthereumListener.class));
        processor.processStatus(sender, status);

        Assertions.assertEquals(1, processor.getPeersCount());
        Assertions.assertEquals(1, processor.getNoAdvancedPeers());

        Set<NodeID> ids = processor.getKnownPeersNodeIDs();
        Assertions.assertFalse(ids.isEmpty());
        Assertions.assertTrue(ids.contains(sender.getPeerNodeID()));

        List<Message> messages = sender.getMessages();
        Assertions.assertTrue(messages.isEmpty());

        processor.onTimePassed(syncConfiguration.getTimeoutWaitingPeers().dividedBy(2));
        Assertions.assertTrue(messages.isEmpty());

        processor.onTimePassed(syncConfiguration.getTimeoutWaitingPeers().dividedBy(2));
        Assertions.assertFalse(messages.isEmpty());
        Assertions.assertEquals(1, messages.size());

        Message message = sender.getMessages().get(0);

        Assertions.assertEquals(MessageType.BLOCK_HEADERS_REQUEST_MESSAGE, message.getMessageType());

        BlockHeadersRequestMessage request = (BlockHeadersRequestMessage) message;

        Assertions.assertEquals(status.getBestBlockHash(), request.getHash());
    }

    @Test
    void aFinishedSyncRoundDoesNotRepeatTheWaitForExpectedPeers() {
        BlockChainBuilder builder = new BlockChainBuilder();
        Blockchain blockchain = builder.ofSize(0);
        Status status = new Status(100, TestUtils.generateBytes("hash", 32), TestUtils.generateBytes("parentHash", 32),
                blockchain.getTotalDifficulty().add(new BlockDifficulty(BigInteger.TEN)));
        SyncConfiguration syncConfiguration = new SyncConfiguration(5, 10, 30, 5, 20, 192, 20, 10, 0, false, false, 0);
        BlockSyncService blockSyncService = new BlockSyncService(config, new NetBlockStore(), blockchain, new BlockNodeInformation(),
                syncConfiguration, DummyBlockValidator.VALID_RESULT_INSTANCE);
        SimplePeer sender = new SimplePeer(new byte[]{0x01});
        ChannelManager channelManager = mock(ChannelManager.class);
        when(channelManager.getActivePeers()).thenReturn(Collections.singletonList(sender));
        SyncProcessor processor = new SyncProcessor(
                blockchain, builder.getBlockStore(), mock(ConsensusValidationMainchainView.class), blockSyncService,
                syncConfiguration, blockFactory,
                new ProofOfWorkRule(config).setFallbackMiningEnabled(false),
                new SyncBlockValidatorRule(
                        new BlockUnclesHashValidationRule(), new BlockRootValidationRule(config.getActivationConfig())
                ),
                DIFFICULTY_CALCULATOR, new PeersInformation(channelManager, syncConfiguration, blockchain, RskMockFactory.getPeerScoringManager()),
                mock(Genesis.class),
                mock(EthereumListener.class));
        processor.processStatus(sender, status);
        processor.onTimePassed(Duration.ofSeconds(9));
        Assertions.assertTrue(sender.getMessages().isEmpty());
        processor.onTimePassed(Duration.ofSeconds(1));
        Assertions.assertEquals(1, sender.getMessages().size());

        processor.stopSyncing();
        processor.onTimePassed(Duration.ofSeconds(1));

        Assertions.assertEquals(2, sender.getMessages().size());
        Assertions.assertEquals(MessageType.BLOCK_HEADERS_REQUEST_MESSAGE, sender.getMessages().get(1).getMessageType());
    }

    @Test
    void dontSyncWithoutAdvancedPeerAfterTimeoutWaitingPeers() {
        final NetBlockStore store = new NetBlockStore();
        Blockchain blockchain = new BlockChainBuilder().ofSize(0);
        byte[] hash = TestUtils.generateBytes("hash",32);
        byte[] parentHash = TestUtils.generateBytes("parentHash",32);

        Status status = new Status(0, hash, parentHash, blockchain.getTotalDifficulty());

        BlockNodeInformation nodeInformation = new BlockNodeInformation();
        TestSystemProperties config = new TestSystemProperties();
        BlockSyncService blockSyncService = new BlockSyncService(config, store, blockchain, nodeInformation, SyncConfiguration.IMMEDIATE_FOR_TESTING, DummyBlockValidator.VALID_RESULT_INSTANCE);

        Genesis genesisBlock = mock(Genesis.class);
        BlockStore blockStore = mock(BlockStore.class);
        when(blockStore.getMinNumber()).thenReturn(0L);

        SyncProcessor processor = new SyncProcessor(
                blockchain, blockStore, mock(ConsensusValidationMainchainView.class), blockSyncService,
                SyncConfiguration.DEFAULT, blockFactory,
                new ProofOfWorkRule(config).setFallbackMiningEnabled(false),
                new SyncBlockValidatorRule(
                        new BlockUnclesHashValidationRule(), new BlockRootValidationRule(config.getActivationConfig())
                ),
                DIFFICULTY_CALCULATOR, new PeersInformation(getChannelManager(), SyncConfiguration.DEFAULT, blockchain, RskMockFactory.getPeerScoringManager()),
                genesisBlock,
                mock(EthereumListener.class));

        SimplePeer sender = new SimplePeer(new byte[]{0x01});
        processor.processStatus(sender, status);

        Assertions.assertEquals(1, processor.getPeersCount());
        Assertions.assertEquals(0, processor.getNoAdvancedPeers());

        Set<NodeID> ids = processor.getKnownPeersNodeIDs();
        Assertions.assertFalse(ids.isEmpty());
        Assertions.assertTrue(ids.contains(sender.getPeerNodeID()));
        Assertions.assertTrue(sender.getMessages().isEmpty());

        processor.onTimePassed(Duration.ofMinutes(1));
        Assertions.assertTrue(sender.getMessages().isEmpty());

        processor.onTimePassed(Duration.ofMinutes(1));
        Assertions.assertTrue(sender.getMessages().isEmpty());
    }

    @Test
    void syncWithAdvancedStatusAnd5Peers() {
        final NetBlockStore store = new NetBlockStore();
        BlockChainBuilder builder = new BlockChainBuilder();
        Blockchain blockchain = builder.ofSize(0);
        BlockStore blockStore = builder.getBlockStore();
        byte[] hash = TestUtils.generateBytes("hash",32);
        byte[] parentHash = TestUtils.generateBytes("parentHash",32);

        Status status = new Status(100, hash, parentHash, blockchain.getTotalDifficulty().add(new BlockDifficulty(BigInteger.TEN)));

        BlockNodeInformation nodeInformation = new BlockNodeInformation();
        TestSystemProperties config = new TestSystemProperties();
        BlockSyncService blockSyncService = new BlockSyncService(config, store, blockchain, nodeInformation, SyncConfiguration.IMMEDIATE_FOR_TESTING, DummyBlockValidator.VALID_RESULT_INSTANCE);

        final ChannelManager channelManager = mock(ChannelManager.class);
        SyncProcessor processor = new SyncProcessor(
                blockchain, blockStore, mock(ConsensusValidationMainchainView.class), blockSyncService,
                SyncConfiguration.DEFAULT, blockFactory,
                new ProofOfWorkRule(config).setFallbackMiningEnabled(false),
                new SyncBlockValidatorRule(
                        new BlockUnclesHashValidationRule(), new BlockRootValidationRule(config.getActivationConfig())
                ),
                DIFFICULTY_CALCULATOR, new PeersInformation(channelManager, SyncConfiguration.DEFAULT, blockchain, RskMockFactory.getPeerScoringManager()),
                mock(Genesis.class),
                mock(EthereumListener.class));

        List<SimplePeer> senders = new ArrayList<>();
        when(channelManager.getActivePeers()).thenAnswer(invocation -> new ArrayList<>(senders));
        Random random = new Random(SyncProcessor.class.hashCode());
        int lessPeers = SyncConfiguration.DEFAULT.getExpectedPeers() - 1;
        for (int i = 0; i < lessPeers; i++) {
            NodeID nodeID = new NodeID(TestUtils.generateBytesFromRandom(random,32));
            SimplePeer sender = new SimplePeer(nodeID);
            senders.add(sender);
        }

        Assertions.assertTrue(senders.stream().map(SimplePeer::getMessages).allMatch(List::isEmpty));
        senders.forEach(s -> processor.processStatus(s, status));
        Assertions.assertTrue(senders.stream().map(SimplePeer::getMessages).allMatch(List::isEmpty));

        Assertions.assertEquals(lessPeers, processor.getNoAdvancedPeers());

        Set<NodeID> knownPeersNodeIDs = processor.getKnownPeersNodeIDs();
        Assertions.assertTrue(senders.stream()
                .map(SimplePeer::getPeerNodeID)
                .allMatch(knownPeersNodeIDs::contains));

        SimplePeer lastSender = new SimplePeer();
        Assertions.assertFalse(processor.getKnownPeersNodeIDs().contains(lastSender.getPeerNodeID()));

        senders.add(lastSender);
        processor.processStatus(lastSender, status);
        Set<NodeID> ids = processor.getKnownPeersNodeIDs();

        Assertions.assertTrue(ids.contains(lastSender.getPeerNodeID()));
        Assertions.assertFalse(senders.stream().map(SimplePeer::getMessages).allMatch(List::isEmpty));
        Assertions.assertEquals(1, senders.stream()
                .map(SimplePeer::getMessages)
                .mapToInt(List::size)
                .sum());

        Message message = senders.stream()
                .map(SimplePeer::getMessages)
                .filter(m -> !m.isEmpty())
                .findFirst()
                .get()
                .get(0);

        Assertions.assertEquals(MessageType.BLOCK_HEADERS_REQUEST_MESSAGE, message.getMessageType());

        BlockHeadersRequestMessage request = (BlockHeadersRequestMessage) message;

        Assertions.assertEquals(status.getBestBlockHash(), request.getHash());
    }

    @Test
    void processStatusWithPeerWithSameDifficulty() {
        final NetBlockStore store = new NetBlockStore();
        Blockchain blockchain = new BlockChainBuilder().ofSize(100);
        SimplePeer sender = new SimplePeer(new byte[] { 0x01 });
        byte[] hash = TestUtils.generateBytes("hash",32);
        byte[] parentHash = TestUtils.generateBytes("parentHash",32);

        Status status = new Status(blockchain.getStatus().getBestBlockNumber(), hash, parentHash, blockchain.getStatus().getTotalDifficulty());

        BlockNodeInformation nodeInformation = new BlockNodeInformation();
        TestSystemProperties config = new TestSystemProperties();
        BlockSyncService blockSyncService = new BlockSyncService(config, store, blockchain, nodeInformation, SyncConfiguration.IMMEDIATE_FOR_TESTING, DummyBlockValidator.VALID_RESULT_INSTANCE);

        BlockStore blockStore = mock(BlockStore.class);
        Genesis genesisBlock = mock(Genesis.class);
        when(blockStore.getMinNumber()).thenReturn(0L);

        SyncProcessor processor = new SyncProcessor(
                blockchain, blockStore, mock(ConsensusValidationMainchainView.class), blockSyncService,
                SyncConfiguration.IMMEDIATE_FOR_TESTING, blockFactory,
                new ProofOfWorkRule(config).setFallbackMiningEnabled(false),
                new SyncBlockValidatorRule(
                        new BlockUnclesHashValidationRule(), new BlockRootValidationRule(config.getActivationConfig())
                ),
                DIFFICULTY_CALCULATOR, new PeersInformation(getChannelManager(), SyncConfiguration.IMMEDIATE_FOR_TESTING, blockchain, RskMockFactory.getPeerScoringManager()),
                genesisBlock,
                mock(EthereumListener.class));

        processor.processStatus(sender, status);

        Assertions.assertEquals(1, processor.getPeersCount());
        Assertions.assertEquals(0, processor.getNoAdvancedPeers());

        Assertions.assertTrue(sender.getMessages().isEmpty());

        // is null when we're not syncing
        Assertions.assertEquals(0, processor.getExpectedResponses().size());
        Assertions.assertFalse(processor.isSyncing());
    }

    @Test
    void sendSkeletonRequest() {
        Blockchain blockchain = new BlockChainBuilder().ofSize(100);
        SimplePeer sender = new SimplePeer(new byte[] { 0x01 });
        final ChannelManager channelManager = mock(ChannelManager.class);
        Peer channel = mock(Peer.class);
        when(channel.getPeerNodeID()).thenReturn(sender.getPeerNodeID());
        when(channelManager.getActivePeers()).thenReturn(Collections.singletonList(channel));
        SyncProcessor processor = new SyncProcessor(
                blockchain, mock(org.ethereum.db.BlockStore.class), mock(ConsensusValidationMainchainView.class), null,
                SyncConfiguration.IMMEDIATE_FOR_TESTING, blockFactory,
                new ProofOfWorkRule(config).setFallbackMiningEnabled(false),
                new SyncBlockValidatorRule(
                        new BlockUnclesHashValidationRule(), new BlockRootValidationRule(config.getActivationConfig())
                ),
                DIFFICULTY_CALCULATOR, new PeersInformation(channelManager, SyncConfiguration.IMMEDIATE_FOR_TESTING, blockchain, RskMockFactory.getPeerScoringManager()),
                mock(Genesis.class),
                mock(EthereumListener.class));

        processor.sendSkeletonRequest(sender, 0);

        Assertions.assertFalse(sender.getMessages().isEmpty());
        Message message = sender.getMessages().get(0);
        Assertions.assertEquals(MessageType.SKELETON_REQUEST_MESSAGE, message.getMessageType());

        SkeletonRequestMessage request = (SkeletonRequestMessage) message;

        Assertions.assertNotEquals(0, request.getId());
        Assertions.assertEquals(0, request.getStartNumber());

        Assertions.assertEquals(1, processor.getExpectedResponses().size());
    }

    @Test
    void sendBlockHashRequest() {
        Blockchain blockchain = new BlockChainBuilder().ofSize(0);

        SimplePeer sender = new SimplePeer(new byte[] { 0x01 });
        final ChannelManager channelManager = mock(ChannelManager.class);
        Peer channel = mock(Peer.class);
        when(channel.getPeerNodeID()).thenReturn(sender.getPeerNodeID());
        when(channelManager.getActivePeers()).thenReturn(Collections.singletonList(channel));

        SyncProcessor processor = new SyncProcessor(
                blockchain, mock(org.ethereum.db.BlockStore.class), mock(ConsensusValidationMainchainView.class), null,
                SyncConfiguration.IMMEDIATE_FOR_TESTING, blockFactory,
                new ProofOfWorkRule(config).setFallbackMiningEnabled(false),
                new SyncBlockValidatorRule(
                        new BlockUnclesHashValidationRule(), new BlockRootValidationRule(config.getActivationConfig())
                ),
                DIFFICULTY_CALCULATOR, new PeersInformation(channelManager, SyncConfiguration.IMMEDIATE_FOR_TESTING, blockchain, RskMockFactory.getPeerScoringManager()),
                mock(Genesis.class),
                mock(EthereumListener.class));

        processor.sendBlockHashRequest(sender, 100);


        Assertions.assertFalse(sender.getMessages().isEmpty());
        Message message = sender.getMessages().get(0);
        Assertions.assertEquals(MessageType.BLOCK_HASH_REQUEST_MESSAGE, message.getMessageType());

        BlockHashRequestMessage request = (BlockHashRequestMessage) message;

        Assertions.assertNotEquals(0, request.getId());
        Assertions.assertEquals(100, request.getHeight());

        Assertions.assertEquals(1, processor.getExpectedResponses().size());
    }

    @Test
    void processBlockHashResponseWithUnknownHash() {
        Blockchain blockchain = new BlockChainBuilder().ofSize(0);
        SimplePeer sender = new SimplePeer(new byte[] { 0x01 });

        SyncProcessor processor = new SyncProcessor(
                blockchain, mock(org.ethereum.db.BlockStore.class), mock(ConsensusValidationMainchainView.class), null,
                SyncConfiguration.IMMEDIATE_FOR_TESTING, blockFactory,
                new ProofOfWorkRule(config).setFallbackMiningEnabled(false),
                new SyncBlockValidatorRule(
                        new BlockUnclesHashValidationRule(), new BlockRootValidationRule(config.getActivationConfig())
                ),
                DIFFICULTY_CALCULATOR, new PeersInformation(getChannelManager(), SyncConfiguration.IMMEDIATE_FOR_TESTING, blockchain, RskMockFactory.getPeerScoringManager()),
                mock(Genesis.class),
                mock(EthereumListener.class));

        Assertions.assertThrows(Exception.class, () -> processor.processStatus(sender, new Status(100, null)));
    }

    @Test
    void processBlockHeadersResponseWithEmptyList() {
        Blockchain blockchain = new BlockChainBuilder().ofSize(0);
        SimplePeer sender = new SimplePeer(new byte[] { 0x01 });
        SyncConfiguration syncConfiguration = SyncConfiguration.IMMEDIATE_FOR_TESTING;
        TestSystemProperties config = new TestSystemProperties();
        BlockSyncService blockSyncService = new BlockSyncService(config, new NetBlockStore(), blockchain, new BlockNodeInformation(), syncConfiguration, DummyBlockValidator.VALID_RESULT_INSTANCE);
        SyncProcessor processor = new SyncProcessor(
                blockchain, mock(org.ethereum.db.BlockStore.class), mock(ConsensusValidationMainchainView.class), blockSyncService,
                syncConfiguration, blockFactory,
                new ProofOfWorkRule(config).setFallbackMiningEnabled(false),
                new SyncBlockValidatorRule(
                        new BlockUnclesHashValidationRule(), new BlockRootValidationRule(config.getActivationConfig())
                ),
                DIFFICULTY_CALCULATOR, new PeersInformation(getChannelManager(), syncConfiguration, blockchain, RskMockFactory.getPeerScoringManager()),
                mock(Genesis.class),
                mock(EthereumListener.class));

        List<BlockHeader> headers = new ArrayList<>();

        BlockHeadersResponseMessage response = new BlockHeadersResponseMessage(3135465432132L, headers);
        processor.registerExpectedMessage(response);
        processor.processBlockHeadersResponse(sender, response);
        Assertions.assertEquals(0, sender.getMessages().size());
        Assertions.assertEquals(0, processor.getExpectedResponses().size());
    }

    @Test
    void processBlockHeadersResponseRejectsNonSolicitedMessages() {
        Blockchain blockchain = new BlockChainBuilder().ofSize(3);
        Block block = blockchain.getBlockByNumber(2);
        SimplePeer sender = new SimplePeer(new byte[] { 0x01 });

        SyncConfiguration syncConfiguration = SyncConfiguration.IMMEDIATE_FOR_TESTING;
        TestSystemProperties config = new TestSystemProperties();
        BlockSyncService blockSyncService = new BlockSyncService(config, new NetBlockStore(), blockchain, new BlockNodeInformation(), syncConfiguration, DummyBlockValidator.VALID_RESULT_INSTANCE);
        SyncProcessor processor = new SyncProcessor(
                blockchain, mock(org.ethereum.db.BlockStore.class), mock(ConsensusValidationMainchainView.class), blockSyncService,
                syncConfiguration, blockFactory,
                new ProofOfWorkRule(config).setFallbackMiningEnabled(false),
                new SyncBlockValidatorRule(
                        new BlockUnclesHashValidationRule(), new BlockRootValidationRule(config.getActivationConfig())
                ),
                DIFFICULTY_CALCULATOR, new PeersInformation(getChannelManager(), syncConfiguration, blockchain, RskMockFactory.getPeerScoringManager()),
                mock(Genesis.class),
                mock(EthereumListener.class));

        List<BlockHeader> headers = new ArrayList<>();
        headers.add(block.getHeader());
        BlockHeadersResponseMessage response = new BlockHeadersResponseMessage(TestUtils.generateLong("rejectResponse"), headers);
        processor.registerExpectedMessage(response);

        processor.processBlockHeadersResponse(sender, response);
        Assertions.assertEquals(0, sender.getMessages().size());
        Assertions.assertEquals(0, processor.getExpectedResponses().size());
    }

    @Test
    void processBlockHeadersResponseWithManyHeadersMissingFirstParent() {
        Blockchain blockchain = new BlockChainBuilder().ofSize(0);
        Blockchain otherBlockchain = new BlockChainBuilder().ofSize(10, true);
        SimplePeer sender = new SimplePeer(new byte[] { 0x01 });

        SyncConfiguration syncConfiguration = SyncConfiguration.IMMEDIATE_FOR_TESTING;
        TestSystemProperties config = new TestSystemProperties();
        BlockSyncService blockSyncService = new BlockSyncService(config, new NetBlockStore(), blockchain, new BlockNodeInformation(), syncConfiguration, DummyBlockValidator.VALID_RESULT_INSTANCE);
        SyncProcessor processor = new SyncProcessor(
                blockchain, mock(org.ethereum.db.BlockStore.class), mock(ConsensusValidationMainchainView.class), blockSyncService,
                syncConfiguration, blockFactory,
                new ProofOfWorkRule(config).setFallbackMiningEnabled(false),
                new SyncBlockValidatorRule(
                        new BlockUnclesHashValidationRule(), new BlockRootValidationRule(config.getActivationConfig())
                ),
                DIFFICULTY_CALCULATOR, new PeersInformation(getChannelManager(), syncConfiguration, blockchain, RskMockFactory.getPeerScoringManager()),
                mock(Genesis.class),
                mock(EthereumListener.class));

        List<BlockHeader> headers = new ArrayList<>();

        for (int k = 10; k >= 2; k--)
            headers.add(otherBlockchain.getBlockByNumber(k).getHeader());

        BlockHeadersResponseMessage response = new BlockHeadersResponseMessage(TestUtils.generateLong("response"), headers);
        processor.registerExpectedMessage(response);

        processor.processBlockHeadersResponse(sender, response);
        Assertions.assertEquals(0, sender.getMessages().size());
        Assertions.assertEquals(0, processor.getExpectedResponses().size());
    }

    @Test
    void processBlockHeadersResponseWithOneExistingHeader() {
        Blockchain blockchain = new BlockChainBuilder().ofSize(3);
        Block block = blockchain.getBlockByNumber(2);
        SimplePeer sender = new SimplePeer(new byte[] { 0x01 });

        SyncConfiguration syncConfiguration = SyncConfiguration.IMMEDIATE_FOR_TESTING;
        TestSystemProperties config = new TestSystemProperties();
        BlockSyncService blockSyncService = new BlockSyncService(config, new NetBlockStore(), blockchain, new BlockNodeInformation(), syncConfiguration, DummyBlockValidator.VALID_RESULT_INSTANCE);
        SyncProcessor processor = new SyncProcessor(
                blockchain, mock(org.ethereum.db.BlockStore.class), mock(ConsensusValidationMainchainView.class), blockSyncService,
                syncConfiguration, blockFactory,
                new ProofOfWorkRule(config).setFallbackMiningEnabled(false),
                new SyncBlockValidatorRule(
                        new BlockUnclesHashValidationRule(), new BlockRootValidationRule(config.getActivationConfig())
                ),
                DIFFICULTY_CALCULATOR, new PeersInformation(getChannelManager(), syncConfiguration, blockchain, RskMockFactory.getPeerScoringManager()),
                mock(Genesis.class),
                mock(EthereumListener.class));

        List<BlockHeader> headers = new ArrayList<>();
        headers.add(block.getHeader());
        BlockHeadersResponseMessage response = new BlockHeadersResponseMessage(TestUtils.generateLong("ResponseWithOneExistingHeader"), headers);
        processor.registerExpectedMessage(response);

        processor.processBlockHeadersResponse(sender, response);
        Assertions.assertEquals(0, sender.getMessages().size());
        Assertions.assertEquals(0, processor.getExpectedResponses().size());
    }

    @Test
    void processBodyResponseRejectsNonSolicitedMessages() {
        Blockchain blockchain = new BlockChainBuilder().ofSize(3);
        SimplePeer sender = new SimplePeer(new byte[] { 0x01 });

        SyncConfiguration syncConfiguration = SyncConfiguration.IMMEDIATE_FOR_TESTING;
        TestSystemProperties config = new TestSystemProperties();
        BlockSyncService blockSyncService = new BlockSyncService(config, new NetBlockStore(), blockchain, new BlockNodeInformation(), syncConfiguration, DummyBlockValidator.VALID_RESULT_INSTANCE);
        SyncProcessor processor = new SyncProcessor(
                blockchain, mock(org.ethereum.db.BlockStore.class), mock(ConsensusValidationMainchainView.class), blockSyncService,
                syncConfiguration, blockFactory,
                new ProofOfWorkRule(config).setFallbackMiningEnabled(false),
                new SyncBlockValidatorRule(
                        new BlockUnclesHashValidationRule(), new BlockRootValidationRule(config.getActivationConfig())
                ),
                DIFFICULTY_CALCULATOR, new PeersInformation(getChannelManager(), syncConfiguration, blockchain, RskMockFactory.getPeerScoringManager()),
                mock(Genesis.class),
                mock(EthereumListener.class));

        BodyResponseMessage response = new BodyResponseMessage(TestUtils.generateLong("response"), null, null, null);
        processor.registerExpectedMessage(response);

        processor.processBodyResponse(sender, response);
        Assertions.assertTrue(sender.getMessages().isEmpty());
        Assertions.assertTrue(processor.getExpectedResponses().isEmpty());
    }

    void testProcessBodyResponseAddsToBlockchain(TestSystemProperties config) {
        final NetBlockStore store = new NetBlockStore();
        Blockchain blockchain = new BlockChainBuilder().setConfig(config).ofSize(10, new BlockGenerator(config.getNetworkConstants(), config.getActivationConfig()));

        SimplePeer sender = new SimplePeer(new byte[] { 0x01 });

        Assertions.assertEquals(10, blockchain.getBestBlock().getNumber());

        Block block = new BlockGenerator(config.getNetworkConstants(), config.getActivationConfig()).createChildBlock(blockchain.getBlockByNumber(10));

        Assertions.assertEquals(11, block.getNumber());
        Assertions.assertArrayEquals(blockchain.getBestBlockHash(), block.getParentHash().getBytes());

        BlockNodeInformation nodeInformation = new BlockNodeInformation();
        BlockSyncService blockSyncService = new BlockSyncService(config, store, blockchain, nodeInformation, SyncConfiguration.IMMEDIATE_FOR_TESTING, DummyBlockValidator.VALID_RESULT_INSTANCE);

        SyncProcessor processor = new SyncProcessor(
                blockchain, mock(org.ethereum.db.BlockStore.class), mock(ConsensusValidationMainchainView.class), blockSyncService,
                SyncConfiguration.IMMEDIATE_FOR_TESTING, blockFactory,
                new ProofOfWorkRule(config).setFallbackMiningEnabled(false),
                new SyncBlockValidatorRule(
                        new BlockUnclesHashValidationRule(), new BlockRootValidationRule(config.getActivationConfig())
                ),
                DIFFICULTY_CALCULATOR, new PeersInformation(getChannelManager(), SyncConfiguration.IMMEDIATE_FOR_TESTING, blockchain, RskMockFactory.getPeerScoringManager()),
                mock(Genesis.class),
                mock(EthereumListener.class));
        List<Transaction> transactions = blockchain.getBestBlock().getTransactionsList();
        List<BlockHeader> uncles = blockchain.getBestBlock().getUncleList();
        BlockHeaderExtension extension = blockchain.getBestBlock().getHeader().getExtension();
        Deque<BlockHeader> headerStack = new ArrayDeque<>();
        headerStack.add(block.getHeader());
        List<Deque<BlockHeader>> headers = new ArrayList<>();
        headers.add(headerStack);

        List<BlockIdentifier> bids = new ArrayList<>();
        bids.add(new BlockIdentifier(blockchain.getBlockByNumber(0).getHash().getBytes(), 0));
        bids.add(new BlockIdentifier(block.getHash().getBytes(), block.getNumber()));

        processor.startDownloadingBodies(headers, Collections.singletonMap(sender, bids), sender);
        BodyRequestMessage request = (BodyRequestMessage) sender.getMessages().get(0);
        BodyResponseMessage response = new BodyResponseMessage(request.getId(), transactions, uncles, extension);

        processor.processBodyResponse(sender, response);

        Assertions.assertEquals(11, blockchain.getBestBlock().getNumber());
        Assertions.assertArrayEquals(block.getHash().getBytes(), blockchain.getBestBlockHash());
        Assertions.assertTrue(processor.getExpectedResponses().isEmpty());
    }

    @Test
    void processBodyResponseAddsToBlockchain() {
        testProcessBodyResponseAddsToBlockchain(new TestSystemProperties());
    }

    @Test
    void processBodyResponseAddsToBlockchainWithoutFingerroot500() {
        testProcessBodyResponseAddsToBlockchain(new TestSystemProperties(rawConfig ->
                rawConfig.withValue("blockchain.config.hardforkActivationHeights.fingerroot500", ConfigValueFactory.fromAnyRef(-1))
        ));
    }

    @Test
    void doesntProcessInvalidBodyResponse() {
        final NetBlockStore store = new NetBlockStore();
        Blockchain blockchain = new BlockChainBuilder().ofSize(10);
        SimplePeer sender = new SimplePeer(new byte[] { 0x01 });

        Assertions.assertEquals(10, blockchain.getBestBlock().getNumber());

        Block block = new BlockGenerator().createChildBlock(blockchain.getBlockByNumber(10));

        Assertions.assertEquals(11, block.getNumber());
        Assertions.assertArrayEquals(blockchain.getBestBlockHash(), block.getParentHash().getBytes());

        BlockNodeInformation nodeInformation = new BlockNodeInformation();
        TestSystemProperties config = new TestSystemProperties();
        BlockSyncService blockSyncService = new BlockSyncService(config, store, blockchain, nodeInformation, SyncConfiguration.IMMEDIATE_FOR_TESTING, DummyBlockValidator.VALID_RESULT_INSTANCE);
        final EthereumListener listener = mock(EthereumListener.class);

        SyncProcessor processor = new SyncProcessor(
                blockchain, mock(org.ethereum.db.BlockStore.class), mock(ConsensusValidationMainchainView.class), blockSyncService,
                SyncConfiguration.IMMEDIATE_FOR_TESTING, blockFactory,
                new ProofOfWorkRule(config).setFallbackMiningEnabled(false),
                new SyncBlockValidatorRule(
                        new BlockUnclesHashValidationRule(), new BlockRootValidationRule(config.getActivationConfig())
                ),
                DIFFICULTY_CALCULATOR, new PeersInformation(getChannelManager(), SyncConfiguration.IMMEDIATE_FOR_TESTING, blockchain, RskMockFactory.getPeerScoringManager()),
                mock(Genesis.class),
                listener);
        List<BlockHeader> uncles = blockchain.getBestBlock().getUncleList();
        BlockHeaderExtension extension = blockchain.getBestBlock().getHeader().getExtension();
        Account senderAccount = createAccount("sender");
        Account receiverAccount = createAccount("receiver");
        Transaction tx = createTransaction(senderAccount, receiverAccount, BigInteger.valueOf(1000000), BigInteger.ZERO);
        List<Transaction> txs = new ArrayList<>();
        txs.add(tx);

        Deque<BlockHeader> headerStack = new ArrayDeque<>();
        headerStack.add(block.getHeader());
        List<Deque<BlockHeader>> headers = new ArrayList<>();
        headers.add(headerStack);

        List<BlockIdentifier> bids = new ArrayList<>();
        bids.add(new BlockIdentifier(blockchain.getBlockByNumber(0).getHash().getBytes(), 0));
        bids.add(new BlockIdentifier(block.getHash().getBytes(), block.getNumber()));

        processor.startDownloadingBodies(headers, Collections.singletonMap(sender, bids), sender);
        BodyRequestMessage request = (BodyRequestMessage) sender.getMessages().get(0);
        BodyResponseMessage response = new BodyResponseMessage(request.getId(), txs, uncles, extension);
        processor.processBodyResponse(sender, response);

        Assertions.assertEquals(10, blockchain.getBestBlock().getNumber());
        Assertions.assertNotEquals(block.getNumber(), blockchain.getBestBlock().getNumber());
        // if an unexpected body arrives then stops syncing
        Assertions.assertFalse(processor.isSyncing());
    }

    @Test
    void doesntProcessUnexpectedBodyResponse() {
        final NetBlockStore store = new NetBlockStore();
        Blockchain blockchain = new BlockChainBuilder().ofSize(10);
        SimplePeer sender = new SimplePeer(new byte[]{0x01});

        Assertions.assertEquals(10, blockchain.getBestBlock().getNumber());

        Block block = new BlockGenerator().createChildBlock(blockchain.getBlockByNumber(10));

        Blockchain extended = BlockChainBuilder.copy(blockchain);
        extended.tryToConnect(block);

        Assertions.assertEquals(11, block.getNumber());
        Assertions.assertArrayEquals(blockchain.getBestBlockHash(), block.getParentHash().getBytes());

        BlockNodeInformation nodeInformation = new BlockNodeInformation();
        TestSystemProperties config = new TestSystemProperties();
        BlockSyncService blockSyncService = new BlockSyncService(config, store, blockchain, nodeInformation, SyncConfiguration.IMMEDIATE_FOR_TESTING, DummyBlockValidator.VALID_RESULT_INSTANCE);

        SyncProcessor processor = new SyncProcessor(
                blockchain, mock(org.ethereum.db.BlockStore.class), mock(ConsensusValidationMainchainView.class), blockSyncService,
                SyncConfiguration.IMMEDIATE_FOR_TESTING, blockFactory,
                new ProofOfWorkRule(config).setFallbackMiningEnabled(false),
                new SyncBlockValidatorRule(
                        new BlockUnclesHashValidationRule(), new BlockRootValidationRule(config.getActivationConfig())
                ),
                DIFFICULTY_CALCULATOR, new PeersInformation(getChannelManager(), SyncConfiguration.IMMEDIATE_FOR_TESTING, blockchain, RskMockFactory.getPeerScoringManager()),
                mock(Genesis.class),
                mock(EthereumListener.class));
        List<Transaction> transactions = blockchain.getBestBlock().getTransactionsList();
        List<BlockHeader> uncles = blockchain.getBestBlock().getUncleList();
        BlockHeaderExtension extension = blockchain.getBestBlock().getHeader().getExtension();
        long lastRequestId = TestUtils.generateLong("lastRequestId");
        BodyResponseMessage response = new BodyResponseMessage(lastRequestId, transactions, uncles, extension);
        processor.registerExpectedMessage(response);

        Deque<BlockHeader> headerStack = new ArrayDeque<>();
        headerStack.add(block.getHeader());
        List<Deque<BlockHeader>> headers = new ArrayList<>();
        headers.add(headerStack);

        int connectionPoint = 10;
        int step = 192;
        int linkCount = 1;
        processor.startDownloadingBodies(headers,
                Collections.singletonMap(sender,
                        buildSkeleton(extended, connectionPoint, step, linkCount)), sender);

        processor.processBodyResponse(sender, response);

        Assertions.assertEquals(10, blockchain.getBestBlock().getNumber());
        Assertions.assertNotEquals(block.getNumber(), blockchain.getBestBlock().getNumber());
        // if an invalid body arrives then stops syncing
        Assertions.assertFalse(processor.isSyncing());
    }

    @Test
    void processBodyResponseWithTransactionAddsToBlockchain() {
        Account senderAccount = createAccount("sender");
        Account receiverAccount = createAccount("receiver");

        Map<RskAddress, AccountState> accounts = new HashMap<>();
        accounts.put(senderAccount.getAddress(), new AccountState(BigInteger.ZERO, Coin.valueOf(20000000)));
        accounts.put(receiverAccount.getAddress(), new AccountState(BigInteger.ZERO, Coin.ZERO));

        final NetBlockStore store = new NetBlockStore();
        BlockChainBuilder blockChainBuilder = new BlockChainBuilder();
        Blockchain blockchain = blockChainBuilder.ofSize(0, false, accounts);

        Block genesis = blockchain.getBestBlock();
        SimplePeer sender = new SimplePeer(new byte[] { 0x01 });

        Assertions.assertEquals(0, blockchain.getBestBlock().getNumber());

        List<Transaction> txs = Collections.singletonList(
                createTransaction(senderAccount, receiverAccount, BigInteger.valueOf(1000000), BigInteger.ZERO)
        );

        Block block = new BlockGenerator().createChildBlock(genesis, txs, blockChainBuilder.getRepository().getRoot());

        SignatureCache signatureCache = new BlockTxSignatureCache(new ReceivedTxSignatureCache());

        StateRootHandler stateRootHandler = new StateRootHandler(config.getActivationConfig(), new StateRootsStoreImpl(new HashMapDB()));
        BridgeSupportFactory bridgeSupportFactory = new BridgeSupportFactory(
                new RepositoryBtcBlockStoreWithCache.Factory(config.getNetworkConstants().getBridgeConstants().getBtcParams()),
                config.getNetworkConstants().getBridgeConstants(),
                config.getActivationConfig(), signatureCache);

        BlockExecutor blockExecutor = new BlockExecutor(
                new RepositoryLocator(blockChainBuilder.getTrieStore(), stateRootHandler),
                new TransactionExecutorFactory(
                        config,
                        blockChainBuilder.getBlockStore(),
                        null,
                        blockFactory,
                        new ProgramInvokeFactoryImpl(),
                        new PrecompiledContracts(config, bridgeSupportFactory, signatureCache),
                        new BlockTxSignatureCache(new ReceivedTxSignatureCache())
                ),
                config);
        Assertions.assertEquals(1, block.getTransactionsList().size());
        blockExecutor.executeAndFillAll(block, genesis.getHeader());
        Assertions.assertEquals(21000, block.getFeesPaidToMiner().asBigInteger().intValueExact());
        Assertions.assertEquals(1, block.getTransactionsList().size());

        Assertions.assertEquals(1, block.getNumber());
        Assertions.assertArrayEquals(blockchain.getBestBlockHash(), block.getParentHash().getBytes());

        BlockNodeInformation nodeInformation = new BlockNodeInformation();
        TestSystemProperties config = new TestSystemProperties();
        BlockSyncService blockSyncService = new BlockSyncService(config, store, blockchain, nodeInformation, SyncConfiguration.IMMEDIATE_FOR_TESTING, DummyBlockValidator.VALID_RESULT_INSTANCE);

        SyncProcessor processor = new SyncProcessor(
                blockchain, mock(org.ethereum.db.BlockStore.class), mock(ConsensusValidationMainchainView.class), blockSyncService,
                SyncConfiguration.IMMEDIATE_FOR_TESTING, blockFactory,
                new ProofOfWorkRule(config).setFallbackMiningEnabled(false),
                new SyncBlockValidatorRule(
                        new BlockUnclesHashValidationRule(), new BlockRootValidationRule(config.getActivationConfig())
                ),
                DIFFICULTY_CALCULATOR, new PeersInformation(getChannelManager(), SyncConfiguration.IMMEDIATE_FOR_TESTING, blockchain, RskMockFactory.getPeerScoringManager()),
                mock(Genesis.class),
                mock(EthereumListener.class));
        List<Transaction> transactions = block.getTransactionsList();
        List<BlockHeader> uncles = block.getUncleList();
        BlockHeaderExtension extension = block.getHeader().getExtension();
        Deque<BlockHeader> headerStack = new ArrayDeque<>();
        headerStack.add(block.getHeader());
        List<Deque<BlockHeader>> headers = new ArrayList<>();
        headers.add(headerStack);

        List<BlockIdentifier> bids = new ArrayList<>();
        bids.add(new BlockIdentifier(blockchain.getBlockByNumber(0).getHash().getBytes(), 0));
        bids.add(new BlockIdentifier(block.getHash().getBytes(), block.getNumber()));

        processor.startDownloadingBodies(headers, Collections.singletonMap(sender, bids), sender);
        BodyRequestMessage request = (BodyRequestMessage) sender.getMessages().get(0);
        BodyResponseMessage response = new BodyResponseMessage(request.getId(), transactions, uncles, extension);

        processor.processBodyResponse(sender, response);

        Assertions.assertEquals(1, blockchain.getBestBlock().getNumber());
        Assertions.assertArrayEquals(block.getHash().getBytes(), blockchain.getBestBlockHash());
        Assertions.assertTrue(processor.getExpectedResponses().isEmpty());
    }

    @Test
    void processBlockResponseAddsToBlockchain() {
        final NetBlockStore store = new NetBlockStore();
        Blockchain blockchain = new BlockChainBuilder().ofSize(10);
        SimplePeer sender = new SimplePeer(new byte[] { 0x01 });

        Assertions.assertEquals(10, blockchain.getBestBlock().getNumber());

        Block block = new BlockGenerator().createChildBlock(blockchain.getBlockByNumber(10));

        Assertions.assertEquals(11, block.getNumber());
        Assertions.assertArrayEquals(blockchain.getBestBlockHash(), block.getParentHash().getBytes());

        BlockNodeInformation nodeInformation = new BlockNodeInformation();
        TestSystemProperties config = new TestSystemProperties();
        BlockSyncService blockSyncService = new BlockSyncService(config, store, blockchain, nodeInformation, SyncConfiguration.IMMEDIATE_FOR_TESTING, DummyBlockValidator.VALID_RESULT_INSTANCE);

        SyncProcessor processor = new SyncProcessor(
                blockchain, mock(org.ethereum.db.BlockStore.class), mock(ConsensusValidationMainchainView.class), blockSyncService,
                SyncConfiguration.IMMEDIATE_FOR_TESTING, blockFactory,
                new ProofOfWorkRule(config).setFallbackMiningEnabled(false),
                new SyncBlockValidatorRule(
                        new BlockUnclesHashValidationRule(), new BlockRootValidationRule(config.getActivationConfig())
                ),
                DIFFICULTY_CALCULATOR, new PeersInformation(getChannelManager(), SyncConfiguration.IMMEDIATE_FOR_TESTING, blockchain, RskMockFactory.getPeerScoringManager()),
                mock(Genesis.class),
                mock(EthereumListener.class));
        BlockResponseMessage response = new BlockResponseMessage(TestUtils.generateLong("response"), block);
        processor.registerExpectedMessage(response);

        processor.processBlockResponse(sender, response);

        Assertions.assertEquals(11, blockchain.getBestBlock().getNumber());
        Assertions.assertArrayEquals(block.getHash().getBytes(), blockchain.getBestBlockHash());
        Assertions.assertTrue(processor.getExpectedResponses().isEmpty());
    }

    @Test
    void findConnectionPointBlockchainWithGenesisVsBlockchainWith100Blocks() {
        BlockChainBuilder builder = new BlockChainBuilder();
        Blockchain blockchain = builder.ofSize(0);
        Blockchain advancedBlockchain = new BlockChainBuilder().ofSize(100);

        SimplePeer sender = new SimplePeer(new byte[] { 0x01 });
        final ChannelManager channelManager = mock(ChannelManager.class);
        when(channelManager.getActivePeers()).thenReturn(Collections.singletonList(sender));

        NetBlockStore store = new NetBlockStore();
        BlockNodeInformation nodeInformation = new BlockNodeInformation();
        TestSystemProperties config = new TestSystemProperties();
        BlockSyncService blockSyncService = new BlockSyncService(config, store, blockchain, nodeInformation, SyncConfiguration.IMMEDIATE_FOR_TESTING, DummyBlockValidator.VALID_RESULT_INSTANCE);

        SyncProcessor processor = new SyncProcessor(
                blockchain, builder.getBlockStore(), mock(ConsensusValidationMainchainView.class), blockSyncService,
                SyncConfiguration.IMMEDIATE_FOR_TESTING, blockFactory, new DummyBlockValidationRule(),
                new SyncBlockValidatorRule(
                        new BlockUnclesHashValidationRule(), new BlockRootValidationRule(config.getActivationConfig())
                ),
                DIFFICULTY_CALCULATOR, new PeersInformation(channelManager, SyncConfiguration.IMMEDIATE_FOR_TESTING, blockchain, RskMockFactory.getPeerScoringManager()),
                mock(Genesis.class),
                mock(EthereumListener.class));

        processor.processStatus(sender, StatusUtils.fromBlockchain(advancedBlockchain));

        Assertions.assertFalse(sender.getMessages().isEmpty());
        List<Message> messages = sender.getMessages();
        BlockHeadersRequestMessage requestMessage = (BlockHeadersRequestMessage) messages.get(0);
        processor.processBlockHeadersResponse(sender, new BlockHeadersResponseMessage(requestMessage.getId(), Collections.singletonList(advancedBlockchain.getBestBlock().getHeader())));

        Assertions.assertEquals(2, messages.size());

        Message message = messages.get(messages.size() - 1);

        Assertions.assertEquals(MessageType.SKELETON_REQUEST_MESSAGE, message.getMessageType());

        SkeletonRequestMessage request = (SkeletonRequestMessage) message;

        Assertions.assertEquals(0, request.getStartNumber());
        Assertions.assertEquals(1, processor.getExpectedResponses().size());
    }

    @Test
    void findConnectionPointBlockchainWith30BlocksVsBlockchainWith100Blocks() {
        BlockChainBuilder builder = new BlockChainBuilder();
        Blockchain blockchain = builder.ofSize(30);
        org.ethereum.db.BlockStore blockStore = builder.getBlockStore();
        Blockchain advancedBlockchain = BlockChainBuilder.copyAndExtend(blockchain, 70);

        SimplePeer sender = new SimplePeer(new byte[] { 0x01 });
        final ChannelManager channelManager = mock(ChannelManager.class);
        when(channelManager.getActivePeers()).thenReturn(Collections.singletonList(sender));

        NetBlockStore store = new NetBlockStore();
        BlockNodeInformation nodeInformation = new BlockNodeInformation();
        TestSystemProperties config = new TestSystemProperties();
        BlockSyncService blockSyncService = new BlockSyncService(config, store, blockchain, nodeInformation, SyncConfiguration.IMMEDIATE_FOR_TESTING, DummyBlockValidator.VALID_RESULT_INSTANCE);

        SyncProcessor processor = new SyncProcessor(
                blockchain, blockStore, mock(ConsensusValidationMainchainView.class), blockSyncService,
                SyncConfiguration.IMMEDIATE_FOR_TESTING, blockFactory, new DummyBlockValidationRule(),
                new SyncBlockValidatorRule(
                        new BlockUnclesHashValidationRule(), new BlockRootValidationRule(config.getActivationConfig())
                ),
                DIFFICULTY_CALCULATOR, new PeersInformation(channelManager, SyncConfiguration.IMMEDIATE_FOR_TESTING, blockchain, RskMockFactory.getPeerScoringManager()),
                mock(Genesis.class),
                mock(EthereumListener.class));

        Status status = StatusUtils.fromBlockchain(advancedBlockchain);
        processor.processStatus(sender, status);

        List<Message> messages = sender.getMessages();
        BlockHeadersRequestMessage requestMessage = (BlockHeadersRequestMessage) messages.get(0);
        processor.processBlockHeadersResponse(sender, new BlockHeadersResponseMessage(requestMessage.getId(), Collections.singletonList(advancedBlockchain.getBestBlock().getHeader())));

        BlockHashRequestMessage tipProbe = (BlockHashRequestMessage) messages.get(1);
        Assertions.assertEquals(30, tipProbe.getHeight());
        processor.processBlockHashResponse(sender, new BlockHashResponseMessage(tipProbe.getId(), advancedBlockchain.getBlockByNumber(30).getHash().getBytes()));
        Assertions.assertEquals(3, messages.size());

        Message message = messages.get(messages.size() - 1);

        Assertions.assertEquals(MessageType.SKELETON_REQUEST_MESSAGE, message.getMessageType());

        SkeletonRequestMessage request = (SkeletonRequestMessage)message;

        Assertions.assertEquals(30, request.getStartNumber());
        Assertions.assertEquals(1, processor.getExpectedResponses().size());
    }

    @Test
    void forwardPhasesShareOneBudgetAndOnlyTheRequestedPeerCanCompleteEachRequest() {
        BlockChainBuilder builder = new BlockChainBuilder();
        Blockchain local = builder.ofSize(1);
        Blockchain remote = BlockChainBuilder.copyAndExtend(local, 2);
        SimplePeer selected = new SimplePeer(new byte[]{1});
        SimplePeer other = new SimplePeer(new byte[]{2});
        SyncConfiguration syncConfig = SyncConfiguration.IMMEDIATE_FOR_TESTING;
        ChannelManager channels = mock(ChannelManager.class);
        when(channels.getActivePeers()).thenReturn(List.of(selected));
        AtomicLong nanos = new AtomicLong();
        PeersInformation peers = new PeersInformation(channels, syncConfig, local, getPeerScoringManager(), nanos::get);
        for (int i = 0; i < 845; i++) {
            Assertions.assertTrue(peers.tryAcquireRequest(selected));
        }
        BlockSyncService blocks = new BlockSyncService(config, new NetBlockStore(), local, new BlockNodeInformation(),
                syncConfig, DummyBlockValidator.VALID_RESULT_INSTANCE);
        SyncProcessor processor = new SyncProcessor(local, builder.getBlockStore(), mock(ConsensusValidationMainchainView.class),
                blocks, syncConfig, blockFactory, new DummyBlockValidationRule(), new SyncBlockValidatorRule(
                        new BlockUnclesHashValidationRule(), new BlockRootValidationRule(config.getActivationConfig())),
                DIFFICULTY_CALCULATOR, peers, mock(Genesis.class), mock(EthereumListener.class));

        processor.processStatus(selected, StatusUtils.fromBlockchain(remote));
        List<Message> sent = selected.getMessages();
        BlockHeadersRequestMessage best = (BlockHeadersRequestMessage) sent.get(0);
        BlockHeadersResponseMessage bestReply = new BlockHeadersResponseMessage(best.getId(), List.of(remote.getBestBlock().getHeader()));
        processor.processBlockHeadersResponse(other, bestReply);
        Assertions.assertEquals(Set.of(best.getId()), processor.getExpectedResponses().keySet());
        processor.processBlockHeadersResponse(selected, bestReply);

        BlockHashRequestMessage probe = (BlockHashRequestMessage) sent.get(1);
        BlockHashResponseMessage hash = new BlockHashResponseMessage(probe.getId(), local.getBestBlockHash());
        processor.processBlockHashResponse(other, hash);
        Assertions.assertEquals(Set.of(probe.getId()), processor.getExpectedResponses().keySet());
        processor.processBlockHashResponse(selected, hash);

        SkeletonRequestMessage skeleton = (SkeletonRequestMessage) sent.get(2);
        SkeletonResponseMessage links = new SkeletonResponseMessage(skeleton.getId(), List.of(
                new BlockIdentifier(remote.getBlockByNumber(0).getHash().getBytes(), 0),
                new BlockIdentifier(remote.getBestBlockHash(), 3)));
        processor.processSkeletonResponse(other, links);
        Assertions.assertEquals(Set.of(skeleton.getId()), processor.getExpectedResponses().keySet());
        processor.processSkeletonResponse(selected, links);

        BlockHeadersRequestMessage chunk = (BlockHeadersRequestMessage) sent.get(3);
        Block second = remote.getBlockByNumber(2);
        processor.processBlockHeadersResponse(selected, new BlockHeadersResponseMessage(chunk.getId(),
                List.of(remote.getBestBlock().getHeader(), second.getHeader())));
        BodyRequestMessage body = (BodyRequestMessage) sent.get(4);
        BodyResponseMessage bodyReply = new BodyResponseMessage(body.getId(), second.getTransactionsList(),
                second.getUncleList(), second.getHeader().getExtension());
        processor.processBodyResponse(other, bodyReply);
        Assertions.assertEquals(Set.of(body.getId()), processor.getExpectedResponses().keySet());
        processor.processBodyResponse(selected, bodyReply);
        Assertions.assertEquals(2, local.getBestBlock().getNumber());
        Assertions.assertEquals(5, sent.size());
        Assertions.assertTrue(processor.getExpectedResponses().isEmpty());

        nanos.set(Duration.ofMinutes(1).toNanos());
        processor.onTimePassed(Duration.ofMinutes(1));
        Assertions.assertEquals(6, sent.size());
        BodyRequestMessage last = (BodyRequestMessage) sent.get(5);
        Block tip = remote.getBestBlock();
        processor.processBodyResponse(selected, new BodyResponseMessage(last.getId(), tip.getTransactionsList(),
                tip.getUncleList(), tip.getHeader().getExtension()));
        Assertions.assertEquals(tip.getHash(), local.getBestBlock().getHash());
        Assertions.assertTrue(processor.getExpectedResponses().isEmpty());
    }

    @Test
    void lateSkeletonRepliesBelongToThePhaseThatRequestedThem() {
        BlockChainBuilder builder = new BlockChainBuilder();
        Blockchain local = builder.ofSize(0);
        Blockchain remote = BlockChainBuilder.copyAndExtend(local, 2);
        SimplePeer selected = new SimplePeer(new byte[]{1});
        SimplePeer helper = new SimplePeer(new byte[]{2});
        ChannelManager channels = mock(ChannelManager.class);
        when(channels.getActivePeers()).thenReturn(List.of(selected, helper));
        SyncConfiguration syncConfig = new SyncConfiguration(1, 1, 30, 5, 5, 192, 1, 10, 0, false, false, 0);
        PeerScoringManager scoring = getPeerScoringManager();
        PeersInformation peers = new PeersInformation(channels, syncConfig, local, scoring);
        Status status = StatusUtils.fromBlockchain(remote);
        peers.registerPeer(helper, status);
        BlockSyncService blocks = new BlockSyncService(config, new NetBlockStore(), local, new BlockNodeInformation(),
                syncConfig, DummyBlockValidator.VALID_RESULT_INSTANCE);
        SyncProcessor processor = new SyncProcessor(local, builder.getBlockStore(), mock(ConsensusValidationMainchainView.class),
                blocks, syncConfig, blockFactory, new DummyBlockValidationRule(), new SyncBlockValidatorRule(
                        new BlockUnclesHashValidationRule(), new BlockRootValidationRule(config.getActivationConfig())),
                DIFFICULTY_CALCULATOR, peers, mock(Genesis.class), mock(EthereumListener.class));

        processor.startDownloadingSkeleton(0, selected);
        SkeletonRequestMessage initial = (SkeletonRequestMessage) helper.getMessages().get(0);
        SkeletonRequestMessage fromSelected = (SkeletonRequestMessage) selected.getMessages().get(0);
        List<BlockIdentifier> links = buildSkeleton(remote, 0, 192, 1);
        processor.processSkeletonResponse(selected, new SkeletonResponseMessage(fromSelected.getId(), links));
        processor.onTimePassed(Duration.ofSeconds(2));
        BlockHeadersRequestMessage headers = (BlockHeadersRequestMessage) selected.getMessages().get(1);
        Block one = remote.getBlockByNumber(1);
        Block two = remote.getBlockByNumber(2);
        processor.processBlockHeadersResponse(selected, new BlockHeadersResponseMessage(headers.getId(), List.of(two.getHeader(), one.getHeader())));
        processor.processStatus(helper, status);
        SkeletonRequestMessage lookup = (SkeletonRequestMessage) helper.getMessages().get(1);
        processor.processSkeletonResponse(helper, new SkeletonResponseMessage(initial.getId(), links));
        Assertions.assertEquals(2, helper.getMessages().size());
        Assertions.assertTrue(processor.getExpectedResponses().containsKey(lookup.getId()));

        BodyRequestMessage firstBody = (BodyRequestMessage) selected.getMessages().get(2);
        processor.processBodyResponse(selected, new BodyResponseMessage(firstBody.getId(), one.getTransactionsList(),
                one.getUncleList(), one.getHeader().getExtension()));
        BodyRequestMessage lastBody = (BodyRequestMessage) selected.getMessages().get(3);
        processor.processBodyResponse(selected, new BodyResponseMessage(lastBody.getId(), two.getTransactionsList(),
                two.getUncleList(), two.getHeader().getExtension()));
        Assertions.assertEquals(two.getHash(), local.getBestBlock().getHash());
        Assertions.assertTrue(processor.getExpectedResponses().isEmpty());

        SkeletonResponseMessage late = new SkeletonResponseMessage(lookup.getId(), links);
        processor.processSkeletonResponse(selected, late);
        verify(scoring).recordEvent(eq(selected.getPeerNodeID()), any(), eq(EventType.UNEXPECTED_MESSAGE), anyString(), any());
        processor.processSkeletonResponse(helper, late);
        verify(scoring, never()).recordEvent(eq(helper.getPeerNodeID()), any(), eq(EventType.UNEXPECTED_MESSAGE), anyString(), any());
        processor.processSkeletonResponse(helper, late);
        verify(scoring).recordEvent(eq(helper.getPeerNodeID()), any(), eq(EventType.UNEXPECTED_MESSAGE), anyString(), any());
    }

    @Test
    void changedConnectionPointRestartsBeforeAnyBodiesAreRequested() {
        Blockchain local = new BlockChainBuilder().ofSize(0);
        SimplePeer peer = new SimplePeer(new byte[]{1});
        BlockHeader first = mock(BlockHeader.class);
        when(first.getNumber()).thenReturn(2L);
        when(first.getParentHash()).thenReturn(Keccak256.ZERO_HASH);
        ConsensusValidationMainchainView view = mock(ConsensusValidationMainchainView.class);
        SyncProcessor processor = new SyncProcessor(local, mock(BlockStore.class), view, mock(BlockSyncService.class),
                SyncConfiguration.DEFAULT, blockFactory, new DummyBlockValidationRule(), mock(SyncBlockValidatorRule.class),
                DIFFICULTY_CALCULATOR, new PeersInformation(getChannelManager(), SyncConfiguration.DEFAULT, local, getPeerScoringManager()),
                mock(Genesis.class), mock(EthereumListener.class));

        processor.startDownloadingBodies(List.of(new ArrayDeque<>(List.of(first))), Map.of(peer, List.of()), peer);

        Assertions.assertTrue(peer.getMessages().isEmpty());
        Assertions.assertInstanceOf(PeerAndModeDecidingSyncState.class, processor.getSyncState());
        verify(view).setPendingHeaders(Collections.emptyMap());
    }

    @Test
    void expiredPeerStatusDuringBestHeaderCheckRestartsSyncCleanly() {
        BlockChainBuilder builder = new BlockChainBuilder();
        Blockchain local = builder.ofSize(0);
        Blockchain remote = BlockChainBuilder.copyAndExtend(local, 2);
        SimplePeer peer = new SimplePeer(new byte[]{1});
        ChannelManager channels = mock(ChannelManager.class);
        when(channels.getActivePeers()).thenReturn(List.of(peer));
        PeerScoringManager scoring = getPeerScoringManager();
        PeersInformation peers = new PeersInformation(channels, SyncConfiguration.IMMEDIATE_FOR_TESTING, local, scoring);
        ConsensusValidationMainchainView view = mock(ConsensusValidationMainchainView.class);
        SyncProcessor processor = new SyncProcessor(local, builder.getBlockStore(), view, mock(BlockSyncService.class),
                SyncConfiguration.IMMEDIATE_FOR_TESTING, blockFactory, new DummyBlockValidationRule(), mock(SyncBlockValidatorRule.class),
                DIFFICULTY_CALCULATOR, peers, mock(Genesis.class), mock(EthereumListener.class));

        processor.processStatus(peer, StatusUtils.fromBlockchain(remote));
        BlockHeadersRequestMessage bestRequest = (BlockHeadersRequestMessage) peer.getMessages().get(0);
        // Simulate status expiry resetting the entry to a status-less SyncPeerStatus before the reply arrives.
        peers.registerPeer(peer);

        processor.processBlockHeadersResponse(peer, new BlockHeadersResponseMessage(
                bestRequest.getId(), List.of(remote.getBestBlock().getHeader())));

        Assertions.assertInstanceOf(PeerAndModeDecidingSyncState.class, processor.getSyncState());
        Assertions.assertEquals(1, peer.getMessages().size());
        verify(view).setPendingHeaders(Collections.emptyMap());
        verify(scoring, never()).recordEvent(any(), any(), any(), anyString(), any());
    }

    @Test
    void stopSyncingClearsPendingHeadersOnMainchainView() {
        Blockchain local = new BlockChainBuilder().ofSize(0);
        ConsensusValidationMainchainView view = mock(ConsensusValidationMainchainView.class);
        SyncProcessor processor = new SyncProcessor(local, mock(BlockStore.class), view, mock(BlockSyncService.class),
                SyncConfiguration.DEFAULT, blockFactory, new DummyBlockValidationRule(), mock(SyncBlockValidatorRule.class),
                DIFFICULTY_CALCULATOR, new PeersInformation(getChannelManager(), SyncConfiguration.DEFAULT, local, getPeerScoringManager()),
                mock(Genesis.class), mock(EthereumListener.class));

        processor.stopSyncing();

        verify(view).setPendingHeaders(Collections.emptyMap());
    }

    @Test
    void processSkeletonResponseWithTenBlockIdentifiers() {
        final NetBlockStore store = new NetBlockStore();
        Blockchain blockchain = new BlockChainBuilder().ofSize(0);
        BlockNodeInformation nodeInformation = new BlockNodeInformation();
        TestSystemProperties config = new TestSystemProperties();
        BlockSyncService blockSyncService = new BlockSyncService(config, store, blockchain, nodeInformation, SyncConfiguration.IMMEDIATE_FOR_TESTING, DummyBlockValidator.VALID_RESULT_INSTANCE);

        SimplePeer sender = new SimplePeer(new byte[] { 0x01 });
        final ChannelManager channelManager = mock(ChannelManager.class);
        Peer channel = mock(Peer.class);
        when(channel.getPeerNodeID()).thenReturn(sender.getPeerNodeID());
        when(channelManager.getActivePeers()).thenReturn(Collections.singletonList(channel));

        SyncProcessor processor = new SyncProcessor(
                blockchain, mock(org.ethereum.db.BlockStore.class), mock(ConsensusValidationMainchainView.class), blockSyncService,
                SyncConfiguration.IMMEDIATE_FOR_TESTING, blockFactory,
                new ProofOfWorkRule(config).setFallbackMiningEnabled(false),
                new SyncBlockValidatorRule(
                        new BlockUnclesHashValidationRule(), new BlockRootValidationRule(config.getActivationConfig())
                ),
                DIFFICULTY_CALCULATOR, new PeersInformation(channelManager, SyncConfiguration.IMMEDIATE_FOR_TESTING, blockchain, RskMockFactory.getPeerScoringManager()),
                mock(Genesis.class),
                mock(EthereumListener.class));

        int connectionPoint = 0;
        int step = 10;
        int linkCount = 9;
        processor.startDownloadingSkeleton(connectionPoint, sender);
        List<BlockIdentifier> blockIdentifiers = buildSkeleton(new BlockChainBuilder().ofSize(90), connectionPoint, step, linkCount);

        SkeletonRequestMessage skeletonRequest = (SkeletonRequestMessage) sender.getMessages().get(0);
        SkeletonResponseMessage response = new SkeletonResponseMessage(skeletonRequest.getId(), blockIdentifiers);
        processor.processSkeletonResponse(sender, response);

        Assertions.assertFalse(sender.getMessages().isEmpty());
        Message message = sender.getMessages().get(1);
        Assertions.assertEquals(MessageType.BLOCK_HEADERS_REQUEST_MESSAGE, message.getMessageType());

        BlockHeadersRequestMessage request = (BlockHeadersRequestMessage) message;

        Assertions.assertArrayEquals(blockIdentifiers.get(1).getHash(), request.getHash());
        Assertions.assertEquals(10, request.getCount());

        Assertions.assertEquals(SyncConfiguration.IMMEDIATE_FOR_TESTING.getMaxSkeletonChunks(), processor.getExpectedResponses().size());
    }

    @Test
    void processSkeletonResponseWithoutBlockIdentifiers() {
        Blockchain blockchain = new BlockChainBuilder().ofSize(0);

        SimplePeer sender = new SimplePeer(new byte[] { 0x01 });

        SyncConfiguration syncConfiguration = SyncConfiguration.IMMEDIATE_FOR_TESTING;
        TestSystemProperties config = new TestSystemProperties();
        BlockSyncService blockSyncService = new BlockSyncService(config, new NetBlockStore(), blockchain, new BlockNodeInformation(), syncConfiguration, DummyBlockValidator.VALID_RESULT_INSTANCE);
        SyncProcessor processor = new SyncProcessor(
                blockchain, mock(org.ethereum.db.BlockStore.class), mock(ConsensusValidationMainchainView.class), blockSyncService,
                syncConfiguration, blockFactory, new ProofOfWorkRule(config).setFallbackMiningEnabled(false),
                new SyncBlockValidatorRule(
                        new BlockUnclesHashValidationRule(), new BlockRootValidationRule(config.getActivationConfig())
                ),
                DIFFICULTY_CALCULATOR, new PeersInformation(getChannelManager(), syncConfiguration, blockchain, RskMockFactory.getPeerScoringManager()),
                mock(Genesis.class),
                mock(EthereumListener.class));

        List<BlockIdentifier> blockIdentifiers = new ArrayList<>();

        SkeletonResponseMessage response = new SkeletonResponseMessage(TestUtils.generateLong("response"), blockIdentifiers);
        processor.registerExpectedMessage(response);
        processor.processSkeletonResponse(sender, response);

        Assertions.assertFalse(processor.isSyncing());
        Assertions.assertTrue(sender.getMessages().isEmpty());
        Assertions.assertTrue(processor.getExpectedResponses().isEmpty());
    }

    @Test
    void processSkeletonResponseWithConnectionPoint() {
        Blockchain blockchain = new BlockChainBuilder().ofSize(25);

        final NetBlockStore store = new NetBlockStore();
        BlockNodeInformation nodeInformation = new BlockNodeInformation();
        TestSystemProperties config = new TestSystemProperties();
        BlockSyncService blockSyncService = new BlockSyncService(config, store, blockchain, nodeInformation, SyncConfiguration.IMMEDIATE_FOR_TESTING, DummyBlockValidator.VALID_RESULT_INSTANCE);

        SimplePeer sender = new SimplePeer(new byte[] { 0x01 });
        final ChannelManager channelManager = mock(ChannelManager.class);
        Peer channel = mock(Peer.class);
        when(channel.getPeerNodeID()).thenReturn(sender.getPeerNodeID());
        when(channelManager.getActivePeers()).thenReturn(Collections.singletonList(channel));

        SyncProcessor processor = new SyncProcessor(
                blockchain, mock(org.ethereum.db.BlockStore.class), mock(ConsensusValidationMainchainView.class), blockSyncService,
                SyncConfiguration.IMMEDIATE_FOR_TESTING, blockFactory,
                new ProofOfWorkRule(config).setFallbackMiningEnabled(false),
                new SyncBlockValidatorRule(
                        new BlockUnclesHashValidationRule(), new BlockRootValidationRule(config.getActivationConfig())
                ),
                DIFFICULTY_CALCULATOR, new PeersInformation(channelManager, SyncConfiguration.IMMEDIATE_FOR_TESTING, blockchain, RskMockFactory.getPeerScoringManager()),
                mock(Genesis.class),
                mock(EthereumListener.class));

        int connectionPoint = 25;
        int step = 10;
        int linkCount = 10;
        processor.startDownloadingSkeleton(connectionPoint, sender);
        List<BlockIdentifier> blockIdentifiers = buildSkeleton(new BlockChainBuilder().ofSize(120), connectionPoint, step, linkCount);

        SkeletonRequestMessage skeletonRequest = (SkeletonRequestMessage) sender.getMessages().get(0);
        SkeletonResponseMessage response = new SkeletonResponseMessage(skeletonRequest.getId(), blockIdentifiers);
        processor.processSkeletonResponse(sender, response);


        Message message = sender.getMessages().get(1);
        Assertions.assertEquals(MessageType.BLOCK_HEADERS_REQUEST_MESSAGE, message.getMessageType());

        BlockHeadersRequestMessage request = (BlockHeadersRequestMessage) message;

        Assertions.assertEquals(5, request.getCount());
        Assertions.assertArrayEquals(blockIdentifiers.get(1).getHash(), request.getHash());
        Assertions.assertEquals(SyncConfiguration.IMMEDIATE_FOR_TESTING.getMaxSkeletonChunks(), processor.getExpectedResponses().size());
    }

    @Test
    void syncEventsSentToListener() {
        final NetBlockStore store = new NetBlockStore();
        Blockchain blockchain = new BlockChainBuilder().ofSize(10);
        SimplePeer peer = new SimplePeer(new byte[] { 0x01 });
        BlockStore blockStore = mock(BlockStore.class);
        BlockNodeInformation nodeInformation = new BlockNodeInformation();
        ChannelManager channels = mock(ChannelManager.class);
        when(channels.getActivePeers()).thenReturn(List.of(peer));
        PeersInformation peersInformation = new PeersInformation(channels, SyncConfiguration.IMMEDIATE_FOR_TESTING, blockchain, RskMockFactory.getPeerScoringManager());
        TestSystemProperties config = new TestSystemProperties();
        BlockSyncService blockSyncService = new BlockSyncService(config, store, blockchain, nodeInformation, SyncConfiguration.IMMEDIATE_FOR_TESTING, DummyBlockValidator.VALID_RESULT_INSTANCE);
        EthereumListener listener = mock(EthereumListener.class);

        SyncProcessor processor = new SyncProcessor(
                blockchain, blockStore, mock(ConsensusValidationMainchainView.class), blockSyncService,
                SyncConfiguration.IMMEDIATE_FOR_TESTING, blockFactory,
                new ProofOfWorkRule(config).setFallbackMiningEnabled(false),
                new SyncBlockValidatorRule(
                        new BlockUnclesHashValidationRule(), new BlockRootValidationRule(config.getActivationConfig())
                ),
                DIFFICULTY_CALCULATOR, peersInformation,
                mock(Genesis.class),
                listener);

        Block block = blockchain.getBestBlock();
        doReturn(block).when(blockStore).getBestBlock();
        processor.processStatus(peer, StatusUtils.fromBlockchain(BlockChainBuilder.copyAndExtend(blockchain, 1)));
        verify(listener).onLongSyncStarted();

        doReturn(1L).when(blockStore).getMinNumber();
        doReturn(block).when(blockStore).getChainBlockByNumber(anyLong());
        processor.stopSyncing();
        processor.getSyncState().newPeerStatus();

        verify(listener).onLongSyncDone();
    }

    private List<BlockIdentifier> buildSkeleton(Blockchain blockchain, int connectionPoint, int step, int linkCount) {
        List<BlockIdentifier> bids = new ArrayList<>();
        int start = connectionPoint - (connectionPoint % step);
        for (int k = 0; k < linkCount; k++) {
            int number = start + k * step;
            Block block = blockchain.getBlockByNumber(number);

            byte[] hash;

            if (block != null) {
                hash = block.getHash().getBytes();
            }
            else {
                hash = TestUtils.generateBytes("hash", 32);
            }
            bids.add(new BlockIdentifier(hash, number));
        }
        BlockIdentifier bid = new BlockIdentifier(blockchain.getBestBlockHash(), blockchain.getBestBlock().getNumber());
        bids.add(bid);
        return bids;
    }

    private static Transaction createTransaction(Account sender, Account receiver, BigInteger value, BigInteger nonce) {
        String toAddress = ByteUtil.toHexString(receiver.getAddress().getBytes());
        byte[] privateKeyBytes = sender.getEcKey().getPrivKeyBytes();
        Transaction tx = Transaction
                .builder()
                .nonce(nonce)
                .gasPrice(BigInteger.ONE)
                .gasLimit(BigInteger.valueOf(21000))
                .destination(Hex.decode(toAddress))
                .chainId(config.getNetworkConstants().getChainId())
                .value(value)
                .build();
        tx.sign(privateKeyBytes);
        return tx;
    }

    private static Account createAccount(String seed) {
        byte[] privateKeyBytes = HashUtil.keccak256(seed.getBytes());
        ECKey key = ECKey.fromPrivate(privateKeyBytes);
        Account account = new Account(key);
        return account;
    }

    private PeerScoringManager getPeerScoringManager() {
        return RskMockFactory.getPeerScoringManager();
    }

    private ChannelManager getChannelManager() {
        return new SimpleChannelManager();
    }
}
