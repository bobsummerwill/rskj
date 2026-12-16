package org.ethereum.net.server;

import co.rsk.config.RskSystemProperties;
import co.rsk.net.eth.RskWireProtocol;
import co.rsk.scoring.PeerScoringManager;
import co.rsk.util.IpUtils;
import io.netty.channel.AdaptiveRecvByteBufAllocator;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelOption;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.socket.SocketChannelConfig;
import io.netty.channel.socket.nio.NioSocketChannel;
import org.ethereum.listener.CompositeEthereumListener;
import org.ethereum.net.NodeManager;
import org.ethereum.net.client.ConfigCapabilities;
import org.ethereum.net.eth.message.Eth62MessageFactory;
import org.ethereum.net.message.StaticMessages;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.net.InetSocketAddress;
import java.util.Objects;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.*;

class EthereumChannelInitializerTest {

    @Test
    void initChannel_acceptedPeer_shouldAdaptReadSizeAndKeepTheSocketBuffer() {
        InetSocketAddress address = Objects.requireNonNull(IpUtils.parseAddress("192.168.100.1:5555"));
        PeerScoringManager peerScoringManager = mock(PeerScoringManager.class);
        doReturn(false).when(peerScoringManager).isAddressBanned(address.getAddress());
        ChannelManager channelManager = mock(ChannelManager.class);
        doReturn(true).when(channelManager).isAddressBlockAvailable(any());
        ChannelPipeline pipeline = mock(ChannelPipeline.class);
        NioSocketChannel channel = mock(NioSocketChannel.class);
        SocketChannelConfig config = mock(SocketChannelConfig.class);
        ChannelFuture channelFuture = mock(ChannelFuture.class);
        doReturn(address).when(channel).remoteAddress();
        doReturn(pipeline).when(channel).pipeline();
        doReturn(config).when(channel).config();
        doReturn(channelFuture).when(channel).closeFuture();

        EthereumChannelInitializer channelInitializer = new EthereumChannelInitializer("", mock(RskSystemProperties.class),
                channelManager, mock(CompositeEthereumListener.class), mock(ConfigCapabilities.class),
                mock(NodeManager.class), mock(RskWireProtocol.Factory.class), mock(Eth62MessageFactory.class),
                mock(StaticMessages.class), peerScoringManager);

        channelInitializer.initChannel(channel);

        verify(channel, never()).disconnect();
        verify(config).setOption(ChannelOption.SO_RCVBUF, 16_777_216);
        ArgumentCaptor<AdaptiveRecvByteBufAllocator> allocator = ArgumentCaptor.forClass(AdaptiveRecvByteBufAllocator.class);
        verify(config).setRecvByteBufAllocator(allocator.capture());
        var handle = allocator.getValue().newHandle();
        assertEquals(65_536, handle.guess());
        handle.attemptedBytesRead(65_536);
        handle.lastBytesRead(65_536);
        assertTrue(handle.guess() > 65_536);
    }

    @Test
    void initChannel_AddressIsBanned_ShouldDisconnect() {
        InetSocketAddress address = Objects.requireNonNull(IpUtils.parseAddress("192.168.100.1:5555"));
        PeerScoringManager peerScoringManager = mock(PeerScoringManager.class);
        doReturn(true).when(peerScoringManager).isAddressBanned(address.getAddress());
        ChannelManager channelManager = mock(ChannelManager.class);
        doReturn(true).when(channelManager).isAddressBlockAvailable(any());
        ChannelPipeline pipeline = mock(ChannelPipeline.class);
        NioSocketChannel channel = mock(NioSocketChannel.class);
        SocketChannelConfig config = mock(SocketChannelConfig.class);
        ChannelFuture channelFuture = mock(ChannelFuture.class);
        doReturn(address).when(channel).remoteAddress();
        doReturn(pipeline).when(channel).pipeline();
        doReturn(config).when(channel).config();
        doReturn(channelFuture).when(channel).closeFuture();

        EthereumChannelInitializer channelInitializer = new EthereumChannelInitializer("", mock(RskSystemProperties.class),
                channelManager, mock(CompositeEthereumListener.class), mock(ConfigCapabilities.class),
                mock(NodeManager.class), mock(RskWireProtocol.Factory.class), mock(Eth62MessageFactory.class),
                mock(StaticMessages.class), peerScoringManager);

        channelInitializer.initChannel(channel);

        verify(channel, atLeastOnce()).disconnect();
    }
}
