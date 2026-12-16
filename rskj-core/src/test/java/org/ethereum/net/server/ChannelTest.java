package org.ethereum.net.server;

import co.rsk.net.eth.RskWireProtocol;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import org.ethereum.net.MessageQueue;
import org.ethereum.net.NodeManager;
import org.ethereum.net.eth.message.Eth62MessageFactory;
import org.ethereum.net.message.StaticMessages;
import org.ethereum.net.p2p.HelloMessage;
import org.ethereum.net.rlpx.FrameCodec;
import org.ethereum.net.rlpx.MessageCodec;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;

import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.mockito.Mockito.*;

class ChannelTest {

    private MessageQueue messageQueue;
    private MessageCodec messageCodec;
    private NodeManager nodeManager;
    private RskWireProtocol.Factory rskWireProtocolFactory;
    private Eth62MessageFactory eth62MessageFactory;
    private StaticMessages staticMessages;
    private String remoteId;
    private Channel target;

    @BeforeEach
    void setup() {
        remoteId = "remoteId";
        messageQueue = mock(MessageQueue.class);
        messageCodec = mock(MessageCodec.class);
        nodeManager = mock(NodeManager.class);
        rskWireProtocolFactory = mock(RskWireProtocol.Factory.class);
        eth62MessageFactory = mock(Eth62MessageFactory.class);
        staticMessages = mock(StaticMessages.class);
        target = new Channel(
                messageQueue,
                messageCodec,
                nodeManager,
                rskWireProtocolFactory,
                eth62MessageFactory,
                staticMessages,
                remoteId);
    }


    @Test
    void equals_true() {
        InetSocketAddress inetSocketAddress = mock(InetSocketAddress.class);
        Channel otherChannel = new Channel(
                messageQueue,
                messageCodec,
                nodeManager,
                rskWireProtocolFactory,
                eth62MessageFactory,
                staticMessages,
                remoteId);

        target.setInetSocketAddress(inetSocketAddress);
        otherChannel.setInetSocketAddress(inetSocketAddress);

        Assertions.assertEquals(target, otherChannel);
    }

    @Test
    void equals_false() {
        InetSocketAddress inetSocketAddress = mock(InetSocketAddress.class);
        Channel otherChannel = new Channel(
                messageQueue,
                messageCodec,
                nodeManager,
                rskWireProtocolFactory,
                eth62MessageFactory,
                staticMessages,
                remoteId);

        target.setInetSocketAddress(inetSocketAddress);

        assertNotEquals(target, otherChannel);
    }

    @Test
    void equals_getInetAddress() {
        InetAddress inetAddress = InetAddress.getLoopbackAddress();
        InetSocketAddress inetSocketAddress = new InetSocketAddress(inetAddress, 500);

        target.setInetSocketAddress(inetSocketAddress);

        Assertions.assertEquals(inetAddress, target.getAddress());
    }

    @Test
    void sendHelloMessageReleasesBufferWhenFrameEncodingFails() throws IOException {
        HelloMessage helloMessage = mock(HelloMessage.class);
        when(helloMessage.getEncoded()).thenReturn(new byte[]{1, 2, 3});
        when(staticMessages.createHelloMessage("00")).thenReturn(helloMessage);

        ByteBuf allocated = Unpooled.buffer(16);
        ByteBufAllocator allocator = mock(ByteBufAllocator.class);
        when(allocator.buffer()).thenReturn(allocated);
        ChannelHandlerContext ctx = mock(ChannelHandlerContext.class);
        when(ctx.alloc()).thenReturn(allocator);

        FrameCodec frameCodec = mock(FrameCodec.class);
        doThrow(new IOException("frame failure")).when(frameCodec).writeFrame(any(), eq(allocated));

        Assertions.assertThrows(IOException.class, () -> target.sendHelloMessage(ctx, frameCodec, "00", null));
        Assertions.assertEquals(0, allocated.refCnt());
        verify(ctx, never()).writeAndFlush(any());
    }
}
