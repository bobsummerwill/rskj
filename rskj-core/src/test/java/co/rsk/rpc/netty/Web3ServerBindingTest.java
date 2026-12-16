package co.rsk.rpc.netty;

import co.rsk.config.InternalService;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.nio.NioEventLoopGroup;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;

import java.net.BindException;
import java.net.InetAddress;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

class Web3ServerBindingTest {
    private static final InetAddress HOST = InetAddress.getLoopbackAddress();
    private static final int PORT = 4444;

    @Test
    void failedHttpBindShutsDownBothEventLoopGroups() throws InterruptedException {
        ChannelFuture bind = mock(ChannelFuture.class);
        BindException failure = new BindException();
        when(bind.await()).thenReturn(bind);
        when(bind.cause()).thenReturn(failure);

        try (MockedConstruction<NioEventLoopGroup> groups = mockConstruction(NioEventLoopGroup.class);
             MockedConstruction<ServerBootstrap> ignored = bootstrapReturning(bind)) {
            InternalService server = new Web3HttpServer(HOST, PORT, 0, true, null, null, null, 1024);
            assertTrue(groups.constructed().isEmpty());

            IllegalStateException exception = assertThrows(IllegalStateException.class, server::start);

            assertSame(failure, exception.getCause());
            assertEquals(2, groups.constructed().size());
            verify(groups.constructed().get(0)).shutdownGracefully();
            verify(groups.constructed().get(1)).shutdownGracefully();
        }
    }

    @Test
    void interruptedWebSocketBindShutsDownBothGroupsAndRestoresInterrupt() throws InterruptedException {
        ChannelFuture bind = mock(ChannelFuture.class);
        when(bind.await()).thenThrow(new InterruptedException());

        try (MockedConstruction<NioEventLoopGroup> groups = mockConstruction(NioEventLoopGroup.class);
             MockedConstruction<ServerBootstrap> ignored = bootstrapReturning(bind)) {
            InternalService server = new Web3WebSocketServer(HOST, PORT, null, null, 1, 1024, 1024);
            assertTrue(groups.constructed().isEmpty());

            assertThrows(IllegalStateException.class, server::start);

            assertTrue(Thread.interrupted());
            assertEquals(2, groups.constructed().size());
            verify(groups.constructed().get(0)).shutdownGracefully();
            verify(groups.constructed().get(1)).shutdownGracefully();
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void stopAfterSuccessfulStartClosesTheChannelAndBothEventLoopGroups() throws InterruptedException {
        ChannelFuture closed = mock(ChannelFuture.class);
        Channel serverChannel = mock(Channel.class);
        when(serverChannel.close()).thenReturn(closed);
        ChannelFuture bind = successfulBind(serverChannel);

        try (MockedConstruction<NioEventLoopGroup> groups = mockConstruction(NioEventLoopGroup.class);
             MockedConstruction<ServerBootstrap> ignored = bootstrapReturning(bind)) {
            InternalService server = new Web3HttpServer(HOST, PORT, 0, true, null, null, null, 1024);
            server.start();
            assertEquals(2, groups.constructed().size());
            verify(groups.constructed().get(0), never()).shutdownGracefully();
            verify(groups.constructed().get(1), never()).shutdownGracefully();

            server.stop();

            verify(closed).awaitUninterruptibly();
            verify(groups.constructed().get(0)).shutdownGracefully();
            verify(groups.constructed().get(1)).shutdownGracefully();
        }
    }

    @Test
    void secondStartKeepsTheRunningServerAndAllocatesNoGroups() throws InterruptedException {
        ChannelFuture bind = successfulBind(mock(Channel.class));

        try (MockedConstruction<NioEventLoopGroup> groups = mockConstruction(NioEventLoopGroup.class);
             MockedConstruction<ServerBootstrap> ignored = bootstrapReturning(bind)) {
            InternalService server = new Web3WebSocketServer(HOST, PORT, null, null, 1, 1024, 1024);
            server.start();

            assertThrows(IllegalStateException.class, server::start);

            assertEquals(2, groups.constructed().size());
            verify(groups.constructed().get(0), never()).shutdownGracefully();
            verify(groups.constructed().get(1), never()).shutdownGracefully();
        }
    }

    private static ChannelFuture successfulBind(Channel serverChannel) throws InterruptedException {
        ChannelFuture bind = mock(ChannelFuture.class);
        when(bind.await()).thenReturn(bind);
        when(bind.isSuccess()).thenReturn(true);
        when(bind.channel()).thenReturn(serverChannel);
        return bind;
    }

    private MockedConstruction<ServerBootstrap> bootstrapReturning(ChannelFuture bind) {
        return mockConstruction(ServerBootstrap.class, withSettings().defaultAnswer(RETURNS_SELF),
                (bootstrap, context) -> when(bootstrap.bind(HOST, PORT)).thenReturn(bind));
    }
}
