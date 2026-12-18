/*
 * This file is part of RskJ
 * Copyright (C) 2026 RSK Labs Ltd.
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
package org.ethereum.net.server;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.nio.NioEventLoopGroup;
import org.ethereum.TestUtils;
import org.ethereum.config.SystemProperties;
import org.ethereum.listener.EthereumListener;
import org.ethereum.net.EthereumChannelInitializerFactory;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;

import java.net.BindException;
import java.net.InetAddress;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Answers.RETURNS_SELF;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

class PeerServerImplTest {

    private static final int PORT = 30305;

    private SystemProperties config;
    private EthereumListener listener;
    private EthereumChannelInitializerFactory initializerFactory;
    private InetAddress host;

    @BeforeEach
    void setUp() {
        host = InetAddress.getLoopbackAddress();
        config = mock(SystemProperties.class);
        when(config.getPeerPort()).thenReturn(PORT);
        when(config.getBindAddress()).thenReturn(host);
        when(config.getPublicIp()).thenReturn("127.0.0.1");
        when(config.nodeId()).thenReturn(new byte[]{1, 2, 3, 4});
        when(config.peerConnectionTimeout()).thenReturn(1000);

        listener = mock(EthereumListener.class);
        initializerFactory = mock(EthereumChannelInitializerFactory.class);
        when(initializerFactory.newInstance("")).thenReturn(mock(EthereumChannelInitializer.class));
    }

    @Test
    void failedBindShutsDownBothEventLoopGroups() throws InterruptedException {
        BindException bindFailure = new BindException("address in use");
        ChannelFuture bindFuture = mock(ChannelFuture.class);
        when(bindFuture.sync()).thenThrow(new IllegalStateException(bindFailure));

        try (MockedConstruction<NioEventLoopGroup> groups = mockConstruction(NioEventLoopGroup.class);
             MockedConstruction<ServerBootstrap> ignored = mockConstruction(
                     ServerBootstrap.class,
                     withSettings().defaultAnswer(RETURNS_SELF),
                     (bootstrap, context) -> when(bootstrap.bind(host, PORT)).thenReturn(bindFuture))) {
            PeerServerImpl server = new PeerServerImpl(config, listener, initializerFactory);

            assertThrows(Error.class, () -> server.start(host, PORT));

            assertFalse(server.isListening());
            assertEquals(2, groups.constructed().size());
            verify(groups.constructed().get(0)).shutdownGracefully();
            verify(groups.constructed().get(1)).shutdownGracefully();
        }
    }

    @Test
    void stopBeforeDirectStartAllocatesNoEventLoopGroups() {
        try (MockedConstruction<NioEventLoopGroup> groups = mockConstruction(NioEventLoopGroup.class)) {
            PeerServerImpl server = new PeerServerImpl(config, listener, initializerFactory);
            server.stop();

            server.start(host, PORT);

            assertTrue(groups.constructed().isEmpty());
            assertFalse(server.isListening());
        }
    }

    @Test
    void successfulBindListensUntilStoppedAndShutsDownChannelAndBothGroups() throws InterruptedException {
        Channel boundChannel = mock(Channel.class);
        ChannelFuture closeActionFuture = mock(ChannelFuture.class);
        when(boundChannel.close()).thenReturn(closeActionFuture);

        ChannelFuture closeWaitFuture = mock(ChannelFuture.class);
        when(boundChannel.closeFuture()).thenReturn(closeWaitFuture);

        ChannelFuture bindFuture = mock(ChannelFuture.class);
        when(bindFuture.sync()).thenReturn(bindFuture);
        when(bindFuture.channel()).thenReturn(boundChannel);

        try (MockedConstruction<NioEventLoopGroup> groups = mockConstruction(NioEventLoopGroup.class);
             MockedConstruction<ServerBootstrap> ignored = mockConstruction(
                     ServerBootstrap.class,
                     withSettings().defaultAnswer(RETURNS_SELF),
                     (bootstrap, context) -> when(bootstrap.bind(host, PORT)).thenReturn(bindFuture))) {
            PeerServerImpl server = new PeerServerImpl(config, listener, initializerFactory);
            doAnswer(invocation -> {
                assertTrue(server.isListening());
                server.stop();
                return closeWaitFuture;
            }).when(closeWaitFuture).sync();

            server.start(host, PORT);

            assertFalse(server.isListening());
            verify(closeActionFuture).awaitUninterruptibly();
            assertEquals(2, groups.constructed().size());
            verify(groups.constructed().get(0)).shutdownGracefully();
            verify(groups.constructed().get(1)).shutdownGracefully();
        }
    }

    @Test
    void duplicateStartReusesSingleExecutorAndFailedAsyncStartTerminatesExecutor() throws InterruptedException {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger invocations = new AtomicInteger();

        PeerServerImpl server = new PeerServerImpl(config, listener, initializerFactory) {
            @Override
            void start(InetAddress bindHost, int bindPort) {
                invocations.incrementAndGet();
                entered.countDown();
                try {
                    assertTrue(release.await(5, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                throw new Error("Simulated bind failure");
            }
        };

        server.start();
        assertTrue(entered.await(5, TimeUnit.SECONDS));
        ExecutorService firstExecutor = TestUtils.getInternalState(server, "peerServiceExecutor");
        assertNotNull(firstExecutor);

        server.start();
        assertSame(firstExecutor, TestUtils.getInternalState(server, "peerServiceExecutor"));
        assertEquals(1, invocations.get());

        release.countDown();
        assertTrue(firstExecutor.awaitTermination(5, TimeUnit.SECONDS));
        assertNull(TestUtils.getInternalState(server, "peerServiceExecutor"));
    }
}
