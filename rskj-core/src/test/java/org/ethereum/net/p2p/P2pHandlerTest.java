/*
 * This file is part of RskJ
 * Copyright (C) 2018 RSK Labs Ltd.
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
package org.ethereum.net.p2p;

import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.embedded.EmbeddedChannel;
import org.ethereum.TestUtils;
import org.ethereum.listener.EthereumListener;
import org.ethereum.net.MessageQueue;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.mockito.Mockito.*;

class P2pHandlerTest {

    private P2pHandler p2pHandler;
    private MessageQueue msgQueue;

    @BeforeEach
    void setup() {
        EthereumListener ethereumListener = mock(EthereumListener.class);
        msgQueue = mock(MessageQueue.class);
        p2pHandler = new P2pHandler(ethereumListener, msgQueue, 1000);
    }

    @Test
    void shouldDisconnectIfHelloMessageReceived() {
        EmbeddedChannel channel = new EmbeddedChannel(p2pHandler);
        try {
            HelloMessage msg = mock(HelloMessage.class);
            when(msg.getCommand()).thenReturn(P2pMessageCodes.HELLO);

            channel.writeInbound(msg);

            verify(msgQueue, times(1)).disconnect();
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void channelInactive_shouldCallKillTimers() throws Exception {
        EthereumListener ethereumListener = mock(EthereumListener.class);
        P2pHandler p2pHandlerSpy = spy(new P2pHandler(ethereumListener, msgQueue, 1000));

        doNothing().when(p2pHandlerSpy).killTimers();

        p2pHandlerSpy.channelInactive(null);

        verify(p2pHandlerSpy, times(1)).killTimers();
    }

    @Test
    void handlerRemovedCancelsPingTaskAndClosesMessageQueueWithoutChannelInactive() {
        EmbeddedChannel channel = new EmbeddedChannel(p2pHandler);
        try {
            ScheduledFuture<?> pingTask = TestUtils.getInternalState(p2pHandler, "pingTask");
            Assertions.assertNotNull(pingTask);
            Assertions.assertFalse(pingTask.isCancelled());

            channel.pipeline().remove(p2pHandler);

            Assertions.assertTrue(pingTask.isCancelled());
            Assertions.assertNull(TestUtils.getInternalState(p2pHandler, "pingTask"));
            verify(msgQueue, times(1)).close();
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void killTimersIsNullSafeBeforeActivationAndChannelInactivePropagatesDownstream() {
        Assertions.assertDoesNotThrow(() -> p2pHandler.killTimers());
        verify(msgQueue, times(1)).close();

        AtomicBoolean downstreamInactive = new AtomicBoolean(false);
        EmbeddedChannel channel = new EmbeddedChannel(p2pHandler, new ChannelInboundHandlerAdapter() {
            @Override
            public void channelInactive(ChannelHandlerContext ctx) {
                downstreamInactive.set(true);
            }
        });
        channel.close().syncUninterruptibly();

        Assertions.assertTrue(downstreamInactive.get());
    }

    @Test
    void messageQueueCancelsPreviousTimerOnReactivateAndClearsTimerOnClose() {
        MessageQueue realQueue = new MessageQueue();
        ChannelHandlerContext ctx = mock(ChannelHandlerContext.class);
        try {
            realQueue.activate(ctx);
            ScheduledFuture<?> firstTask = TestUtils.getInternalState(realQueue, "timerTask");
            Assertions.assertNotNull(firstTask);
            Assertions.assertFalse(firstTask.isCancelled());

            realQueue.activate(ctx);
            ScheduledFuture<?> secondTask = TestUtils.getInternalState(realQueue, "timerTask");
            Assertions.assertTrue(firstTask.isCancelled());
            Assertions.assertNotNull(secondTask);
            Assertions.assertFalse(secondTask.isCancelled());

            realQueue.close();
            Assertions.assertTrue(secondTask.isCancelled());
            Assertions.assertNull(TestUtils.getInternalState(realQueue, "timerTask"));
        } finally {
            realQueue.close();
        }
    }
}
