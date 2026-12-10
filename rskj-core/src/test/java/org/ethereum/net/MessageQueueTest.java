/*
 * This file is part of RskJ
 * Copyright (C) 2017 RSK Labs Ltd.
 * (derived from ethereumJ library, Copyright (c) 2016 <ether.camp>)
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

package org.ethereum.net;

import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import org.ethereum.net.message.Message;
import org.ethereum.net.message.ReasonCode;
import org.ethereum.net.p2p.DisconnectMessage;
import org.ethereum.net.p2p.PingMessage;
import org.ethereum.net.p2p.PongMessage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;

import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

import static org.mockito.Mockito.*;

class MessageQueueTest {
    private final ScheduledExecutorService scheduler = mock(ScheduledExecutorService.class);
    private final ScheduledFuture<?> task = mock(ScheduledFuture.class);
    private final ChannelHandlerContext context = mock(ChannelHandlerContext.class);
    private final ChannelFuture write = mock(ChannelFuture.class);
    private final MessageQueue queue = new MessageQueue(scheduler);
    private Runnable tick;

    @BeforeEach
    void activate() {
        ArgumentCaptor<Runnable> callback = ArgumentCaptor.forClass(Runnable.class);
        doReturn(task).when(scheduler).scheduleAtFixedRate(callback.capture(), eq(10L), eq(10L), eq(TimeUnit.MILLISECONDS));
        when(context.writeAndFlush(any())).thenReturn(write);
        queue.activate(context);
        tick = callback.getValue();
    }

    @Test
    void boundedResponseBatchesLeaveRoomForTheOutstandingRequest() throws InterruptedException {
        Message early = new PongMessage();
        Message boundary = new PongMessage();
        Message later = new PongMessage();
        Message ping = new PingMessage();
        for (int i = 0; i < 63; i++) {
            queue.sendMessage(early);
        }
        queue.sendMessage(boundary);
        queue.sendMessage(later);
        queue.sendMessage(ping);
        tick.run();

        InOrder sent = inOrder(context);
        sent.verify(context, times(63)).writeAndFlush(early);
        sent.verify(context).writeAndFlush(boundary);
        sent.verify(context).writeAndFlush(ping);
        verify(context, never()).writeAndFlush(later);

        queue.receivedMessage(later);
        tick.run();
        sent.verify(context).writeAndFlush(later);
        verify(context, times(1)).writeAndFlush(ping);
    }

    @Test
    void anUnrelatedReplyCannotQueueAnotherPing() throws InterruptedException {
        Message first = new PingMessage();
        Message second = new PingMessage();
        queue.sendMessage(first);
        tick.run();
        queue.receivedMessage(new PingMessage());
        queue.sendMessage(new PingMessage());
        queue.receivedMessage(new PongMessage());
        queue.sendMessage(second);
        tick.run();
        verify(context).writeAndFlush(second);
        verify(context, times(2)).writeAndFlush(any());
    }

    @Test
    void closingCancelsTheTimerAndDiscardsTheRemainingBatch() {
        Message message = new PongMessage();
        queue.sendMessage(message);
        queue.close();
        queue.sendMessage(message);
        tick.run();
        verify(task).cancel(false);
        verify(context, never()).writeAndFlush(any());
    }

    @Test
    void disconnectClosesTheChannelEvenWhenTheWriteIsStillPending() {
        queue.sendMessage(new PongMessage());
        queue.disconnect(ReasonCode.REQUESTED);
        tick.run();
        InOrder sent = inOrder(context);
        sent.verify(context).writeAndFlush(isA(DisconnectMessage.class));
        sent.verify(context).close();
        verify(task).cancel(false);
        verify(context, times(1)).writeAndFlush(any());
    }

    @Test
    void disconnectBeforeActivateClosesWithoutWriting() {
        ScheduledExecutorService inactiveScheduler = mock(ScheduledExecutorService.class);
        ChannelHandlerContext inactiveContext = mock(ChannelHandlerContext.class);
        MessageQueue inactiveQueue = new MessageQueue(inactiveScheduler);

        inactiveQueue.sendMessage(new PongMessage());
        inactiveQueue.disconnect(ReasonCode.REQUESTED);
        inactiveQueue.activate(inactiveContext);

        verifyNoInteractions(inactiveScheduler, inactiveContext);
    }
}
