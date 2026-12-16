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
package co.rsk.rpc.netty;

import co.rsk.jsonrpc.JsonRpcBooleanResult;
import co.rsk.jsonrpc.JsonRpcVersion;
import co.rsk.rpc.EthSubscriptionNotificationEmitter;
import co.rsk.rpc.modules.RskJsonRpcMethod;
import co.rsk.rpc.modules.eth.subscribe.*;
import io.netty.buffer.DefaultByteBufHolder;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.http.websocketx.TextWebSocketFrame;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class RskWebSocketJsonRpcHandlerTest {
    private static final SubscriptionId SAMPLE_SUBSCRIPTION_ID_1 = new SubscriptionId("0x3075");
    private static final SubscriptionId SAMPLE_SUBSCRIPTION_ID_2 = new SubscriptionId("0x4075");
    private static final SubscriptionId SAMPLE_SUBSCRIPTION_ID_3 = new SubscriptionId("0x5075");

    private RskWebSocketJsonRpcHandler handler;
    private EthSubscriptionNotificationEmitter emitter;

    @BeforeEach
    void setUp() {
        emitter = mock(EthSubscriptionNotificationEmitter.class);
        handler = new RskWebSocketJsonRpcHandler(emitter);
    }

    @Test
    void visitUnsubscribe() {
        EthUnsubscribeRequest unsubscribe = new EthUnsubscribeRequest(
                JsonRpcVersion.V2_0,
                RskJsonRpcMethod.ETH_UNSUBSCRIBE,
                "35",
                new EthUnsubscribeParams(SAMPLE_SUBSCRIPTION_ID_1)

        );

        when(emitter.unsubscribe(SAMPLE_SUBSCRIPTION_ID_1))
            .thenReturn(true);

        assertThat(
                handler.visit(unsubscribe, null),
                is(new JsonRpcBooleanResult(true))
        );
    }

    @Test
    void visitSubscribe() {
        Channel channel = mock(Channel.class);
        ChannelHandlerContext ctx = mock(ChannelHandlerContext.class);
        when(ctx.channel())
                .thenReturn(channel);
        when(emitter.visit(any(EthSubscribeNewHeadsParams.class), eq(channel)))
            .thenReturn(SAMPLE_SUBSCRIPTION_ID_1);
        when(emitter.visit(any(EthSubscribePendingTransactionsParams.class), eq(channel)))
                .thenReturn(SAMPLE_SUBSCRIPTION_ID_2);
        when(emitter.visit(any(EthSubscribeSyncParams.class), eq(channel)))
                .thenReturn(SAMPLE_SUBSCRIPTION_ID_3);

        assertThat(
                handler.visit(createMockRequest(new EthSubscribeNewHeadsParams()), ctx),
                is(SAMPLE_SUBSCRIPTION_ID_1)
        );
        assertThat(
                handler.visit(createMockRequest(new EthSubscribePendingTransactionsParams()), ctx),
                is(SAMPLE_SUBSCRIPTION_ID_2)
        );
        assertThat(
                handler.visit(createMockRequest(new EthSubscribeSyncParams()), ctx),
                is(SAMPLE_SUBSCRIPTION_ID_3)
        );
    }

    @Test
    void subscriptionReleasesTheFrameWithoutAllocatingACopy() {
        EmbeddedChannel channel = new EmbeddedChannel(handler);
        when(emitter.visit(any(EthSubscribeNewHeadsParams.class), eq(channel))).thenReturn(SAMPLE_SUBSCRIPTION_ID_1);
        DefaultByteBufHolder msg = spy(new DefaultByteBufHolder(Unpooled.directBuffer()));
        msg.content().writeCharSequence(
                "{\"jsonrpc\":\"2.0\",\"id\":\"teste\",\"method\":\"eth_subscribe\",\"params\":[\"newHeads\"]}",
                StandardCharsets.UTF_8);

        try {
            assertFalse(channel.writeInbound(msg));
            assertEquals(0, msg.refCnt());
            verify(msg, never()).copy();
            TextWebSocketFrame response = channel.readOutbound();
            try {
                assertEquals("{\"jsonrpc\":\"2.0\",\"id\":\"teste\",\"result\":\"0x3075\"}", response.text());
            } finally {
                response.release();
            }
        } finally {
            channel.finishAndReleaseAll();
        }
        verify(emitter).unsubscribe(channel);
    }

    @Test
    void subscriptionFailureReleasesTheFrameWithoutAllocatingACopy() {
        EmbeddedChannel channel = new EmbeddedChannel(handler);
        when(emitter.visit(any(EthSubscribeNewHeadsParams.class), eq(channel))).thenThrow(new IllegalStateException());
        TextWebSocketFrame frame = spy(new TextWebSocketFrame(
                "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"eth_subscribe\",\"params\":[\"newHeads\"]}"));

        try {
            assertThrows(IllegalStateException.class, () -> channel.writeInbound(frame));
            assertEquals(0, frame.refCnt());
            verify(frame, never()).copy();
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void fallbackTransfersOneReadableFrameToTheNextHandler() {
        EmbeddedChannel channel = new EmbeddedChannel(handler);
        TextWebSocketFrame frame = new TextWebSocketFrame("raw");
        try {
            assertTrue(channel.writeInbound(frame));
            assertEquals(1, frame.refCnt());
            assertEquals("raw", frame.text());
            assertNull(channel.readOutbound());
        } finally {
            channel.finishAndReleaseAll();
        }
        assertEquals(0, frame.refCnt());
    }

    private static EthSubscribeRequest createMockRequest(EthSubscribeParams ethSubscribeParams) {
        return new EthSubscribeRequest(
                JsonRpcVersion.V2_0,
                RskJsonRpcMethod.ETH_SUBSCRIBE,
                "35",
                ethSubscribeParams
        );
    }

    // TODO unsubscribe
}
