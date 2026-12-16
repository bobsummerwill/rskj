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

import co.rsk.rpc.EthSubscriptionNotificationEmitter;
import co.rsk.rpc.ModuleDescription;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufOutputStream;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.http.DefaultFullHttpRequest;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpHeaderValues;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.handler.codec.http.websocketx.TextWebSocketFrame;
import org.ethereum.rpc.Web3;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;

import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.when;

class JsonRpcWeb3ServerHandlerTest {
    private static final String REQUEST = "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"eth_blockNumber\",\"params\":[]}";

    @Test
    void httpFilterTransfersOneReferenceForAnAcceptedRequest() {
        EmbeddedChannel channel = new EmbeddedChannel(httpFilter());
        FullHttpRequest request = httpRequest();
        try {
            assertTrue(channel.writeInbound(request));
            assertEquals(1, request.refCnt());
            assertEquals(REQUEST, request.content().toString(StandardCharsets.UTF_8));
        } finally {
            channel.finishAndReleaseAll();
        }
        assertEquals(0, request.refCnt());
    }

    @Test
    void httpPipelineReleasesTheRequestAndTransfersTheResponse() {
        EmbeddedChannel channel = new EmbeddedChannel(new LogTracingFilterHandler(), httpFilter(),
                new Web3HttpMethodFilterHandler(), serverHandler(0), new Web3ResultHttpResponseHandler(new Web3HttpStatusCodeProvider()));
        FullHttpRequest request = httpRequest();
        try {
            assertFalse(channel.writeInbound(request));
            assertEquals(0, request.refCnt());
            FullHttpResponse response = channel.readOutbound();
            try {
                assertEquals(HttpResponseStatus.OK, response.status());
                assertEquals(1, response.refCnt());
                assertTrue(response.content().toString(StandardCharsets.UTF_8).contains("\"result\":\"0x2a\""));
            } finally {
                response.release();
            }
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void serverReleasesItsOwnRequestReferenceWithoutDependingOnEarlierHandlers() {
        EmbeddedChannel channel = new EmbeddedChannel(serverHandler(0), new Web3ResultWebSocketResponseHandler());
        TextWebSocketFrame request = new TextWebSocketFrame(REQUEST);
        try {
            assertFalse(channel.writeInbound(request));
            assertEquals(0, request.refCnt());
            TextWebSocketFrame response = channel.readOutbound();
            try {
                assertEquals(1, response.refCnt());
                assertTrue(response.text().contains("\"result\":\"0x2a\""));
            } finally {
                response.release();
            }
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void responseLimitReleasesTheDiscardedBufferAndTransfersOnlyTheError() {
        EmbeddedChannel channel = new EmbeddedChannel(new RskWebSocketJsonRpcHandler(mock(EthSubscriptionNotificationEmitter.class)),
                serverHandler(1), new Web3ResultWebSocketResponseHandler());
        TextWebSocketFrame request = new TextWebSocketFrame(REQUEST);
        AtomicReference<ByteBuf> discarded = new AtomicReference<>();
        try (MockedConstruction<ByteBufOutputStream> ignored = mockConstruction(ByteBufOutputStream.class,
                (stream, context) -> discarded.set((ByteBuf) context.arguments().get(0)))) {
            assertFalse(channel.writeInbound(request));
            assertEquals(0, request.refCnt());
            assertEquals(0, discarded.get().refCnt());
            TextWebSocketFrame error = channel.readOutbound();
            try {
                assertEquals(1, error.refCnt());
                assertTrue(error.text().contains("\"code\":-32011"));
            } finally {
                error.release();
            }
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    private static FullHttpRequest httpRequest() {
        FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/", Unpooled.directBuffer());
        request.content().writeCharSequence(REQUEST, StandardCharsets.UTF_8);
        request.headers().set(HttpHeaderNames.CONTENT_TYPE, HttpHeaderValues.APPLICATION_JSON);
        return request;
    }

    private static JsonRpcWeb3FilterHandler httpFilter() {
        return new JsonRpcWeb3FilterHandler("*", InetAddress.getLoopbackAddress(), List.of());
    }

    private static JsonRpcWeb3ServerHandler serverHandler(int maxResponseSize) {
        Web3 web3 = mock(Web3.class);
        when(web3.eth_blockNumber()).thenReturn("0x2a");
        ModuleDescription eth = new ModuleDescription("eth", "1.0", true, List.of(), List.of(), 0, Map.of());
        return new JsonRpcWeb3ServerHandler(web3, JsonRpcWeb3ServerProperties.builder()
                .rpcModules(List.of(eth)).rpcMaxResponseSize(maxResponseSize).build());
    }
}
