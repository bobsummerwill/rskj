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
package org.ethereum.net.rlpx;

import io.netty.channel.embedded.EmbeddedChannel;
import org.ethereum.config.SystemProperties;
import org.ethereum.listener.EthereumListener;
import org.ethereum.net.NodeStatistics;
import org.ethereum.net.client.Capability;
import org.ethereum.net.message.ReasonCode;
import org.ethereum.net.p2p.DisconnectMessage;
import org.ethereum.net.p2p.P2pMessageFactory;
import org.ethereum.net.server.Channel;
import org.junit.jupiter.api.Test;

import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class MessageCodecTest {

    @Test
    void incompleteChunkedFramesAreBoundedAndEvictLeastRecentlyUsedContexts() {
        SystemProperties config = mock(SystemProperties.class);
        when(config.rlpxMaxFrameSize()).thenReturn(32);
        MessageCodec codec = new MessageCodec(mock(EthereumListener.class), config);

        EmbeddedChannel channel = new EmbeddedChannel(codec);
        try {
            for (int contextId = 0; contextId < MessageCodec.MAX_INCOMPLETE_FRAMES + 4; contextId++) {
                FrameCodec.Frame initialChunk = new FrameCodec.Frame(2, new byte[]{1, 2, 3, 4});
                initialChunk.contextId = contextId;
                initialChunk.totalFrameSize = 32;
                assertFalse(channel.writeInbound(initialChunk));
            }

            assertEquals(MessageCodec.MAX_INCOMPLETE_FRAMES, codec.incompleteFrames.size());
            for (int evicted = 0; evicted < 4; evicted++) {
                assertFalse(codec.incompleteFrames.containsKey(evicted));
            }
            for (int retained = 4; retained < MessageCodec.MAX_INCOMPLETE_FRAMES + 4; retained++) {
                assertTrue(codec.incompleteFrames.containsKey(retained));
            }
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void completedChunkedFrameReassemblesPayloadAndRemovesTrackedContext() {
        SystemProperties config = mock(SystemProperties.class);
        when(config.rlpxMaxFrameSize()).thenReturn(32);
        MessageCodec codec = new MessageCodec(mock(EthereumListener.class), config);
        codec.initMessageCodes(Collections.singletonList(new Capability(Capability.P2P, (byte) 5)));
        codec.setP2pMessageFactory(new P2pMessageFactory());

        Channel peerChannel = mock(Channel.class);
        when(peerChannel.getNodeStatistics()).thenReturn(new NodeStatistics());
        codec.setChannel(peerChannel);

        byte[] disconnectBytes = new DisconnectMessage(ReasonCode.REQUESTED).getEncoded();
        FrameCodec.Frame first = new FrameCodec.Frame(1, new byte[]{disconnectBytes[0]});
        first.contextId = 7;
        first.totalFrameSize = disconnectBytes.length;

        byte[] rest = new byte[disconnectBytes.length - 1];
        System.arraycopy(disconnectBytes, 1, rest, 0, rest.length);
        FrameCodec.Frame second = new FrameCodec.Frame(1, rest);
        second.contextId = 7;

        EmbeddedChannel channel = new EmbeddedChannel(codec);
        try {
            assertFalse(channel.writeInbound(first));
            assertEquals(1, codec.incompleteFrames.size());

            assertTrue(channel.writeInbound(second));
            assertTrue(codec.incompleteFrames.isEmpty());
            assertInstanceOf(DisconnectMessage.class, channel.readInbound());
        } finally {
            channel.finishAndReleaseAll();
        }
    }
}
