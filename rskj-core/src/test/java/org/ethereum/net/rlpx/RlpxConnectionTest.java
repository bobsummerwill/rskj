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

package org.ethereum.net.rlpx;

import com.google.common.collect.Lists;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufInputStream;
import io.netty.buffer.Unpooled;
import org.ethereum.crypto.ECKey;
import org.ethereum.net.client.Capability;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.*;
import java.security.SecureRandom;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

/**
 * Created by devrandom on 2015-04-11.
 */
class RlpxConnectionTest {
    private FrameCodec iCodec;
    private FrameCodec rCodec;
    private EncryptionHandshake initiator;
    private EncryptionHandshake responder;
    private HandshakeMessage iMessage;
    private PipedInputStream to;
    private PipedOutputStream toOut;
    private PipedInputStream from;
    private PipedOutputStream fromOut;

    @BeforeEach
    void setUp() throws Exception {
        ECKey remoteKey = new ECKey();
        ECKey myKey = new ECKey();
        initiator = new EncryptionHandshake(remoteKey.getPubKeyPoint());
        responder = new EncryptionHandshake();
        AuthInitiateMessage initiate = initiator.createAuthInitiate(null, myKey);
        byte[] initiatePacket = initiator.encryptAuthMessage(initiate);
        byte[] responsePacket = responder.handleAuthInitiate(initiatePacket, remoteKey);
        initiator.handleAuthResponse(myKey, initiatePacket, responsePacket);
        to = new PipedInputStream(1024*1024);
        toOut = new PipedOutputStream(to);
        from = new PipedInputStream(1024*1024);
        fromOut = new PipedOutputStream(from);
        iCodec = new FrameCodec(initiator.getSecrets());
        rCodec = new FrameCodec(responder.getSecrets());
        byte[] nodeId = {1, 2, 3, 4};
        iMessage = new HandshakeMessage(
                123,
                "abcd",
                Lists.newArrayList(
                        new Capability("zz", (byte) 1),
                        new Capability("yy", (byte) 3)
                ),
                3333,
                nodeId
        );
    }

    @Test
    void testFrame() throws Exception {
        byte[] payload = new byte[123];
        new SecureRandom().nextBytes(payload);
        FrameCodec.Frame frame = new FrameCodec.Frame(12345, 123, new ByteArrayInputStream(payload));
        iCodec.writeFrame(frame, toOut);
        FrameCodec.Frame frame1 = rCodec.readFrames(new DataInputStream(to)).get(0);
        byte[] payload1 = new byte[frame1.size];
        assertEquals(frame.size, frame1.size);
        frame1.payload.read(payload1);
        assertArrayEquals(payload, payload1);
        assertEquals(frame.type, frame1.type);
    }

    @Test
    void partialFrameWaitsForPaddingAndMacThenLeavesTheNextFrameIntact() throws IOException {
        byte[] firstPayload = new byte[16];
        byte[] secondPayload = new byte[15];
        secondPayload[14] = 42;
        ByteBuf wire = Unpooled.buffer();
        try {
            iCodec.writeFrame(new FrameCodec.Frame(3, firstPayload), wire);
            iCodec.writeFrame(new FrameCodec.Frame(4, secondPayload), wire);
            int end = wire.writerIndex();

            wire.writerIndex(31);
            assertNull(rCodec.readFrames(wire));
            assertEquals(0, wire.readerIndex());

            // One type byte and 16 payload bytes require a 32-byte padded body and a 16-byte MAC.
            wire.writerIndex(49);
            assertNull(rCodec.readFrames(wire));
            assertEquals(32, wire.readerIndex());

            wire.writerIndex(79);
            try (ByteBufInputStream input = new ByteBufInputStream(wire)) {
                ByteBufInputStream partial = spy(input);
                assertNull(rCodec.readFrames(partial));
                verify(partial, never()).readFully(any(byte[].class));
            }
            assertEquals(32, wire.readerIndex());

            wire.writerIndex(end);
            FrameCodec.Frame first = rCodec.readFrames(wire).get(0);
            assertEquals(3, first.getType());
            assertArrayEquals(firstPayload, first.getStream().readAllBytes());
            assertEquals(80, wire.readerIndex());

            FrameCodec.Frame second = rCodec.readFrames(wire).get(0);
            assertEquals(4, second.getType());
            assertArrayEquals(secondPayload, second.getStream().readAllBytes());
            assertFalse(wire.isReadable());
        } finally {
            wire.release();
        }
    }

    @Test
    void splitFrameWithIncorrectFinalMacByteIsRejected() throws IOException {
        ByteBuf wire = Unpooled.buffer();
        try {
            iCodec.writeFrame(new FrameCodec.Frame(3, new byte[] {1, 2}), wire);
            int lastByte = wire.writerIndex() - 1;
            int corruptedByte = wire.getByte(lastByte) ^ 1;
            wire.writerIndex(lastByte);
            assertNull(rCodec.readFrames(wire));
            wire.writeByte(corruptedByte);
            assertThrows(IOException.class, () -> rCodec.readFrames(wire));
        } finally {
            wire.release();
        }
    }

    @Test
    void testMessageEncoding() throws IOException {
        byte[] wire = iMessage.encode();
        HandshakeMessage message1 = HandshakeMessage.parse(wire);
        assertEquals(123, message1.version);
        assertEquals("abcd", message1.name);
        assertEquals(3333, message1.listenPort);
        assertEquals(iMessage.caps, message1.caps);
    }

    @Test
    void testHandshake() throws IOException {
        RlpxConnection iConn =  new RlpxConnection(initiator.getSecrets(), from, toOut);
        RlpxConnection rConn =  new RlpxConnection(responder.getSecrets(), to, fromOut);
        iConn.sendProtocolHandshake(iMessage);
        rConn.handleNextMessage();
        HandshakeMessage receivedMessage = rConn.getHandshakeMessage();
        assertNotNull(receivedMessage);
        assertArrayEquals(iMessage.nodeId, receivedMessage.nodeId);
    }
}
