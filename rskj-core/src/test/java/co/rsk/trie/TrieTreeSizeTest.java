/*
 * This file is part of RskJ
 * Copyright (C) 2019 RSK Labs Ltd.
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

package co.rsk.trie;

import org.bouncycastle.util.encoders.Hex;
import org.ethereum.crypto.Keccak256Helper;
import org.ethereum.datasource.HashMapDB;
import org.hamcrest.MatcherAssert;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mockStatic;

class TrieTreeSizeTest {
    @Test
    void emptyChildrenSize() {
        Trie trie = new Trie();
        long emptyChildrenSize = trie.getChildrenSize().value;
        MatcherAssert.assertThat(emptyChildrenSize, is(0L));
    }

    @Test
    void childrenSizeShortValue() {
        Trie trie = new Trie()
                .put(new byte[]{0x00}, new byte[]{0x01})
                .put(new byte[]{0x01}, new byte[32]);
        MatcherAssert.assertThat(trie.getChildrenSize().value, is(35L));
    }

    @Test
    void childrenSizeLongValue() {
        Trie trie = new Trie()
                .put(new byte[]{0x00}, new byte[]{0x01})
                .put(new byte[]{0x01}, new byte[33]);
        MatcherAssert.assertThat(trie.getChildrenSize().value, is(71L));
    }

    @Test
    void messageLength_preservesEmbeddingBoundaryWithoutHashingChildren() {
        // The two leaves have 71 and 79 path bits after the fork, making their messages 44 and 45 bytes.
        byte[] rightKey = new byte[10];
        rightKey[0] = (byte) 0x80;
        Trie trie = new Trie().put(new byte[9], new byte[32]).put(rightKey, new byte[32]);

        try (MockedStatic<Keccak256Helper> hashing = mockStatic(Keccak256Helper.class, CALLS_REAL_METHODS)) {
            assertEquals(79, trie.getMessageLength());
            hashing.verifyNoInteractions();
        }

        assertEquals(89, trie.getChildrenSize().value);
        assertTrue(trie.getLeft().isEmbeddable());
        assertFalse(trie.getRight().isEmbeddable());
        // Keccak-256 of the RSKIP107 parent encoding, independently calculated with cast keccak.
        assertEquals("7435b14c5800f3296049205455ebaaa42808647de47e48e6d9388684e6b103f9", trie.getHash().toHexString());
    }

    @Test
    void messageLength_growsByTwoBytesAtTheFirstVarIntBoundary() {
        Trie trie = new Trie().put(new byte[]{0}, new byte[33]).put(new byte[]{1}, new byte[147]);
        assertEquals(252, trie.getChildrenSize().value);
        assertEquals(78, trie.getMessageLength());
        assertEquals(78, trie.toMessage().length);

        Trie updated = trie.put(new byte[]{1}, new byte[148]);
        assertEquals(253, updated.getChildrenSize().value);
        assertEquals(80, updated.getMessageLength());
        assertEquals(80, updated.toMessage().length);
    }

    @Test
    void messageLength_loadingChildAfterSizingKeepsItsHashReference() {
        HashMapDB db = new HashMapDB();
        String childHash = "e8cb922bd02c18efba0b0f8a59cff9d3a310037f94649af290c211e7e6395b10";
        db.put(Hex.decode(childHash), Hex.decode("40616263"));
        byte[] parent = Hex.decode("48" + childHash + "046162");
        Trie trie = Trie.fromMessage(parent, new TrieStoreImpl(db));

        assertEquals(36, trie.getMessageLength());
        assertFalse(trie.getLeft().wasLoaded());
        Trie child = trie.getLeft().getNode().orElseThrow();

        assertTrue(child.isEmbeddable());
        assertEquals("4e03657aea45a94fc7d47ba826c8d667c0d1e6e33a64a036ec44f58fa12d6c45", child.getValueHash().toHexString());
        assertEquals(36, trie.getMessageLength());
        assertArrayEquals(parent, trie.toMessage());
    }

    @Test
    void messageLength_orchidResolvesChildrenBeforeChoosingTheirEncoding() {
        HashMapDB db = new HashMapDB();
        String childHash = "f70d6afba0f31c451525b509295d88383b99201ef6cd4c3b41fa6b7c1ff5825d";
        db.put(Hex.decode(childHash), Hex.decode("020000000000616263"));
        byte[] parent = Hex.decode("020000010000" + childHash + "6162");
        Trie trie = Trie.fromMessage(parent, new TrieStoreImpl(db));

        assertEquals(9, trie.getMessageLength());
        assertArrayEquals(Hex.decode("4a0440616263046162"), trie.toMessage());
        assertArrayEquals(parent, trie.toMessageOrchid(false));
    }
}
