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

package org.ethereum.rpc;

import co.rsk.blockchain.utils.BlockGenerator;
import co.rsk.crypto.Keccak256;
import org.ethereum.core.Block;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Created by ajlopez on 17/01/2018.
 */
class NewBlockFilterTest {

    @Test
    void eventSnapshotsOnlyTheHashAndPreservesHistoryAcrossPolls() {
        NewBlockFilter filter = new NewBlockFilter();
        Block block = mock(Block.class);
        when(block.getHash()).thenReturn(Keccak256.ZERO_HASH);
        Object[] expected = {"0x0000000000000000000000000000000000000000000000000000000000000000"};

        filter.newBlockReceived(block);

        Assertions.assertArrayEquals(expected, filter.getNewEvents());
        Assertions.assertArrayEquals(new Object[0], filter.getNewEvents());
        Assertions.assertArrayEquals(expected, filter.getEvents());
        verify(block).getHash();
    }

    @Test
    void noEvents() {
        NewBlockFilter filter = new NewBlockFilter();

        Object[] result = filter.getEvents();

        Assertions.assertNotNull(result);
        Assertions.assertEquals(0, result.length);
    }

    @Test
    void oneBlockAndEvent() {
        NewBlockFilter filter = new NewBlockFilter();
        Block block = new BlockGenerator().getBlock(1);

        filter.newBlockReceived(block);

        Object[] result = filter.getEvents();

        Assertions.assertNotNull(result);
        Assertions.assertEquals(1, result.length);
        Assertions.assertEquals("0x" + block.getHash(), result[0]);
    }

    @Test
    void twoBlocksAndEvents() {
        NewBlockFilter filter = new NewBlockFilter();
        Block block1 = new BlockGenerator().getBlock(1);
        Block block2 = new BlockGenerator().getBlock(2);

        filter.newBlockReceived(block1);
        filter.newBlockReceived(block2);

        Object[] result = filter.getEvents();

        Assertions.assertNotNull(result);
        Assertions.assertEquals(2, result.length);
        Assertions.assertEquals("0x" + block1.getHash(), result[0]);
        Assertions.assertEquals("0x" + block2.getHash(), result[1]);
    }
}
