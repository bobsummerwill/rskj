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
package org.ethereum.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class FastByteComparisonsTest {

    @Test
    void equalBytesMatchesContentAndLength() {
        byte[] a = new byte[] { 0x00, 0x7f, (byte) 0x80, (byte) 0xff };
        byte[] b = new byte[] { 0x00, 0x7f, (byte) 0x80, (byte) 0xff };
        byte[] diff = new byte[] { 0x00, 0x7f, (byte) 0x81, (byte) 0xff };
        byte[] shorter = new byte[] { 0x00, 0x7f, (byte) 0x80 };

        assertTrue(FastByteComparisons.equalBytes(a, a));
        assertTrue(FastByteComparisons.equalBytes(a, b));
        assertTrue(FastByteComparisons.equalBytes(new byte[0], new byte[0]));
        assertFalse(FastByteComparisons.equalBytes(a, diff));
        assertFalse(FastByteComparisons.equalBytes(a, shorter));
    }

    @Test
    void compareToOrdersUnsignedBytesAndSlices() {
        byte[] low = new byte[] { 0x01, 0x7f, 0x00 };
        byte[] high = new byte[] { 0x01, (byte) 0x80, 0x00 };
        byte[] max = new byte[] { 0x01, (byte) 0xff, 0x00 };

        assertEquals(0, FastByteComparisons.compareTo(low, 0, low.length, low, 0, low.length));
        assertTrue(FastByteComparisons.compareTo(low, 0, low.length, high, 0, high.length) < 0);
        assertTrue(FastByteComparisons.compareTo(high, 0, high.length, low, 0, low.length) > 0);
        assertTrue(FastByteComparisons.compareTo(high, 0, high.length, max, 0, max.length) < 0);
        assertTrue(FastByteComparisons.compareTo(low, 0, 2, low, 0, 3) < 0);
        assertEquals(0, FastByteComparisons.compareTo(low, 2, 1, high, 2, 1));
        assertEquals(0, FastByteComparisons.compareTo(low, 3, 0, high, 3, 0));
    }
}
