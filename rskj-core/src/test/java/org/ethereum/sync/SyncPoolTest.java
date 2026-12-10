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
package org.ethereum.sync;

import co.rsk.config.RskSystemProperties;
import co.rsk.core.BlockDifficulty;
import co.rsk.net.NodeBlockProcessor;
import co.rsk.net.discovery.PeerExplorer;
import co.rsk.net.discovery.table.NodeDistanceTable;
import co.rsk.scoring.PeerScoringManager;
import org.ethereum.core.Blockchain;
import org.ethereum.crypto.ECKey;
import org.ethereum.listener.EthereumListener;
import org.ethereum.net.NodeManager;
import org.ethereum.net.client.PeerClient;
import org.ethereum.net.rlpx.Node;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class SyncPoolTest {
    @Test
    void fillsFromConfiguredPeersBeforeDiscoveryStarts() {
        Node configured = new Node(new byte[]{1}, "127.0.0.1", 30303);
        RskSystemProperties config = mock(RskSystemProperties.class);
        when(config.isPeerDiscoveryEnabled()).thenReturn(true);
        when(config.peerActive()).thenReturn(List.of(configured));
        when(config.maxActivePeers()).thenReturn(1);
        PeerExplorer discovery = new PeerExplorer(List.of(), mock(Node.class), mock(NodeDistanceTable.class),
                mock(ECKey.class), 1000, 60000, 15000, 1, mock(PeerScoringManager.class), true, 0);
        Blockchain blockchain = mock(Blockchain.class);
        when(blockchain.getTotalDifficulty()).thenReturn(BlockDifficulty.ONE);
        PeerClient client = mock(PeerClient.class);
        SyncPool pool = new SyncPool(mock(EthereumListener.class), blockchain, config,
                new NodeManager(discovery, config), mock(NodeBlockProcessor.class), () -> client);

        pool.start();
        try {
            await().untilAsserted(() -> verify(client).connectAsync("127.0.0.1", 30303, "01"));
        } finally {
            pool.stop();
            discovery.dispose();
        }
    }
}
