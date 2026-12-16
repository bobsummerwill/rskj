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

import static org.ethereum.rpc.exception.RskJsonRpcRequestException.filterNotFound;

import co.rsk.util.HexUtils;
import org.ethereum.core.Block;
import org.ethereum.core.Transaction;
import org.ethereum.core.TransactionReceipt;
import org.ethereum.facade.Ethereum;
import org.ethereum.listener.EthereumListenerAdapter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Clock;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Created by ajlopez on 17/01/2018.
 */
public class FilterManager {

    private static final Logger logger = LoggerFactory.getLogger(FilterManager.class);

    private final long FILTER_TIMEOUT;
    private final long FILTER_CLEANUP_PERIOD;
    private final Clock clock;

    private final Map<String, Filter> installedFilters = new ConcurrentHashMap<>();

    private final AtomicLong latestFilterCleanup;

    public FilterManager(Ethereum eth) {
        this(eth, Duration.ofMinutes(5).toMillis(), Duration.ofMinutes(1).toMillis(), Clock.systemUTC());
    }

    public FilterManager(Ethereum eth, long filterTimeoutInMs, long filterCleanupPeriodInMs) {
        this(eth, filterTimeoutInMs, filterCleanupPeriodInMs, Clock.systemUTC());
    }

    FilterManager(Ethereum eth, long filterTimeoutInMs, long filterCleanupPeriodInMs, Clock clock) {
        FILTER_TIMEOUT = filterTimeoutInMs;
        FILTER_CLEANUP_PERIOD = filterCleanupPeriodInMs;
        this.clock = clock;
        this.latestFilterCleanup = new AtomicLong(clock.millis());
        eth.addListener(new EthereumListenerAdapter() {
            @Override
            public void onBlock(Block block, List<TransactionReceipt> receipts) {
                newBlockReceived(block);
            }

            @Override
            public void onPendingTransactionsReceived(List<Transaction> transactions) {
                newPendingTx(transactions);
            }
        });
    }

    public String registerFilter(Filter filter) {
        filtersCleanup();

        final var id = HexUtils.generateRandomUUIDToHexString();
        installedFilters.put(id, filter);

        logger.debug("[{}] installed with id: [{}]", filter.getClass().getSimpleName(), id);

        return id;
    }

    public boolean removeFilter(String id) {
        Filter filter = installedFilters.remove(id);
        boolean removed = filter != null;
        if (removed) {
            logger.debug("[{}] with id: [{}] uninstalled", filter.getClass().getSimpleName(), id);
        } else {
            logger.debug("Cannot uninstalled filter with id: [{}] - not found", id);
        }

        return removed;
    }

    public Object[] getFilterEvents(String id, boolean newEvents) {
        filtersCleanup();

        Filter filter = installedFilters.get(id);

        if (filter == null) {
            throw filterNotFound("filter not found");
        }

        if (newEvents) {
            return filter.getNewEvents();
        } else {
            return filter.getEvents();
        }
    }

    public void newBlockReceived(Block block) {
        filtersCleanup();

        for (Filter filter : installedFilters.values()) {
            filter.newBlockReceived(block);
        }
    }

    public void newPendingTx(List<Transaction> transactions) {
        filtersCleanup();

        for (Filter filter : installedFilters.values()) {
            for (Transaction tx : transactions) {
                filter.newPendingTx(tx);
            }
        }
    }

    private void filtersCleanup() {
        long now = clock.millis();
        long lastCleanup = latestFilterCleanup.get();

        if (lastCleanup + FILTER_CLEANUP_PERIOD > now || !latestFilterCleanup.compareAndSet(lastCleanup, now)) {
            return;
        }

        for (Map.Entry<String, Filter> entry : installedFilters.entrySet()) {
            Filter f = entry.getValue();

            if (f.hasExpired(FILTER_TIMEOUT)) {
                installedFilters.computeIfPresent(entry.getKey(), (id, current) -> {
                    if (current.hasExpired(FILTER_TIMEOUT)) {
                        logger.debug("[{}] with id: [{}] expired", current.getClass().getSimpleName(), id);
                        return null;
                    }
                    return current;
                });
            }
        }
    }
}
