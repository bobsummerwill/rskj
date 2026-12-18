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

import com.google.common.annotations.VisibleForTesting;
import org.ethereum.core.Block;
import org.ethereum.core.Transaction;

import java.time.Clock;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Created by ajlopez on 17/01/2018.
 */

public class Filter {

    private final Clock clock;
    private final List<FilterEvent> events = new ArrayList<>();
    private int processedEvents = 0;
    private volatile long accessTime;

    public Filter() {
        this(Clock.systemUTC());
    }

    Filter(Clock clock) {
        this.clock = clock;
        this.accessTime = clock.millis();
    }

    public boolean hasExpired(long timeout) {
        return accessTime + timeout <= clock.millis();
    }

    public synchronized Object[] getNewEvents() {
        this.accessTime = clock.millis();

        Object[] ret = events.subList(processedEvents, events.size()).stream().map(FilterEvent::getJsonEventObject).toArray();

        processedEvents = events.size();

        return ret;
    }

    public synchronized void clearEvents() {
        // Only client reads extend the idle timeout.
        events.clear();
        processedEvents = 0;
    }

    public synchronized Object[] getEvents() {
        this.accessTime = clock.millis();

        return events.stream().map(FilterEvent::getJsonEventObject).toArray();
    }

    @VisibleForTesting
    List<FilterEvent> getEventsInternal() {
        return new ArrayList<>(events);
    }

    protected synchronized void add(FilterEvent evt) {
        events.add(evt);
    }

    protected void reverseEvents() {
        Collections.reverse(this.events);
    }

    public void newBlockReceived(Block b) {
    }

    public void newPendingTx(Transaction tx) {
        // add TransactionReceipt for PendingTx
    }

    public interface FilterEvent {
        Object getJsonEventObject();
    }

    protected int eventsSize() {
        return events.size();
    }
}
