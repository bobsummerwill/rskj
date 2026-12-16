/*
 * This file is part of RskJ
 * Copyright (C) 2017 RSK Labs Ltd.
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

package co.rsk.util;

import java.time.Clock;

/**
 * Created by mario on 09/09/2016.
 */
public class CacheElement<T> {

    private final T value;
    private final long timeToLive;
    private final Clock clock;
    private volatile long lastAccess;

    public CacheElement(T value, Long timeToLive) {
        this(value, timeToLive, Clock.systemUTC());
    }

    CacheElement(T value, long timeToLive, Clock clock) {
        this.value = value;
        this.timeToLive = timeToLive;
        this.clock = clock;
        this.lastAccess = clock.millis();
    }

    public T value() {
        return value;
    }

    public void updateLastAccess() {
        this.lastAccess = clock.millis();
    }

    public Boolean hasExpired() {
        long now = clock.millis();
        return (now - this.lastAccess) >= this.timeToLive;
    }
}
