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
import java.util.Iterator;
import java.util.Map;
import java.util.concurrent.*;

/**
 * Created by mario on 09/09/2016.
 */
public class RskCustomCache<K, T> {

    private final long timeToLive;
    private final Clock clock;

    private final Map<K, CacheElement<T>> cache = new ConcurrentHashMap<>();

    private ScheduledExecutorService cacheTimer;

    public RskCustomCache(Long timeToLive) {
        this(timeToLive, Clock.systemUTC());
    }

    RskCustomCache(Long timeToLive, Clock clock) {
        this.timeToLive = timeToLive;
        this.clock = clock;
    }

    public synchronized void start() {
        if (cacheTimer != null) {
            return;
        }
        cacheTimer = Executors.newSingleThreadScheduledExecutor(r -> new Thread(r, "BlockHeaderCacheTimer"));
        cacheTimer.scheduleAtFixedRate(this::cleanUp, this.timeToLive, this.timeToLive, TimeUnit.MILLISECONDS);
    }

    public synchronized void stop() {
        if (cacheTimer != null) {
            cacheTimer.shutdown();
            cacheTimer = null;
        }
    }

    synchronized boolean isRunning() {
        return cacheTimer != null;
    }

    public void remove(K key) {
        this.cache.remove(key);
    }

    public void put(K key, T data) {
        this.cache.put(key, new CacheElement<>(data, this.timeToLive, this.clock));
    }

    public T get(K key) {
        T ret = null;
        CacheElement<T> element = this.cache.get(key);
        if (element != null) {
            element.updateLastAccess();
            ret = element.value();
        }
        return ret;
    }

    void cleanUp() {
        Iterator<Map.Entry<K, CacheElement<T>>> iter = this.cache.entrySet().iterator();
        while (iter.hasNext()) {
            Map.Entry<K, CacheElement<T>> entry = iter.next();
            if(entry.getValue().hasExpired()){
                iter.remove();
            }
        }
    }
}
