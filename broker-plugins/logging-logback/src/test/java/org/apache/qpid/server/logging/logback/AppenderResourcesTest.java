/*
 *
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 */
package org.apache.qpid.server.logging.logback;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import org.apache.qpid.test.utils.UnitTestBase;

class AppenderResourcesTest extends UnitTestBase
{
    private static final int CLEANUP_ATTEMPTS_WITH_RETRY = 2;

    @Test
    void failedActionsAreRetriedWithoutRepeatingSuccessfulCleanup()
    {
        final AppenderResources resources = new AppenderResources();
        final AtomicBoolean fail = new AtomicBoolean(true);
        final AtomicInteger firstCalls = new AtomicInteger();
        final AtomicInteger successfulCalls = new AtomicInteger();
        final AtomicInteger lastCalls = new AtomicInteger();
        final IllegalStateException first = new IllegalStateException("First cleanup failed");
        final AssertionError last = new AssertionError("Last cleanup failed");
        resources.add(() ->
        {
            firstCalls.incrementAndGet();
            if (fail.get())
            {
                throw first;
            }
        });
        resources.add(successfulCalls::incrementAndGet);
        resources.add(() ->
        {
            lastCalls.incrementAndGet();
            if (fail.get())
            {
                throw last;
            }
        });

        assertSame(first, assertThrows(IllegalStateException.class, resources::run));
        assertEquals(List.of(last), List.of(first.getSuppressed()));
        assertEquals(1, successfulCalls.get());
        assertEquals(1, lastCalls.get());
        fail.set(false);
        resources.run();
        resources.run();

        assertEquals(CLEANUP_ATTEMPTS_WITH_RETRY, firstCalls.get());
        assertEquals(1, successfulCalls.get());
        assertEquals(CLEANUP_ATTEMPTS_WITH_RETRY, lastCalls.get());
    }

    @Test
    void cleanupFailureNeverSuppressesItselfOrDuplicatesASuppressedFailure()
    {
        final IllegalStateException failure = new IllegalStateException("Cleanup failed");
        final IllegalStateException additional = new IllegalStateException("Other cleanup failed");

        assertSame(failure, AppenderResources.combine(failure, failure));
        AppenderResources.combine(failure, additional);
        AppenderResources.combine(failure, additional);

        assertEquals(List.of(additional), List.of(failure.getSuppressed()));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void deferredActionsFinishBeforeFollowingCleanupAndRetainOnlyFailedActions(final boolean fails)
    {
        final AppenderResources resources = new AppenderResources();
        final CompletableFuture<Void> deferred = new CompletableFuture<>();
        final AtomicInteger attempts = new AtomicInteger();
        final AtomicInteger followingCalls = new AtomicInteger();
        final IllegalStateException failure = new IllegalStateException("Deferred cleanup failed");
        resources.addAsync(() -> attempts.incrementAndGet() == 1 ? deferred :
                CompletableFuture.completedFuture(null));
        resources.add(followingCalls::incrementAndGet);

        final CompletableFuture<Throwable> completion = resources.runAsync();
        assertFalse(completion.isDone());
        assertEquals(0, followingCalls.get());
        if (fails)
        {
            deferred.completeExceptionally(failure);
        }
        else
        {
            deferred.complete(null);
        }
        assertSame(fails ? failure : null, completion.join());
        assertEquals(1, followingCalls.get());

        resources.run();
        resources.run();
        assertEquals(fails ? CLEANUP_ATTEMPTS_WITH_RETRY : 1, attempts.get());
        assertEquals(1, followingCalls.get());
    }

    @Test
    void deferredAndSynchronousFailuresAreAggregatedWithoutWrapping()
    {
        final AppenderResources resources = new AppenderResources();
        final CompletableFuture<Void> deferred = new CompletableFuture<>();
        final IllegalStateException first = new IllegalStateException("First cleanup failed");
        final AssertionError last = new AssertionError("Last cleanup failed");
        resources.add(() ->
        {
            throw first;
        });
        resources.addAsync(() -> deferred);
        resources.add(() ->
        {
            throw last;
        });

        final CompletableFuture<Throwable> completion = resources.runAsync();
        assertFalse(completion.isDone());
        deferred.completeExceptionally(first);

        assertSame(first, completion.join());
        assertEquals(List.of(last), List.of(first.getSuppressed()));
        assertNull(new AppenderResources().runAsync().join());
    }
}
