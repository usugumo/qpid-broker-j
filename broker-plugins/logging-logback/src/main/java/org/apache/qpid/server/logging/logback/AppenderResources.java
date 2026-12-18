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

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;

/**
 * Cleanup actions owned by one appender. The owner serializes cleanup attempts; successful actions are removed,
 * while failed actions remain available to the next attempt.
 */
public final class AppenderResources implements Runnable
{
    private final List<Supplier<CompletableFuture<Void>>> _actions = new ArrayList<>();

    public void add(final Runnable action)
    {
        Objects.requireNonNull(action, "Cleanup action must not be null");
        addAsync(() ->
        {
            action.run();
            return CompletableFuture.completedFuture(null);
        });
    }

    public synchronized void addAsync(final Supplier<CompletableFuture<Void>> action)
    {
        _actions.add(Objects.requireNonNull(action, "Cleanup action must not be null"));
    }

    @Override
    public void run()
    {
        rethrow(runAsync().join());
    }

    /**
     * Runs actions in order without waiting for deferred cleanup. The result completes normally with null on success,
     * or with the original aggregated failure, so synchronous callers can rethrow it without additional wrapping.
     */
    public CompletableFuture<Throwable> runAsync()
    {
        final List<Supplier<CompletableFuture<Void>>> actions;
        synchronized (this)
        {
            actions = new ArrayList<>(_actions);
        }
        CompletableFuture<Throwable> completion = CompletableFuture.completedFuture(null);
        for (final Supplier<CompletableFuture<Void>> action : actions)
        {
            completion = completion.thenCompose(failure -> runAction(action)
                    .thenApply(additional -> combine(failure, additional)));
        }
        return completion;
    }

    private CompletableFuture<Throwable> runAction(final Supplier<CompletableFuture<Void>> action)
    {
        final CompletableFuture<Void> completion;
        try
        {
            completion = Objects.requireNonNull(action.get(), "Cleanup completion must not be null");
        }
        catch (final RuntimeException | Error e)
        {
            return CompletableFuture.completedFuture(e);
        }
        return completion.handle((result, failure) ->
        {
            if (failure == null)
            {
                synchronized (this)
                {
                    _actions.removeIf(candidate -> candidate == action);
                }
            }
            return failure;
        });
    }

    public static Throwable combine(final Throwable failure, final Throwable additional)
    {
        if (failure == null)
        {
            return additional;
        }
        if (additional != null && failure != additional)
        {
            for (final Throwable suppressed : failure.getSuppressed())
            {
                if (suppressed == additional)
                {
                    return failure;
                }
            }
            failure.addSuppressed(additional);
        }
        return failure;
    }

    public static void rethrow(final Throwable failure)
    {
        if (failure instanceof RuntimeException)
        {
            throw (RuntimeException) failure;
        }
        if (failure instanceof Error)
        {
            throw (Error) failure;
        }
    }
}
