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
package org.apache.qpid.server.logging;

import java.util.Collection;
import java.util.function.Consumer;

/** Finishes the parent's logging shutdown stage before reporting any cleanup failures. */
public final class LoggerCleanup
{
    private LoggerCleanup()
    {
        // utility class has private constructor
    }

    public static <T> void stopLogging(final Collection<T> loggers,
                                       final Consumer<T> stopLogger,
                                       final Runnable... subsequentCleanup)
    {
        Throwable failure = null;
        for (final T logger : loggers)
        {
            failure = run(failure, () -> stopLogger.accept(logger));
        }
        for (final Runnable action : subsequentCleanup)
        {
            failure = run(failure, action);
        }
        if (failure instanceof RuntimeException)
        {
            throw (RuntimeException) failure;
        }
        if (failure instanceof Error)
        {
            throw (Error) failure;
        }
    }

    private static Throwable run(final Throwable failure, final Runnable action)
    {
        try
        {
            action.run();
        }
        catch (final RuntimeException | Error e)
        {
            if (failure == null)
            {
                return e;
            }
            if (failure != e)
            {
                for (final Throwable suppressed : failure.getSuppressed())
                {
                    if (suppressed == e)
                    {
                        return failure;
                    }
                }
                failure.addSuppressed(e);
            }
        }
        return failure;
    }
}
