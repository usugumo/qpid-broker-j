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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import ch.qos.logback.core.read.ListAppender;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Answers;

import org.apache.qpid.server.configuration.IllegalConfigurationException;
import org.apache.qpid.server.configuration.updater.TaskExecutorImpl;
import org.apache.qpid.server.model.BrokerImpl;
import org.apache.qpid.server.model.BrokerLogger;
import org.apache.qpid.server.model.SystemConfig;
import org.apache.qpid.server.model.VirtualHostLogger;
import org.apache.qpid.server.virtualhost.AbstractVirtualHost;
import org.apache.qpid.test.utils.UnitTestBase;

class LoggerShutdownTest extends UnitTestBase
{
    private static final int TIMEOUT_SECONDS = 5;

    private TaskExecutorImpl _executor;

    @BeforeEach
    void setUp()
    {
        _executor = new TaskExecutorImpl();
        _executor.start();
    }

    @AfterEach
    void tearDown()
    {
        _executor.stopImmediately();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void brokerCloseFinishesEveryLoggerAndTheContainerCallbackBeforeReportingFailures(final boolean fails)
            throws Exception
    {
        final List<String> calls = new ArrayList<>();
        final IllegalConfigurationException first = poolCloseFailure();
        final AssertionError second = new AssertionError("Second logger cleanup failed");
        final IllegalStateException callbackFailure = new IllegalStateException("Container cleanup failed");
        final BrokerImpl broker = mock(BrokerImpl.class, CALLS_REAL_METHODS);
        final SystemConfig<?> system = mock(SystemConfig.class);
        when(system.getOnContainerCloseTask()).thenReturn(() ->
        {
            calls.add("container");
            if (fails)
            {
                throw callbackFailure;
            }
        });
        set(broker, "_parent", system);
        set(broker, "_eventLogger", mock(EventLogger.class));
        final ListAppender<?> following = new ListAppender<>();
        following.start();
        final BrokerLogger<?> firstLogger = mock(BrokerLogger.class);
        final BrokerLogger<?> secondLogger = mock(BrokerLogger.class);
        final BrokerLogger<?> lastLogger = mock(BrokerLogger.class);
        doAnswer(invocation ->
        {
            calls.add("first");
            if (fails)
            {
                throw first;
            }
            return null;
        }).when(firstLogger).stopLogging();
        doAnswer(invocation ->
        {
            calls.add("second");
            if (fails)
            {
                throw second;
            }
            return null;
        }).when(secondLogger).stopLogging();
        doAnswer(invocation ->
        {
            calls.add("last");
            following.stop();
            return null;
        }).when(lastLogger).stopLogging();
        set(broker, "_brokerLoggersToClose", List.of(firstLogger, secondLogger, lastLogger));

        final CompletableFuture<Void> closed = invoke(broker, BrokerImpl.class, "onClose");
        if (fails)
        {
            assertSame(first, assertThrows(ExecutionException.class,
                    () -> closed.get(TIMEOUT_SECONDS, TimeUnit.SECONDS)).getCause());
            assertEquals(List.of(second, callbackFailure), List.of(first.getSuppressed()));
        }
        else
        {
            closed.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        }
        assertEquals(List.of("first", "second", "last", "container"), calls);
        assertFalse(following.isStarted());
    }

    @ParameterizedTest
    @CsvSource({"onClose,false", "onClose,true", "onDelete,false", "onDelete,true", "doStop,false", "doStop,true",
            "onRestartFailure,false", "onRestartFailure,true"})
    void virtualHostFinishesLoggingAndSubsequentCleanupBeforeReportingFailures(final String hook,
                                                                               final boolean fails) throws Exception
    {
        final List<String> calls = new ArrayList<>();
        final IllegalConfigurationException first = poolCloseFailure();
        final IllegalStateException nodeFailure = new IllegalStateException("System node cleanup failed");
        final AssertionError limiterFailure = new AssertionError("Connection limiter cleanup failed");

        final AbstractVirtualHost<?> host = mock(AbstractVirtualHost.class, invocation ->
        {
            if (invocation.getMethod().getName().equals("closeChildren"))
            {
                return CompletableFuture.completedFuture(null);
            }
            if (invocation.getMethod().getName().equals("setState"))
            {
                return null;
            }
            return CALLS_REAL_METHODS.answer(invocation);
        });
        doReturn("shutdown-test").when(host).getName();
        doReturn(_executor).when(host).getTaskExecutor();
        set(host, "_eventLogger", mock(EventLogger.class));
        set(host, "_acceptsConnections", new AtomicBoolean(true));
        set(host, "_connections", Set.of());
        service(host, "_dtxRegistry", calls, "dtx", null);
        service(host, "_networkConnectionScheduler", calls, "network", null);
        service(host, "_systemNodeRegistry", calls, "nodes", fails ? nodeFailure : null);
        service(host, "_connectionLimiter", calls, "limiter", fails ? limiterFailure : null);
        final VirtualHostLogger<?> firstLogger = mock(VirtualHostLogger.class);
        final VirtualHostLogger<?> lastLogger = mock(VirtualHostLogger.class);
        final ListAppender<?> following = new ListAppender<>();
        following.start();
        doAnswer(invocation ->
        {
            calls.add("first");
            if (fails)
            {
                throw first;
            }
            return null;
        }).when(firstLogger).stopLogging();
        doAnswer(invocation ->
        {
            calls.add("last");
            following.stop();
            return null;
        }).when(lastLogger).stopLogging();
        final List<VirtualHostLogger<?>> loggers = List.of(firstLogger, lastLogger);
        set(host, "_virtualHostLoggersToClose", loggers);
        doReturn(loggers).when(host).getChildren(VirtualHostLogger.class);

        final CompletableFuture<Void> closed = invoke(host, AbstractVirtualHost.class, hook);
        final boolean closeOrDelete = hook.equals("onClose") || hook.equals("onDelete");
        if (fails)
        {
            assertSame(first, assertThrows(ExecutionException.class,
                    () -> closed.get(TIMEOUT_SECONDS, TimeUnit.SECONDS)).getCause());
            assertEquals(closeOrDelete ? List.of(nodeFailure, limiterFailure) : List.of(limiterFailure),
                    List.of(first.getSuppressed()));
        }
        else
        {
            closed.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        }
        assertEquals(closeOrDelete ? List.of("dtx", "network", "first", "last", "nodes", "limiter") :
                List.of("network", "first", "last", "limiter"), calls);
        assertFalse(following.isStarted());
    }

    private IllegalConfigurationException poolCloseFailure()
    {
        return new IllegalConfigurationException("Unable to close JDBC logger connection provider",
                new SQLException("Controlled pool close failure"));
    }

    private void service(final Object host,
                         final String fieldName,
                         final List<String> calls,
                         final String name,
                         final Throwable failure) throws Exception
    {
        final Field field = field(host.getClass(), fieldName);
        field.set(host, mock(field.getType(), invocation ->
        {
            if (invocation.getMethod().getName().equals("close"))
            {
                calls.add(name);
                if (failure != null)
                {
                    throw failure;
                }
            }
            return Answers.RETURNS_DEFAULTS.answer(invocation);
        }));
    }

    private void set(final Object target, final String name, final Object value) throws Exception
    {
        field(target.getClass(), name).set(target, value);
    }

    private Field field(final Class<?> type, final String name) throws Exception
    {
        for (Class<?> current = type; current != null; current = current.getSuperclass())
        {
            try
            {
                final Field field = current.getDeclaredField(name);
                field.setAccessible(true);
                return field;
            }
            catch (final NoSuchFieldException ignore)
            {
                // continue through the hierarchy for inherited parent-owned services
            }
        }
        throw new NoSuchFieldException(name);
    }

    private CompletableFuture<Void> invoke(final Object target, final Class<?> type, final String hook) throws Exception
    {
        final Method method = type.getDeclaredMethod(hook);
        method.setAccessible(true);
        try
        {
            return (CompletableFuture<Void>) method.invoke(target);
        }
        catch (final InvocationTargetException e)
        {
            return CompletableFuture.failedFuture(e.getCause());
        }
    }
}
