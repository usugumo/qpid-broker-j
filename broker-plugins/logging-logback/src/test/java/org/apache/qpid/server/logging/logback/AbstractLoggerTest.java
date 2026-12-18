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

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.net.InetSocketAddress;
import java.security.Principal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import javax.security.auth.Subject;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.LoggingEvent;
import ch.qos.logback.core.Appender;
import ch.qos.logback.core.Context;
import ch.qos.logback.core.read.ListAppender;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.LoggerFactory;

import org.apache.qpid.server.configuration.IllegalConfigurationException;
import org.apache.qpid.server.configuration.updater.TaskExecutor;
import org.apache.qpid.server.configuration.updater.TaskExecutorImpl;
import org.apache.qpid.server.logging.EventLogger;
import org.apache.qpid.server.logging.LogMessage;
import org.apache.qpid.server.logging.UnitTestMessageLogger;
import org.apache.qpid.server.model.Broker;
import org.apache.qpid.server.model.BrokerModel;
import org.apache.qpid.server.model.ConfiguredObject;
import org.apache.qpid.server.model.State;
import org.apache.qpid.server.model.VirtualHost;
import org.apache.qpid.server.model.VirtualHostNode;
import org.apache.qpid.server.security.SubjectExecutionContext;
import org.apache.qpid.server.security.auth.AuthenticatedPrincipal;
import org.apache.qpid.server.security.auth.ManagementConnectionPrincipal;
import org.apache.qpid.server.security.auth.UsernamePrincipal;
import org.apache.qpid.test.utils.UnitTestBase;

class AbstractLoggerTest extends UnitTestBase
{
    private static final int TIMEOUT_SECONDS = 5;
    private static final int INVALID_SOCKET_PORT = 0;
    private static final int MANAGEMENT_REMOTE_PORT = 12345;
    private static final int STOP_ATTEMPTS_WITH_RETRY = 2;
    private static final int STOP_ATTEMPTS_WITH_TWO_RETRIES = 3;
    private static final int ROLLBACK_ATTEMPTS_WITH_RETRY = 2;

    private static final Logger ROOT_LOGGER = (Logger) LoggerFactory.getLogger(Logger.ROOT_LOGGER_NAME);

    private final Set<Appender<ILoggingEvent>> _failAfterInitialization =
            Collections.newSetFromMap(new IdentityHashMap<>());
    private final List<AbstractLogger<?>> _loggers = new ArrayList<>();
    private final List<Appender<ILoggingEvent>> _appenders = new ArrayList<>();
    private TaskExecutor _taskExecutor;
    private Broker<?> _broker;

    @BeforeEach
    void setUp()
    {
        _taskExecutor = new TaskExecutorImpl();
        _taskExecutor.start();
        _broker = mock(Broker.class);
        when(_broker.getModel()).thenReturn(BrokerModel.getInstance());
        when(_broker.getChildExecutor()).thenReturn(_taskExecutor);
        doReturn(Broker.class).when(_broker).getCategoryClass();
        doReturn(Broker.class).when(_broker).getTypeClass();
    }

    @AfterEach
    void tearDown()
    {
        try
        {
            for (final Appender<ILoggingEvent> appender : _appenders)
            {
                if (appender instanceof DeferredAppender)
                {
                    final DeferredAppender deferred = (DeferredAppender) appender;
                    deferred.stop();
                    deferred._firstCleanup.complete(null);
                    deferred._retryCleanup.complete(null);
                }
            }
            for (final AbstractLogger<?> logger : _loggers)
            {
                logger.delete();
            }
        }
        finally
        {
            for (final Appender<ILoggingEvent> appender : _appenders)
            {
                ROOT_LOGGER.detachAppender(appender);
                if (appender.isStarted())
                {
                    appender.stop();
                }
            }
            _taskExecutor.stopImmediately();
        }
    }

    @ParameterizedTest
    @CsvSource({"false,silent", "true,silent", "false,throw", "true,throw", "false,partial", "true,partial"})
    void initialStartFailureRollsBack(final boolean virtualHost, final String mode)
    {
        final ListAppender<ILoggingEvent> appender = spy(new ListAppender<ILoggingEvent>());
        final IllegalStateException failure = new IllegalStateException("Startup failed");
        doAnswer(invocation ->
        {
            if ("partial".equals(mode))
            {
                invocation.callRealMethod();
            }
            if (!"silent".equals(mode))
            {
                throw failure;
            }
            return null;
        }).when(appender).start();
        final AbstractLogger<?> logger = virtualHost ? createVirtualHostLogger(appender) :
                createBrokerLogger(List.of(appender));
        final StartupAppender startup = spy(new StartupAppender());
        startup.setContext(ROOT_LOGGER.getLoggerContext());
        startup.start();
        ROOT_LOGGER.addAppender(startup);
        try
        {
            logger.open();

            assertEquals(State.ERRORED, logger.getState());
            assertNull(logger.getAppender());
            assertFalse(ROOT_LOGGER.isAttached(appender));
            assertFalse(appender.isStarted());
            verify(appender).stop();
            verify(startup, never()).replayAccumulatedEvents(appender);
        }
        finally
        {
            ROOT_LOGGER.detachAppender(startup);
            startup.stop();
        }
    }

    @Test
    void failedCreationDeletesTheLogger()
    {
        final ListAppender<ILoggingEvent> appender = spy(new ListAppender<ILoggingEvent>());
        doAnswer(invocation -> null).when(appender).start();
        final AbstractBrokerLogger<?> logger = createBrokerLogger(List.of(appender));

        assertThrows(IllegalConfigurationException.class, logger::create);

        assertEquals(State.DELETED, logger.getState());
        assertFalse(ROOT_LOGGER.isAttached(appender));
        verify(appender).stop();
    }

    @Test
    void factoryStartedAppenderIsNotStartedTwice()
    {
        final ListAppender<ILoggingEvent> appender = spy(new ListAppender<ILoggingEvent>());
        appender.start();
        final AbstractBrokerLogger<?> logger = createBrokerLogger(List.of(appender));

        logger.open();

        assertEquals(State.ACTIVE, logger.getState());
        assertSame(appender, logger.getAppender());
        verify(appender).start();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void stopDuringInitialStartPreventsAttachment(final boolean duringFactory) throws Exception
    {
        final ListAppender<ILoggingEvent> appender = spy(new ListAppender<ILoggingEvent>());
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        if (!duringFactory)
        {
            doAnswer(invocation ->
            {
                entered.countDown();
                assertTrue(release.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
                return invocation.callRealMethod();
            }).when(appender).start();
        }
        final AbstractBrokerLogger<?> logger = new AbstractBrokerLogger(
                Map.of(ConfiguredObject.NAME, getTestName()), _broker)
        {
            @Override
            protected Appender<ILoggingEvent> createAppenderInstance(final Context context)
            {
                if (duringFactory)
                {
                    entered.countDown();
                    assertDoesNotThrow(() -> assertTrue(release.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)));
                }
                return appender;
            }
        };
        _loggers.add(logger);
        _appenders.add(appender);
        final CompletableFuture<Void> open = logger.openAsync();
        try
        {
            assertTrue(entered.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            logger.stopLogging();
            assertNull(logger.getAppender());
            verify(appender, never()).stop();
        }
        finally
        {
            release.countDown();
            open.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        }
        assertEquals(State.ERRORED, logger.getState());
        assertFalse(ROOT_LOGGER.isAttached(appender));
        assertFalse(appender.isStarted());
        verify(appender).stop();
    }

    @Test
    void failedSocketStartupRestoresContextPropertiesAndCanRetry()
    {
        final Context context = ROOT_LOGGER.getLoggerContext();
        final String key = getTestClassName() + "." + getTestName();
        context.putProperty(key, "original");
        final BrokerLogbackSocketLoggerImpl logger = new BrokerLogbackSocketLoggerImpl(
                Map.of(ConfiguredObject.NAME, getTestName(), BrokerLogbackSocketLogger.PORT, INVALID_SOCKET_PORT,
                        BrokerLogbackSocketLogger.REMOTE_HOST, "127.0.0.1",
                        BrokerLogbackSocketLogger.CONTEXT_PROPERTIES, Map.of(key, "attempt")), _broker);
        _loggers.add(logger);
        try
        {
            logger.open();
            assertEquals(State.ERRORED, logger.getState());
            assertNull(logger.getAppender());
            assertEquals("original", context.getProperty(key));

            logger.setAttributes(Map.of(BrokerLogbackSocketLogger.PORT, findFreePort()));
            logger.open();
            assertEquals(State.ACTIVE, logger.getState());
            assertTrue(logger.getAppender().isStarted());
            assertEquals("attempt", context.getProperty(key));
            logger.delete();
            assertEquals("original", context.getProperty(key));
        }
        finally
        {
            context.putProperty(key, null);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void stopDuringPostCommitWaitsUntilPublicationFinishes(final boolean delete) throws Exception
    {
        final ListAppender<ILoggingEvent> appender = spy(new ListAppender<ILoggingEvent>());
        final Runnable postCommit = mock(Runnable.class);
        final AtomicReference<CompletableFuture<Void>> deletion = new AtomicReference<>();
        final AbstractBrokerLogger<?> logger = new AbstractBrokerLogger(
                Map.of(ConfiguredObject.NAME, getTestName()), _broker)
        {
            @Override
            protected Appender<ILoggingEvent> createAppenderInstance(final Context context)
            {
                return appender;
            }

            @Override
            protected void configureAppenderInstance(final Context context, final Appender candidate)
            {
                addAppenderPostCommit(candidate, () ->
                {
                    postCommit.run();
                    if (delete)
                    {
                        deletion.set(deleteAsync());
                        assertFalse(deletion.get().isDone());
                    }
                    else
                    {
                        assertDoesNotThrow(() -> CompletableFuture.runAsync(this::stopLogging)
                                .get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
                    }
                    verify(appender, never()).stop();
                });
            }
        };
        _loggers.add(logger);
        _appenders.add(appender);

        logger.open();
        if (delete)
        {
            deletion.get().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertEquals(State.DELETED, logger.getState());
        }
        else
        {
            assertEquals(State.ERRORED, logger.getState());
        }
        assertFalse(ROOT_LOGGER.isAttached(appender));
        assertFalse(appender.isStarted());
        verify(postCommit).run();
        verify(appender).stop();
    }

    @Test
    void cancellingSocketReplacementDoesNotRestoreStoppedLoggerProperties()
    {
        final Context context = ROOT_LOGGER.getLoggerContext();
        final String key = getTestClassName() + "." + getTestName();
        context.putProperty(key, "original");
        final AtomicBoolean first = new AtomicBoolean(true);
        final BrokerLogbackSocketLoggerImpl logger = new BrokerLogbackSocketLoggerImpl(
                Map.of(ConfiguredObject.NAME, getTestName(), BrokerLogbackSocketLogger.PORT, findFreePort(),
                        BrokerLogbackSocketLogger.REMOTE_HOST, "127.0.0.1",
                        BrokerLogbackSocketLogger.CONTEXT_PROPERTIES, Map.of(key, "attempt")), _broker)
        {
            @Override
            protected void postResolveChildren()
            {
                super.postResolveChildren();
                if (first.getAndSet(false))
                {
                    throw new IllegalStateException("Open failed after successful socket initialization");
                }
            }

            @Override
            protected void configureAppenderInstance(final Context loggerContext,
                                                     final Appender<ILoggingEvent> appender)
            {
                super.configureAppenderInstance(loggerContext, appender);
                if (!first.get())
                {
                    stopLogging();
                }
            }
        };
        _loggers.add(logger);
        try
        {
            logger.open();
            assertEquals(State.ERRORED, logger.getState());
            assertEquals("attempt", context.getProperty(key));
            logger.open();
            assertNull(logger.getAppender());
            assertEquals("original", context.getProperty(key));
        }
        finally
        {
            logger.stopLogging();
            context.putProperty(key, null);
        }
    }

    @ParameterizedTest
    @CsvSource({"false,false", "false,true", "true,false", "true,true"})
    void deletionRequestedDuringInitialStartWaitsForCleanup(final boolean cleanupFails, final boolean anonymous)
            throws Exception
    {
        final ListAppender<ILoggingEvent> appender = spy(new ListAppender<ILoggingEvent>());
        final AbstractBrokerLogger<?> logger = createBrokerLogger(List.of(appender));
        final AtomicReference<CompletableFuture<Void>> deletion = new AtomicReference<>();
        final AtomicReference<Subject> completionSubject = new AtomicReference<>();
        final Subject requester = anonymous ? null : createManagementSubject("deleting-admin");
        final Subject publisher = createManagementSubject("starting-admin");
        final IllegalStateException failure = new IllegalStateException("Initial cleanup failed");
        final AtomicBoolean fail = new AtomicBoolean(cleanupFails);
        doAnswer(invocation ->
        {
            if (fail.get())
            {
                throw failure;
            }
            return invocation.callRealMethod();
        }).when(appender).stop();
        doAnswer(invocation ->
        {
            deletion.set(SubjectExecutionContext.withSubjectUnchecked(requester, logger::deleteAsync));
            deletion.get().whenComplete((result, error) ->
                    completionSubject.set(SubjectExecutionContext.currentSubject()));
            assertFalse(deletion.get().isDone());
            assertFalse(ROOT_LOGGER.isAttached(appender));
            return invocation.callRealMethod();
        }).when(appender).start();

        SubjectExecutionContext.withSubject(publisher, logger::open);
        try
        {
            if (cleanupFails)
            {
                assertSame(failure, assertThrows(ExecutionException.class,
                        () -> deletion.get().get(TIMEOUT_SECONDS, TimeUnit.SECONDS)).getCause());
                assertFalse(logger.getState() == State.DELETED);
                fail.set(false);
                SubjectExecutionContext.withSubject(requester, logger::delete);
            }
            else
            {
                deletion.get().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            }
            assertEquals(State.DELETED, logger.getState());
            assertEquals(anonymous ? null : "deleting-admin", logger.getLastUpdatedBy());
            assertSame(requester, completionSubject.get());
            assertFalse(appender.isStarted());
            assertFalse(ROOT_LOGGER.isAttached(appender));
        }
        finally
        {
            fail.set(false);
        }
    }

    @Test
    void initialStartErrorStillCleansUpAndPreservesTheError()
    {
        final ListAppender<ILoggingEvent> appender = spy(new ListAppender<ILoggingEvent>());
        final AssertionError failure = new AssertionError("Start failed after acquiring resources");
        doAnswer(invocation ->
        {
            invocation.callRealMethod();
            throw failure;
        }).when(appender).start();
        final AbstractBrokerLogger<?> logger = createBrokerLogger(List.of(appender));

        assertSame(failure, assertThrows(AssertionError.class, logger::open));
        assertFalse(appender.isStarted());
        assertNull(logger.getAppender());
        verify(appender).stop();
    }

    @Test
    void sameNameLoggersOwnSeparateAppenders()
    {
        final ListAppender<ILoggingEvent> brokerAppender = new ListAppender<>();
        final ListAppender<ILoggingEvent> firstAppender = new ListAppender<>();
        final ListAppender<ILoggingEvent> secondAppender = new ListAppender<>();
        final AbstractBrokerLogger<?> brokerLogger = createBrokerLogger(List.of(brokerAppender));
        final AbstractVirtualHostLogger<?> firstLogger = createVirtualHostLogger(firstAppender);
        final AbstractVirtualHostLogger<?> secondLogger = createVirtualHostLogger(secondAppender);
        brokerLogger.open();
        firstLogger.open();
        secondLogger.open();

        assertSame(brokerAppender, brokerLogger.getAppender());
        assertSame(firstAppender, firstLogger.getAppender());
        assertSame(secondAppender, secondLogger.getAppender());
        secondLogger.stopLogging();
        secondLogger.stopLogging();

        assertNull(secondLogger.getAppender());
        assertFalse(ROOT_LOGGER.isAttached(secondAppender));
        assertFalse(secondAppender.isStarted());
        assertTrue(ROOT_LOGGER.isAttached(firstAppender));
        assertTrue(firstAppender.isStarted());
        assertTrue(ROOT_LOGGER.isAttached(brokerAppender));
        assertTrue(brokerAppender.isStarted());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void renameKeepsAppenderOwnership(final boolean delete)
    {
        final ListAppender<ILoggingEvent> appender = new ListAppender<>();
        final AbstractBrokerLogger<?> logger = createBrokerLogger(List.of(appender));
        logger.open();
        final String newName = getTestName() + "-renamed";
        logger.setAttributes(Map.of(ConfiguredObject.NAME, newName));

        assertEquals(newName, logger.getName());
        assertSame(appender, logger.getAppender());
        if (delete)
        {
            logger.delete();
        }
        else
        {
            logger.stopLogging();
        }

        assertNull(logger.getAppender());
        assertFalse(ROOT_LOGGER.isAttached(appender));
        assertFalse(appender.isStarted());
    }

    @Test
    void concurrentStopReleasesOwnershipBeforeStopping() throws Exception
    {
        final ListAppender<ILoggingEvent> appender = spy(new ListAppender<ILoggingEvent>());
        final AbstractBrokerLogger<?> logger = createBrokerLogger(List.of(appender));
        logger.open();
        final CountDownLatch stopping = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        doAnswer(invocation ->
        {
            stopping.countDown();
            assertTrue(release.await(TIMEOUT_SECONDS, TimeUnit.SECONDS), "Concurrent stop did not return");
            return invocation.callRealMethod();
        }).when(appender).stop();

        final CompletableFuture<Void> firstStop = CompletableFuture.runAsync(logger::stopLogging);
        try
        {
            assertTrue(stopping.await(TIMEOUT_SECONDS, TimeUnit.SECONDS), "Appender did not start stopping");
            assertFalse(ROOT_LOGGER.isAttached(appender));
            assertNull(logger.getAppender());
            logger.stopLogging();
        }
        finally
        {
            release.countDown();
            firstStop.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        }
        verify(appender).stop();
    }

    @ParameterizedTest
    @CsvSource({"false, false", "false, true", "true, false", "true, true"})
    void failedStopCanBeRetried(final boolean stoppedBeforeFailure, final boolean throwError)
    {
        final ListAppender<ILoggingEvent> appender = spy(new ListAppender<ILoggingEvent>());
        final AbstractBrokerLogger<?> logger = createBrokerLogger(List.of(appender));
        final Throwable failure = throwError
                ? new AssertionError("Stop failed")
                : new IllegalStateException("Stop failed");
        doAnswer(invocation ->
        {
            if (stoppedBeforeFailure)
            {
                invocation.callRealMethod();
            }
            throw failure;
        }).doCallRealMethod().when(appender).stop();
        logger.open();

        assertSame(failure, assertThrows(failure.getClass(), logger::stopLogging));
        assertNull(logger.getAppender());
        assertFalse(ROOT_LOGGER.isAttached(appender));
        assertEquals(!stoppedBeforeFailure, appender.isStarted());

        logger.stopLogging();
        logger.stopLogging();

        assertFalse(appender.isStarted());
        verify(appender, times(STOP_ATTEMPTS_WITH_RETRY)).stop();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void deleteRetriesFailedStop(final boolean failedDuringDelete)
    {
        final ListAppender<ILoggingEvent> appender = spy(new ListAppender<ILoggingEvent>());
        final AbstractBrokerLogger<?> logger = createBrokerLogger(List.of(appender));
        doThrow(new IllegalStateException("Stop failed")).doCallRealMethod().when(appender).stop();
        logger.open();

        if (failedDuringDelete)
        {
            assertThrows(IllegalStateException.class, logger::delete);
        }
        else
        {
            assertThrows(IllegalStateException.class, logger::stopLogging);
        }
        logger.delete();

        assertEquals(State.DELETED, logger.getState());
        assertNull(logger.getAppender());
        assertFalse(ROOT_LOGGER.isAttached(appender));
        assertFalse(appender.isStarted());
        verify(appender, times(STOP_ATTEMPTS_WITH_RETRY)).stop();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void deletionWaitsForConcurrentStop(final boolean fails) throws Exception
    {
        final ListAppender<ILoggingEvent> appender = spy(new ListAppender<ILoggingEvent>());
        final AbstractBrokerLogger<?> logger = createBrokerLogger(List.of(appender));
        final IllegalStateException failure = new IllegalStateException("Concurrent stop failed");
        final CountDownLatch stopping = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        doAnswer(invocation ->
        {
            stopping.countDown();
            assertTrue(release.await(TIMEOUT_SECONDS, TimeUnit.SECONDS), "Stop was not released");
            if (fails)
            {
                throw failure;
            }
            return invocation.callRealMethod();
        }).doCallRealMethod().when(appender).stop();
        logger.open();

        final CompletableFuture<Void> stop = CompletableFuture.runAsync(logger::stopLogging);
        try
        {
            assertTrue(stopping.await(TIMEOUT_SECONDS, TimeUnit.SECONDS), "Appender did not start stopping");
            final CompletableFuture<Void> deletion = logger.deleteAsync();
            assertEquals(State.ACTIVE, CompletableFuture.supplyAsync(logger::getState, _taskExecutor)
                    .get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertFalse(deletion.isDone(), "Deletion must wait for the outstanding stop");
            assertEquals(State.ACTIVE, logger.getDesiredState());
            assertNull(logger.getAppender());
            logger.stopLogging();
            release.countDown();

            if (fails)
            {
                assertSame(failure, assertThrows(ExecutionException.class, () ->
                        stop.get(TIMEOUT_SECONDS, TimeUnit.SECONDS)).getCause());
                assertSame(failure, assertThrows(ExecutionException.class, () ->
                        deletion.get(TIMEOUT_SECONDS, TimeUnit.SECONDS)).getCause());
                assertEquals(State.ACTIVE, logger.getState());
                assertEquals(State.ACTIVE, logger.getDesiredState());
                assertTrue(appender.isStarted());
                logger.delete();
                verify(appender, times(STOP_ATTEMPTS_WITH_RETRY)).stop();
            }
            else
            {
                stop.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                deletion.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                verify(appender).stop();
            }

            assertEquals(State.DELETED, logger.getState());
            assertFalse(appender.isStarted());
        }
        finally
        {
            release.countDown();
            stop.handle((result, error) -> null).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        }
    }

    @ParameterizedTest
    @CsvSource({"false, false", "false, true", "true, false", "true, true"})
    void deletionPreservesRequesterSubjectDuringConcurrentStop(final boolean fails, final boolean anonymous)
            throws Exception
    {
        final ListAppender<ILoggingEvent> appender = spy(new ListAppender<ILoggingEvent>());
        final AbstractBrokerLogger<?> logger = createBrokerLogger(List.of(appender));
        final UnitTestMessageLogger audit = new UnitTestMessageLogger(true);
        when(_broker.getEventLogger()).thenReturn(new EventLogger(audit));
        logger.open();
        audit.clearLogMessages();

        final Subject requester = anonymous ? null : createManagementSubject("deleting-admin");
        final Subject publisher = createManagementSubject("logging-publisher");
        final String expectedActor = SubjectExecutionContext.withSubjectUnchecked(requester, LogMessage::getActor);
        final IllegalStateException failure = new IllegalStateException("Concurrent stop failed");
        final CountDownLatch stopping = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        doAnswer(invocation ->
        {
            stopping.countDown();
            assertTrue(release.await(TIMEOUT_SECONDS, TimeUnit.SECONDS), "Stop was not released");
            if (fails)
            {
                throw failure;
            }
            return invocation.callRealMethod();
        }).doCallRealMethod().when(appender).stop();

        final CompletableFuture<Void> stop = CompletableFuture.runAsync(() ->
                SubjectExecutionContext.withSubject(publisher, () ->
                {
                    try
                    {
                        logger.stopLogging();
                    }
                    finally
                    {
                        assertSame(publisher, SubjectExecutionContext.currentSubject());
                    }
                }));
        try
        {
            assertTrue(stopping.await(TIMEOUT_SECONDS, TimeUnit.SECONDS), "Appender did not start stopping");
            final CompletableFuture<Void> deletion = SubjectExecutionContext
                    .withSubjectUnchecked(requester, logger::deleteAsync);
            final CompletableFuture<Subject> completionSubject = deletion.handle((result, error) ->
                    SubjectExecutionContext.currentSubject());
            assertEquals(State.ACTIVE,
                    CompletableFuture.supplyAsync(logger::getState, _taskExecutor)
                            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertFalse(deletion.isDone(), "Deletion must wait for the outstanding stop");
            release.countDown();
            // A waiter on deletion itself can run its dependent callbacks, so await the observer first.
            assertSame(requester, completionSubject.get(TIMEOUT_SECONDS, TimeUnit.SECONDS));

            if (fails)
            {
                assertSame(failure, assertThrows(ExecutionException.class, () ->
                        stop.get(TIMEOUT_SECONDS, TimeUnit.SECONDS)).getCause());
            }
            else
            {
                stop.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            }
            assertEquals(fails ? State.ACTIVE : State.DELETED,
                    CompletableFuture.supplyAsync(logger::getState, _taskExecutor)
                            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            if (fails)
            {
                assertSame(failure, assertThrows(ExecutionException.class, () ->
                        deletion.get(TIMEOUT_SECONDS, TimeUnit.SECONDS)).getCause());
            }
            else
            {
                deletion.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                assertEquals(anonymous ? null : "deleting-admin", logger.getLastUpdatedBy());
            }
            final List<String> messages = audit.getLogMessages().stream().map(Object::toString)
                    .filter(message -> message.contains(" : Delete : ")).toList();
            assertEquals(1, messages.size());
            assertTrue(messages.get(0).startsWith(expectedActor), messages.toString());
            assertTrue(messages.get(0).endsWith(" : Delete : " + (fails ? "FAILURE" : "SUCCESS")),
                    messages.toString());
        }
        finally
        {
            release.countDown();
            stop.handle((result, error) -> null).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void deletionObservesRetiredOrRejectedAppenderCleanup(final boolean rejected) throws Exception
    {
        final ListAppender<ILoggingEvent> original = createAppenderAfterWhichOpenFails();
        final ListAppender<ILoggingEvent> replacement = rejected
                ? createAppenderThatStartsThenThrows()
                : spy(new ListAppender<ILoggingEvent>());
        final AbstractBrokerLogger<?> logger = createBrokerLogger(List.of(original, replacement));
        final ListAppender<ILoggingEvent> pending = rejected ? replacement : original;
        final ListAppender<ILoggingEvent> active = rejected ? original : replacement;
        final CountDownLatch stopping = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final IllegalStateException failure = new IllegalStateException("Pending cleanup failed");
        doThrow(failure).doAnswer(invocation ->
        {
            stopping.countDown();
            assertTrue(release.await(TIMEOUT_SECONDS, TimeUnit.SECONDS), "Pending cleanup was not released");
            throw failure;
        }).doCallRealMethod().when(pending).stop();
        logger.open();
        logger.open();
        assertSame(active, logger.getAppender());

        final CompletableFuture<Void> stop = CompletableFuture.runAsync(logger::stopLogging);
        try
        {
            assertTrue(stopping.await(TIMEOUT_SECONDS, TimeUnit.SECONDS), "Pending cleanup was not retried");
            final CompletableFuture<Void> deletion = logger.deleteAsync();
            assertEquals(State.ERRORED,
                    CompletableFuture.supplyAsync(logger::getState, _taskExecutor)
                            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertFalse(deletion.isDone());
            release.countDown();

            assertSame(failure, assertThrows(ExecutionException.class, () ->
                    stop.get(TIMEOUT_SECONDS, TimeUnit.SECONDS)).getCause());
            assertSame(failure, assertThrows(ExecutionException.class, () ->
                    deletion.get(TIMEOUT_SECONDS, TimeUnit.SECONDS)).getCause());
            assertEquals(State.ERRORED, logger.getState());
            assertEquals(State.ACTIVE, logger.getDesiredState());
            assertFalse(active.isStarted());
            assertTrue(pending.isStarted());

            logger.delete();

            assertEquals(State.DELETED, logger.getState());
            assertFalse(pending.isStarted());
            verify(active).stop();
            verify(pending, times(STOP_ATTEMPTS_WITH_TWO_RETRIES)).stop();
        }
        finally
        {
            release.countDown();
            stop.handle((result, error) -> null).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        }
    }

    @Test
    void deletionRequestedDuringStopCompletesOutsideAppenderLock() throws Exception
    {
        final ListAppender<ILoggingEvent> appender = spy(new ListAppender<ILoggingEvent>());
        final AbstractBrokerLogger<?> logger = createBrokerLogger(List.of(appender));
        final CompletableFuture<CompletableFuture<Void>> deletionResult = new CompletableFuture<>();
        doAnswer(invocation ->
        {
            final CompletableFuture<Void> deletion = logger.deleteAsync();
            deletionResult.complete(deletion.thenRun(() -> assertDoesNotThrow(() ->
                    CompletableFuture.runAsync(logger::stopLogging).get(TIMEOUT_SECONDS, TimeUnit.SECONDS))));
            assertFalse(deletion.isDone(), "Reentrant deletion must observe the current stop");
            return invocation.callRealMethod();
        }).doCallRealMethod().when(appender).stop();
        logger.open();

        CompletableFuture.runAsync(logger::stopLogging, _taskExecutor).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        deletionResult.get(TIMEOUT_SECONDS, TimeUnit.SECONDS).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

        assertEquals(State.DELETED, logger.getState());
        assertFalse(appender.isStarted());
        logger.stopLogging();
        verify(appender).stop();
    }

    @Test
    void concurrentRetrySkipsAppenderBeingStopped() throws Exception
    {
        final ListAppender<ILoggingEvent> appender = spy(new ListAppender<ILoggingEvent>());
        final AbstractBrokerLogger<?> logger = createBrokerLogger(List.of(appender));
        final CountDownLatch stopping = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        doThrow(new IllegalStateException("Stop failed")).doAnswer(invocation ->
        {
            stopping.countDown();
            assertTrue(release.await(TIMEOUT_SECONDS, TimeUnit.SECONDS), "Concurrent retry did not return");
            return invocation.callRealMethod();
        }).when(appender).stop();
        logger.open();
        assertThrows(IllegalStateException.class, logger::stopLogging);

        final CompletableFuture<Void> retry = CompletableFuture.runAsync(logger::stopLogging);
        try
        {
            assertTrue(stopping.await(TIMEOUT_SECONDS, TimeUnit.SECONDS), "Pending appender was not retried");
            assertNull(logger.getAppender());
            logger.stopLogging();
        }
        finally
        {
            release.countDown();
            retry.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        }

        assertFalse(appender.isStarted());
        verify(appender, times(STOP_ATTEMPTS_WITH_RETRY)).stop();
    }

    @Test
    void reentrantStopSkipsAppenderBeingStopped()
    {
        final ListAppender<ILoggingEvent> appender = spy(new ListAppender<ILoggingEvent>());
        final AbstractBrokerLogger<?> logger = createBrokerLogger(List.of(appender));
        doAnswer(invocation ->
        {
            assertNull(logger.getAppender());
            logger.stopLogging();
            return invocation.callRealMethod();
        }).when(appender).stop();
        logger.open();

        logger.stopLogging();

        assertFalse(appender.isStarted());
        verify(appender).stop();
    }

    @Test
    void retryReleasesPreviouslyOwnedAppender()
    {
        final ListAppender<ILoggingEvent> firstAppender = createAppenderAfterWhichOpenFails();
        final ListAppender<ILoggingEvent> secondAppender = spy(new ListAppender<ILoggingEvent>());
        doAnswer(invocation ->
        {
            assertTrue(ROOT_LOGGER.isAttached(firstAppender));
            assertTrue(firstAppender.isStarted());
            assertFalse(ROOT_LOGGER.isAttached(secondAppender));
            return invocation.callRealMethod();
        }).when(secondAppender).start();
        final AbstractBrokerLogger<?> logger = createBrokerLogger(List.of(firstAppender, secondAppender));

        logger.open();
        assertEquals(State.ERRORED, logger.getState());
        logger.open();

        assertEquals(State.ACTIVE, logger.getState());
        assertFalse(ROOT_LOGGER.isAttached(firstAppender));
        assertFalse(firstAppender.isStarted());
        assertSame(secondAppender, logger.getAppender());
        assertTrue(ROOT_LOGGER.isAttached(secondAppender));
        assertTrue(secondAppender.isStarted());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void retryCleansUpBeforeConstructingAppender(final boolean failedStop)
    {
        final ListAppender<ILoggingEvent> original = failedStop ? createAppenderAfterWhichOpenFails() :
                spy(new ListAppender<ILoggingEvent>());
        if (!failedStop)
        {
            doThrow(new IllegalStateException("Appender could not start")).when(original).start();
        }
        final ListAppender<ILoggingEvent> replacement = spy(new ListAppender<ILoggingEvent>());
        final AtomicBoolean failCleanup = new AtomicBoolean(true);
        final IllegalStateException failure = new IllegalStateException("Original cleanup failed");
        doAnswer(invocation ->
        {
            if (failCleanup.get())
            {
                throw failure;
            }
            return invocation.callRealMethod();
        }).when(original).stop();
        final List<Appender<ILoggingEvent>> constructed = new ArrayList<>();
        final Iterator<Appender<ILoggingEvent>> instances =
                List.<Appender<ILoggingEvent>>of(original, replacement).iterator();
        final Map<String, Object> attributes = Map.of(ConfiguredObject.NAME, getTestName());
        final AbstractBrokerLogger<?> logger = new AbstractBrokerLogger(attributes, _broker)
        {
            @Override
            protected void postResolveChildren()
            {
                super.postResolveChildren();
                if (_failAfterInitialization.remove(getAppender()))
                {
                    throw new IllegalStateException("Open failed after appender initialization");
                }
            }

            @Override
            protected Appender<ILoggingEvent> createAppenderInstance(final Context context)
            {
                final Appender<ILoggingEvent> appender = instances.next();
                constructed.add(appender);
                if (appender == replacement)
                {
                    appender.setContext(context);
                    appender.start();
                }
                return appender;
            }
        };
        _loggers.add(logger);
        _appenders.addAll(List.of(original, replacement));
        try
        {
            logger.open();
            assertEquals(State.ERRORED, logger.getState());
            if (failedStop)
            {
                assertSame(failure, assertThrows(IllegalStateException.class, logger::stopLogging));
            }

            logger.open();

            assertEquals(State.ERRORED, logger.getState());
            assertEquals(List.of(original), constructed, "Failed cleanup must precede factory allocation");
            assertNull(logger.getAppender());
            assertFalse(replacement.isStarted());

            failCleanup.set(false);
            logger.open();

            assertEquals(State.ACTIVE, logger.getState());
            assertEquals(List.of(original, replacement), constructed);
            assertSame(replacement, logger.getAppender());
            assertFalse(original.isStarted());
            assertTrue(replacement.isStarted());
            logger.delete();

            assertEquals(State.DELETED, logger.getState());
            assertFalse(replacement.isStarted());
            verify(original, times(STOP_ATTEMPTS_WITH_TWO_RETRIES)).stop();
            verify(replacement).stop();
        }
        finally
        {
            failCleanup.set(false);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void retryStopsReusedAppenderBeforeRestart(final boolean startedBeforeFailure)
    {
        final ListAppender<ILoggingEvent> appender = spy(new ListAppender<ILoggingEvent>());
        doAnswer(invocation ->
        {
            if (startedBeforeFailure)
            {
                invocation.callRealMethod();
            }
            throw new IllegalStateException("Appender could not finish starting");
        }).doCallRealMethod().when(appender).start();
        final AbstractBrokerLogger<?> logger = createBrokerLogger(List.of(appender, appender));
        logger.open();
        assertEquals(State.ERRORED, logger.getState());

        logger.open();

        assertEquals(State.ACTIVE, logger.getState());
        assertSame(appender, logger.getAppender());
        assertTrue(appender.isStarted());
        verify(appender).stop();
        logger.delete();

        assertFalse(appender.isStarted());
        verify(appender, times(STOP_ATTEMPTS_WITH_RETRY)).stop();
    }

    @Test
    void failedRetirementKeepsReplacementUsableAndCanBeRetried()
    {
        final ListAppender<ILoggingEvent> original = createAppenderAfterWhichOpenFails();
        final ListAppender<ILoggingEvent> replacement = spy(new ListAppender<ILoggingEvent>());
        final AbstractBrokerLogger<?> logger = createBrokerLogger(List.of(original, replacement));
        final Logger eventLogger = createIncludedEventLogger(logger);
        doThrow(new IllegalStateException("Retirement failed")).doCallRealMethod().when(original).stop();

        logger.open();
        logger.open();

        assertSame(replacement, logger.getAppender());
        assertFalse(ROOT_LOGGER.isAttached(original));
        assertTrue(original.isStarted());
        assertTrue(replacement.isStarted());
        final ILoggingEvent event = new LoggingEvent(getTestClassName(), eventLogger, Level.INFO,
                "Event after failed retirement", null, null);
        eventLogger.callAppenders(event);
        assertEquals(List.of(event), replacement.list);
        assertTrue(original.list.isEmpty());

        logger.stopLogging();
        logger.stopLogging();

        assertFalse(original.isStarted());
        assertFalse(replacement.isStarted());
        assertNull(logger.getAppender());
        verify(original, times(STOP_ATTEMPTS_WITH_RETRY)).stop();
        verify(replacement).stop();
    }

    @Test
    void retryInstallsReplacementAfterLogbackDetachesOriginal()
    {
        final ListAppender<ILoggingEvent> original = createAppenderAfterWhichOpenFails();
        final ListAppender<ILoggingEvent> replacement = spy(new ListAppender<ILoggingEvent>());
        final AbstractBrokerLogger<?> logger = createBrokerLogger(List.of(original, replacement));
        final Logger eventLogger = createIncludedEventLogger(logger);
        doAnswer(invocation ->
        {
            original.stop();
            assertTrue(ROOT_LOGGER.detachAppender(original));
            return invocation.callRealMethod();
        }).when(replacement).start();

        logger.open();
        assertEquals(State.ERRORED, logger.getState());
        logger.open();

        assertEquals(State.ACTIVE, logger.getState());
        assertSame(replacement, logger.getAppender());
        assertTrue(replacement.isStarted());
        verify(original, times(STOP_ATTEMPTS_WITH_RETRY)).stop();

        final ILoggingEvent event = new LoggingEvent(getTestClassName(), eventLogger, Level.INFO,
                "Event after retry", null, null);
        eventLogger.callAppenders(event);
        assertEquals(List.of(event), replacement.list);
    }

    @Test
    void loggingContinuesWhileReplacementAttachmentIsBlocked() throws Exception
    {
        final ListAppender<ILoggingEvent> original = createAppenderAfterWhichOpenFails();
        final CountDownLatch attaching = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final ListAppender<ILoggingEvent> replacement = new ListAppender<>()
        {
            @Override
            public boolean equals(final Object object)
            {
                if (object == original)
                {
                    // Logback checks for duplicates before publishing the appender to its dispatch snapshot.
                    assertTrue(Thread.holdsLock(ROOT_LOGGER), "Expected comparison during appender attachment");
                    attaching.countDown();
                    assertDoesNotThrow(() -> assertTrue(release.await(TIMEOUT_SECONDS, TimeUnit.SECONDS),
                            "Appender attachment was not released"));
                }
                return this == object;
            }

            @Override
            public int hashCode()
            {
                return System.identityHashCode(this);
            }
        };
        final AbstractBrokerLogger<?> logger = createBrokerLogger(List.of(original, replacement));
        final Logger eventLogger = createIncludedEventLogger(logger);

        logger.open();
        assertEquals(State.ERRORED, logger.getState());

        final ILoggingEvent during = new LoggingEvent(getTestClassName(), eventLogger, Level.INFO,
                "While replacement attachment is blocked", null, null);
        final CompletableFuture<Void> retry = logger.openAsync();
        try
        {
            assertTrue(attaching.await(TIMEOUT_SECONDS, TimeUnit.SECONDS), "Retry did not reach appender attachment");
            CompletableFuture.runAsync(() -> eventLogger.callAppenders(during)).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        }
        finally
        {
            release.countDown();
            retry.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        }

        final ILoggingEvent after = new LoggingEvent(getTestClassName(), eventLogger, Level.INFO,
                "After replacement attachment", null, null);
        eventLogger.callAppenders(after);
        assertEquals(List.of(during), original.list);
        assertEquals(List.of(after), replacement.list);
        assertSame(replacement, logger.getAppender());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void failedReplacementKeepsOriginalAppender(final boolean throwsOnStart)
    {
        final ListAppender<ILoggingEvent> original = createAppenderAfterWhichOpenFails();
        final ListAppender<ILoggingEvent> replacement = spy(new ListAppender<ILoggingEvent>());
        final AbstractBrokerLogger<?> logger = createBrokerLogger(List.of(original, replacement));
        final Logger eventLogger = createIncludedEventLogger(logger);
        doAnswer(invocation ->
        {
            if (throwsOnStart)
            {
                invocation.callRealMethod();
                throw new IllegalStateException("Replacement did not finish starting");
            }
            return null;
        }).when(replacement).start();

        logger.open();
        assertEquals(State.ERRORED, logger.getState());
        logger.open();

        final ILoggingEvent event = new LoggingEvent(getTestClassName(), eventLogger, Level.INFO,
                "Event after failed replacement", null, null);
        eventLogger.callAppenders(event);
        assertTrue(original.list.contains(event), "The original appender must still receive log events");
        assertSame(original, logger.getAppender());
        assertFalse(ROOT_LOGGER.isAttached(replacement));
        assertFalse(replacement.isStarted());
        verify(replacement).start();
        verify(replacement).stop();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void failedReplacementCleanupCanBeRetried(final boolean throwsOnStart)
    {
        final ListAppender<ILoggingEvent> original = createAppenderAfterWhichOpenFails();
        final ListAppender<ILoggingEvent> replacement = spy(new ListAppender<ILoggingEvent>());
        final AbstractBrokerLogger<?> logger = createBrokerLogger(List.of(original, replacement));
        final IllegalStateException startFailure = new IllegalStateException("Replacement start failed");
        final IllegalStateException cleanupFailure = new IllegalStateException("Replacement cleanup failed");
        doAnswer(invocation ->
        {
            if (throwsOnStart)
            {
                invocation.callRealMethod();
                throw startFailure;
            }
            return null;
        }).when(replacement).start();
        doThrow(cleanupFailure).doCallRealMethod().when(replacement).stop();

        logger.open();
        logger.open();

        assertSame(original, logger.getAppender());
        assertTrue(original.isStarted());
        assertFalse(ROOT_LOGGER.isAttached(replacement));
        if (throwsOnStart)
        {
            assertEquals(List.of(cleanupFailure), Arrays.asList(startFailure.getSuppressed()));
        }
        logger.stopLogging();
        logger.stopLogging();

        assertFalse(original.isStarted());
        assertFalse(replacement.isStarted());
        verify(original).stop();
        verify(replacement, times(STOP_ATTEMPTS_WITH_RETRY)).stop();
    }

    @ParameterizedTest
    @CsvSource({"false, false", "false, true", "true, false", "true, true"})
    void stopAttemptsAllPendingAppendersAndReportsFailures(final boolean sameFailure, final boolean throwError)
    {
        final ListAppender<ILoggingEvent> original = createAppenderAfterWhichOpenFails();
        final ListAppender<ILoggingEvent> replacement = createAppenderThatStartsThenThrows();
        final AbstractBrokerLogger<?> logger = createBrokerLogger(List.of(original, replacement));
        final Throwable originalFailure = throwError
                ? new AssertionError("Original cleanup failed")
                : new IllegalStateException("Original cleanup failed");
        final Throwable replacementFailure = sameFailure
                ? originalFailure
                : new IllegalStateException("Replacement cleanup failed");
        doThrow(originalFailure).doCallRealMethod().when(original).stop();
        doThrow(replacementFailure).doThrow(replacementFailure).doCallRealMethod().when(replacement).stop();
        logger.open();
        logger.open();

        final Throwable failure = assertThrows(Throwable.class, logger::stopLogging);
        assertTrue(failure == originalFailure || failure == replacementFailure);
        if (sameFailure)
        {
            assertEquals(0, failure.getSuppressed().length);
        }
        else
        {
            final Throwable otherFailure = failure == originalFailure ? replacementFailure : originalFailure;
            assertTrue(Arrays.asList(failure.getSuppressed()).contains(otherFailure));
        }
        assertNull(logger.getAppender());
        assertFalse(ROOT_LOGGER.isAttached(original));
        assertTrue(original.isStarted());
        assertTrue(replacement.isStarted());
        verify(original).stop();
        verify(replacement, times(STOP_ATTEMPTS_WITH_RETRY)).stop();

        logger.stopLogging();
        logger.stopLogging();

        assertFalse(original.isStarted());
        assertFalse(replacement.isStarted());
        verify(original, times(STOP_ATTEMPTS_WITH_RETRY)).stop();
        verify(replacement, times(STOP_ATTEMPTS_WITH_TWO_RETRIES)).stop();
    }

    @Test
    void cleanupTracksAppendersByIdentity()
    {
        final EqualAppender original = new EqualAppender(false);
        final EqualAppender replacement = new EqualAppender(true);
        _failAfterInitialization.add(original);
        final AbstractBrokerLogger<?> logger = createBrokerLogger(List.of(original, replacement));
        assertEquals(original, replacement);
        logger.open();
        logger.open();

        assertThrows(IllegalStateException.class, logger::stopLogging);
        logger.stopLogging();
        logger.stopLogging();

        assertFalse(original.isStarted());
        assertFalse(replacement.isStarted());
        assertEquals(STOP_ATTEMPTS_WITH_RETRY, original._stopAttempts);
        assertEquals(STOP_ATTEMPTS_WITH_RETRY, replacement._stopAttempts);
    }

    @Test
    void stopDuringReplacementStartupDiscardsReplacement()
    {
        final ListAppender<ILoggingEvent> original = createAppenderAfterWhichOpenFails();
        final ListAppender<ILoggingEvent> replacement = spy(new ListAppender<ILoggingEvent>());
        final AbstractBrokerLogger<?> logger = createBrokerLogger(List.of(original, replacement));
        doAnswer(invocation ->
        {
            assertDoesNotThrow(() -> CompletableFuture.runAsync(logger::stopLogging)
                    .get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            return invocation.callRealMethod();
        }).when(replacement).start();

        logger.open();
        assertEquals(State.ERRORED, logger.getState());
        logger.open();

        assertNull(logger.getAppender());
        assertFalse(ROOT_LOGGER.isAttached(original));
        assertFalse(original.isStarted());
        assertFalse(ROOT_LOGGER.isAttached(replacement));
        assertFalse(replacement.isStarted());
        verify(replacement).stop();
    }

    @Test
    void cancelledReplacementCleanupCanBeRetried()
    {
        final ListAppender<ILoggingEvent> original = createAppenderAfterWhichOpenFails();
        final ListAppender<ILoggingEvent> replacement = spy(new ListAppender<ILoggingEvent>());
        final AbstractBrokerLogger<?> logger = createBrokerLogger(List.of(original, replacement));
        doAnswer(invocation ->
        {
            assertDoesNotThrow(() -> CompletableFuture.runAsync(logger::stopLogging)
                    .get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            return invocation.callRealMethod();
        }).when(replacement).start();
        doThrow(new IllegalStateException("Cancelled replacement cleanup failed"))
                .doCallRealMethod().when(replacement).stop();

        logger.open();
        logger.open();

        assertNull(logger.getAppender());
        assertFalse(ROOT_LOGGER.isAttached(replacement));
        assertTrue(replacement.isStarted());
        logger.stopLogging();
        logger.stopLogging();

        assertFalse(original.isStarted());
        assertFalse(replacement.isStarted());
        verify(original).stop();
        verify(replacement, times(STOP_ATTEMPTS_WITH_RETRY)).stop();
    }

    @ParameterizedTest
    @CsvSource({"false,false,false", "false,false,true", "false,true,false", "false,true,true",
            "true,false,false", "true,false,true", "true,true,false", "true,true,true"})
    void deletionWaitsForDeferredCleanupAndCanRetryItsFailure(final boolean virtualHost,
                                                              final boolean fails,
                                                              final boolean anonymous) throws Exception
    {
        final DeferredAppender appender = new DeferredAppender();
        final AbstractLogger<?> logger = virtualHost ? createVirtualHostLogger(appender) :
                createBrokerLogger(List.of(appender));
        final Subject requester = anonymous ? null : createManagementSubject("deleting-admin");
        final Subject worker = createManagementSubject("logging-worker");
        final IllegalStateException failure = new IllegalStateException("Deferred stop failed");
        logger.open();

        logger.stopLogging();
        logger.stopLogging();
        final CompletableFuture<Void> deletion = SubjectExecutionContext
                .withSubjectUnchecked(requester, logger::deleteAsync);
        final CompletableFuture<Subject> completionSubject = deletion.handle((result, error) ->
                SubjectExecutionContext.currentSubject());
        assertEquals(State.ACTIVE,
                CompletableFuture.supplyAsync(logger::getState, _taskExecutor)
                        .get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        assertFalse(deletion.isDone());
        assertFalse(ROOT_LOGGER.isAttached(appender));
        assertTrue(appender.isStarted());
        assertEquals(1, appender._stopAttempts);

        SubjectExecutionContext.withSubject(worker, () -> appender.finishCleanup(fails ? failure : null));

        assertSame(requester, completionSubject.get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        if (fails)
        {
            assertSame(failure, assertThrows(ExecutionException.class, () ->
                    deletion.get(TIMEOUT_SECONDS, TimeUnit.SECONDS)).getCause());
            assertEquals(State.ACTIVE, logger.getState());
            assertTrue(appender.isStarted());
            final CompletableFuture<Void> retry = SubjectExecutionContext
                    .withSubjectUnchecked(requester, logger::deleteAsync);
            assertEquals(State.ACTIVE,
                    CompletableFuture.supplyAsync(logger::getState, _taskExecutor)
                            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertFalse(retry.isDone(), "A retry must observe its own completion, not the previous failed future");
            assertEquals(STOP_ATTEMPTS_WITH_RETRY, appender._stopAttempts);
            SubjectExecutionContext.withSubject(worker, () -> appender.finishCleanup(null));
            retry.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        }
        else
        {
            deletion.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        }
        assertEquals(State.DELETED, logger.getState());
        assertEquals(anonymous ? null : "deleting-admin", logger.getLastUpdatedBy());
        assertFalse(appender.isStarted());
        logger.stopLogging();
        assertEquals(fails ? STOP_ATTEMPTS_WITH_RETRY : 1, appender._stopAttempts);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void deferredFailureCanBeRetriedByStopLoggingBeforeDeletion(final boolean virtualHost) throws Exception
    {
        final DeferredAppender appender = new DeferredAppender();
        final AbstractLogger<?> logger = virtualHost ? createVirtualHostLogger(appender) :
                createBrokerLogger(List.of(appender));
        logger.open();
        logger.stopLogging();
        appender.finishCleanup(new AssertionError("Worker cleanup failed"));

        logger.stopLogging();
        logger.stopLogging();
        assertEquals(STOP_ATTEMPTS_WITH_RETRY, appender._stopAttempts);
        final CompletableFuture<Void> deletion = logger.deleteAsync();
        CompletableFuture.runAsync(() ->
        {
        }, _taskExecutor).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        assertFalse(deletion.isDone());
        appender.finishCleanup(null);
        deletion.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        assertEquals(State.DELETED, logger.getState());
        assertEquals(STOP_ATTEMPTS_WITH_RETRY, appender._stopAttempts);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void deletionRetainsDeferredCleanupOfRetiredAndRejectedAppenders(final boolean rejected) throws Exception
    {
        final DeferredAppender deferred = spy(new DeferredAppender());
        final ListAppender<ILoggingEvent> other;
        if (rejected)
        {
            other = createAppenderAfterWhichOpenFails();
            doAnswer(invocation ->
            {
                invocation.callRealMethod();
                throw new IllegalStateException("Replacement startup failed");
            }).when(deferred).start();
        }
        else
        {
            other = new ListAppender<>();
            _failAfterInitialization.add(deferred);
        }
        final AbstractBrokerLogger<?> logger = createBrokerLogger(rejected ? List.of(other, deferred) :
                List.of(deferred, other));
        logger.open();
        logger.open();
        assertSame(other, logger.getAppender());
        assertEquals(1, deferred._stopAttempts);

        final CompletableFuture<Void> deletion = logger.deleteAsync();
        CompletableFuture.runAsync(() ->
        {
        }, _taskExecutor).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        assertFalse(deletion.isDone());
        final IllegalStateException failure = new IllegalStateException("Retired or rejected cleanup failed");
        deferred.finishCleanup(failure);
        assertSame(failure, assertThrows(ExecutionException.class, () ->
                deletion.get(TIMEOUT_SECONDS, TimeUnit.SECONDS)).getCause());
        assertFalse(logger.getState() == State.DELETED);
        assertTrue(deferred.isStarted());

        final CompletableFuture<Void> retry = logger.deleteAsync();
        CompletableFuture.runAsync(() ->
        {
        }, _taskExecutor).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        assertFalse(retry.isDone());
        assertEquals(STOP_ATTEMPTS_WITH_RETRY, deferred._stopAttempts);
        deferred.finishCleanup(null);
        retry.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        assertEquals(State.DELETED, logger.getState());
        assertFalse(other.isStarted());
        assertFalse(deferred.isStarted());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void deferredStartupRollbackRunsOnTheConfigurationThreadAndCanBeRetried(final boolean fails) throws Exception
    {
        final DeferredAppender appender = new DeferredAppender();
        final AtomicInteger rollbacks = new AtomicInteger();
        final AtomicReference<Thread> configurationThread = new AtomicReference<>();
        final AtomicBoolean fail = new AtomicBoolean(fails);
        final IllegalStateException failure = new IllegalStateException("Deferred startup rollback failed");
        final Subject publisher = createManagementSubject("starting-admin");
        final AbstractBrokerLogger<?> logger = new AbstractBrokerLogger(
                Map.of(ConfiguredObject.NAME, getTestName()), _broker)
        {
            @Override
            protected Appender<ILoggingEvent> createAppenderInstance(final Context context)
            {
                return appender;
            }

            @Override
            protected void configureAppenderInstance(final Context context, final Appender instance)
            {
                configurationThread.set(Thread.currentThread());
                addAppenderRollback(instance, () ->
                {
                    assertSame(configurationThread.get(), Thread.currentThread());
                    rollbacks.incrementAndGet();
                    if (fail.get())
                    {
                        assertSame(publisher, SubjectExecutionContext.currentSubject());
                        throw failure;
                    }
                });
                instance.start();
                throw new IllegalStateException("Startup failed after capturing rollback");
            }
        };
        _loggers.add(logger);
        _appenders.add(appender);
        try
        {
            SubjectExecutionContext.withSubject(publisher, logger::open);
            assertEquals(State.ERRORED, logger.getState());
            assertEquals(0, rollbacks.get());
            final CompletableFuture<Void> deletion = logger.deleteAsync();
            CompletableFuture.runAsync(() ->
            {
            }, _taskExecutor).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertFalse(deletion.isDone());
            CompletableFuture.runAsync(() -> appender.finishCleanup(null)).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            if (fails)
            {
                assertSame(failure, assertThrows(ExecutionException.class, () ->
                        deletion.get(TIMEOUT_SECONDS, TimeUnit.SECONDS)).getCause());
                assertFalse(logger.getState() == State.DELETED);
                fail.set(false);
                logger.delete();
            }
            else
            {
                deletion.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            }
            assertEquals(State.DELETED, logger.getState());
            assertEquals(fails ? ROLLBACK_ATTEMPTS_WITH_RETRY : 1, rollbacks.get());
            assertEquals(1, appender._stopAttempts,
                    "A successful backend cleanup must not repeat after rollback fails");
        }
        finally
        {
            fail.set(false);
        }
    }

    private Subject createManagementSubject(final String name)
    {
        final ManagementConnectionPrincipal connection = mock(ManagementConnectionPrincipal.class);
        when(connection.getName()).thenReturn(name + "-connection");
        when(connection.getRemoteAddress()).thenReturn(new InetSocketAddress("127.0.0.1", MANAGEMENT_REMOTE_PORT));
        when(connection.getSessionId()).thenReturn(name + "-session");
        return new Subject(false, Set.of(new AuthenticatedPrincipal(new UsernamePrincipal(name, null)), connection),
                Set.of(), Set.of());
    }

    private Logger createIncludedEventLogger(final AbstractBrokerLogger<?> logger)
    {
        final Logger eventLogger = ROOT_LOGGER.getLoggerContext().getLogger(getTestClassName() + "." + getTestName());
        final LogBackLogInclusionRule rule = mock(LogBackLogInclusionRule.class);
        when(rule.asFilter()).thenReturn(new LoggerNameAndLevelFilter(eventLogger.getName(), Level.INFO));
        logger.addLogInclusionRule(rule);
        return eventLogger;
    }

    private ListAppender<ILoggingEvent> createAppenderAfterWhichOpenFails()
    {
        final ListAppender<ILoggingEvent> appender = spy(new ListAppender<ILoggingEvent>());
        _failAfterInitialization.add(appender);
        return appender;
    }

    private ListAppender<ILoggingEvent> createAppenderThatStartsThenThrows()
    {
        final ListAppender<ILoggingEvent> appender = spy(new ListAppender<ILoggingEvent>());
        doAnswer(invocation ->
        {
            invocation.callRealMethod();
            throw new IllegalStateException("Appender could not finish starting");
        }).when(appender).start();
        return appender;
    }

    private AbstractBrokerLogger<?> createBrokerLogger(final List<Appender<ILoggingEvent>> appenders)
    {
        final Iterator<Appender<ILoggingEvent>> instances = appenders.iterator();
        final Map<String, Object> attributes = Map.of(ConfiguredObject.NAME, getTestName());
        final AbstractBrokerLogger<?> logger = new AbstractBrokerLogger(attributes, _broker)
        {
            @Override
            protected void postResolveChildren()
            {
                super.postResolveChildren();
                if (_failAfterInitialization.remove(getAppender()))
                {
                    throw new IllegalStateException("Open failed after appender initialization");
                }
            }

            @Override
            protected Appender<ILoggingEvent> createAppenderInstance(final Context context)
            {
                return instances.next();
            }
        };
        _loggers.add(logger);
        _appenders.addAll(appenders);
        return logger;
    }

    private AbstractVirtualHostLogger<?> createVirtualHostLogger(final Appender<ILoggingEvent> appender)
    {
        final VirtualHostNode<?> node = mock(VirtualHostNode.class);
        doReturn(_broker).when(node).getParent();
        doReturn(VirtualHostNode.class).when(node).getCategoryClass();

        final VirtualHost<?> host = mock(VirtualHost.class);
        doReturn(node).when(host).getParent();
        when(host.getModel()).thenReturn(BrokerModel.getInstance());
        when(host.getChildExecutor()).thenReturn(_taskExecutor);
        doReturn(VirtualHost.class).when(host).getCategoryClass();
        doReturn(VirtualHost.class).when(host).getTypeClass();
        when(host.getPrincipal()).thenReturn(mock(Principal.class));

        final Map<String, Object> attributes = Map.of(ConfiguredObject.NAME, getTestName());
        final AbstractVirtualHostLogger<?> logger = new AbstractVirtualHostLogger(attributes, host)
        {
            @Override
            protected Appender<ILoggingEvent> createAppenderInstance(final Context context)
            {
                return appender;
            }
        };
        _loggers.add(logger);
        _appenders.add(appender);
        return logger;
    }

    private static class DeferredAppender extends ListAppender<ILoggingEvent> implements AsyncAppenderCleanup
    {
        private final CompletableFuture<Void> _firstCleanup = new CompletableFuture<>();
        private final CompletableFuture<Void> _retryCleanup = new CompletableFuture<>();
        private int _stopAttempts;

        @Override
        public CompletableFuture<Void> stopAsync()
        {
            return ++_stopAttempts == 1 ? _firstCleanup : _retryCleanup;
        }

        private void finishCleanup(final Throwable failure)
        {
            final CompletableFuture<Void> completion = _stopAttempts == 1 ? _firstCleanup : _retryCleanup;
            if (failure == null)
            {
                super.stop();
                completion.complete(null);
            }
            else
            {
                completion.completeExceptionally(failure);
            }
        }
    }

    private static class EqualAppender extends ListAppender<ILoggingEvent>
    {
        private final boolean _failStart;
        private int _stopAttempts;

        private EqualAppender(final boolean failStart)
        {
            _failStart = failStart;
        }

        @Override
        public void start()
        {
            super.start();
            if (_failStart)
            {
                throw new IllegalStateException("Appender start failed");
            }
        }

        @Override
        public void stop()
        {
            if (++_stopAttempts == 1)
            {
                throw new IllegalStateException("Appender stop failed");
            }
            super.stop();
        }

        @Override
        public boolean equals(final Object object)
        {
            return object instanceof EqualAppender;
        }

        @Override
        public int hashCode()
        {
            return EqualAppender.class.hashCode();
        }
    }
}
