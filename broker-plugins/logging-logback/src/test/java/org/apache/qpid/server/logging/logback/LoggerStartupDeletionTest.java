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
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.FileOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.security.Principal;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import javax.security.auth.Subject;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.Appender;
import ch.qos.logback.core.Context;
import ch.qos.logback.core.read.ListAppender;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.LoggerFactory;

import org.apache.qpid.server.configuration.updater.TaskExecutor;
import org.apache.qpid.server.configuration.updater.TaskExecutorImpl;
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

class LoggerStartupDeletionTest extends UnitTestBase
{
    private static final int TIMEOUT_SECONDS = 5;
    private static final int MANAGEMENT_REMOTE_PORT = 12345;
    private static final int STREAM_PROBE_BYTE = 42;
    private static final int CLEANUP_ATTEMPTS_WITH_RETRY = 2;
    private static final int ROLLBACK_ATTEMPTS_WITH_RETRY = 2;

    private static final Logger ROOT_LOGGER = (Logger) LoggerFactory.getLogger(Logger.ROOT_LOGGER_NAME);
    private static final Runnable NO_OP = () ->
    {
    };

    private final List<DeferredAppender> _appenders = new ArrayList<>();
    @TempDir
    private Path _directory;
    private TaskExecutor _executor;
    private Broker<?> _broker;
    private AbstractLogger<?> _logger;

    @BeforeEach
    void setUp()
    {
        _appenders.clear();
        _logger = null;
        _executor = new TaskExecutorImpl();
        _executor.start();
        _broker = mock(Broker.class);
        when(_broker.getModel()).thenReturn(BrokerModel.getInstance());
        when(_broker.getChildExecutor()).thenReturn(_executor);
        doReturn(Broker.class).when(_broker).getCategoryClass();
        doReturn(Broker.class).when(_broker).getTypeClass();
    }

    @AfterEach
    void tearDown() throws Exception
    {
        try
        {
            for (final DeferredAppender appender : _appenders)
            {
                appender.forceClosed();
                ROOT_LOGGER.detachAppender(appender);
            }
            if (_logger != null)
            {
                _logger.stopLogging();
                _logger.deleteAsync().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            }
        }
        finally
        {
            _executor.stopImmediately();
        }
    }

    @ParameterizedTest
    @MethodSource("startupDeletionCases")
    void deletionDuringStartupWaitsForCleanup(final boolean virtualHost,
                                              final StartupPhase phase,
                                              final String outcome,
                                              final boolean anonymous) throws Exception
    {
        final DeferredAppender appender = appender();
        final AtomicReference<CompletableFuture<Void>> deletion = new AtomicReference<>();
        final Subject requester = anonymous ? null : managementSubject("deleting-admin");
        final Subject publisher = managementSubject("starting-admin");
        final Subject worker = managementSubject("logging-worker");
        final AtomicInteger rollbacks = new AtomicInteger();
        final AtomicReference<Thread> configurationThread = new AtomicReference<>();
        final Runnable requestDeletion = requestDeletion(deletion, requester);
        _logger = logger(virtualHost, appender, phase, requestDeletion, () ->
        {
            assertSame(configurationThread.get(), Thread.currentThread());
            assertSame(publisher, SubjectExecutionContext.currentSubject());
            rollbacks.incrementAndGet();
        });
        CompletableFuture.runAsync(() -> configurationThread.set(Thread.currentThread()), _executor)
                .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

        SubjectExecutionContext.withSubject(publisher, _logger::open);
        barrier();
        final CompletableFuture<Void> firstDeletion = deletion.get();
        final CompletableFuture<Subject> completionSubject = firstDeletion.handle((result, failure) ->
                SubjectExecutionContext.currentSubject());
        assertFalse(firstDeletion.isDone(), "Deletion must await the initializing backend's deferred cleanup");
        assertEquals(State.ERRORED, _logger.getState());
        assertNull(_logger.getAppender());
        assertFalse(ROOT_LOGGER.isAttached(appender));
        assertTrue(appender.isStarted());
        assertTrue(appender.isResourceOpen());
        appender._stream.write(STREAM_PROBE_BYTE);
        appender._stream.flush();
        assertEquals(1, appender._stopAttempts);
        assertEquals(0, rollbacks.get());

        final Throwable failure = outcome.equals("none") ? null : outcome.equals("runtime")
                ? new IllegalStateException("Deferred startup cleanup failed")
                : new AssertionError("Deferred startup cleanup failed");
        SubjectExecutionContext.withSubject(worker, () -> appender.finishCleanup(failure));

        assertSame(requester, completionSubject.get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        if (failure != null)
        {
            assertSame(failure, assertThrows(ExecutionException.class, () ->
                    firstDeletion.get(TIMEOUT_SECONDS, TimeUnit.SECONDS)).getCause());
            assertEquals(State.ERRORED, _logger.getState());
            assertTrue(appender.isResourceOpen());
            final CompletableFuture<Void> retry = SubjectExecutionContext.withSubjectUnchecked(
                    requester, _logger::deleteAsync);
            barrier();
            assertFalse(retry.isDone(), "Deletion retry must await its own cleanup attempt");
            assertEquals(CLEANUP_ATTEMPTS_WITH_RETRY, appender._stopAttempts);
            SubjectExecutionContext.withSubject(worker, () -> appender.finishCleanup(null));
            retry.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        }
        else
        {
            firstDeletion.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        }
        assertEquals(State.DELETED, _logger.getState());
        assertEquals(anonymous ? null : "deleting-admin", _logger.getLastUpdatedBy());
        assertFalse(appender.isStarted());
        assertFalse(appender.isResourceOpen());
        assertEquals(phase == StartupPhase.FACTORY || phase == StartupPhase.POST_COMMIT ? 0 : 1, rollbacks.get());
        _logger.stopLogging();
        assertEquals(failure == null ? 1 : CLEANUP_ATTEMPTS_WITH_RETRY, appender._stopAttempts);
    }

    private static Stream<Arguments> startupDeletionCases()
    {
        return Stream.of(false, true).flatMap(virtualHost -> Stream.of(StartupPhase.values()).flatMap(phase ->
                Stream.of("none", "runtime", "error").flatMap(outcome -> Stream.of(false, true)
                        .map(anonymous -> Arguments.of(virtualHost, phase, outcome, anonymous)))));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void deletionDuringReplacementWaitsForBothCleanupAttempts(final boolean replacementFinishesFirst) throws Exception
    {
        final DeferredAppender original = appender();
        final DeferredAppender replacement = appender();
        final Iterator<DeferredAppender> backends = List.of(original, replacement).iterator();
        final AtomicBoolean failFirstOpen = new AtomicBoolean(true);
        final AtomicReference<CompletableFuture<Void>> deletion = new AtomicReference<>();
        _logger = new AbstractBrokerLogger(Map.of(ConfiguredObject.NAME, getTestName()), _broker)
        {
            @Override
            protected Appender<ILoggingEvent> createAppenderInstance(final Context context)
            {
                return backends.next();
            }

            @Override
            protected void postResolveChildren()
            {
                super.postResolveChildren();
                if (failFirstOpen.getAndSet(false))
                {
                    throw new IllegalStateException("Open failed after publishing the original backend");
                }
            }
        };
        replacement._onStart = requestDeletion(deletion, null);
        _logger.open();
        assertTrue(original.isStarted());
        _logger.open();
        assertFalse(deletion.get().isDone());
        assertEquals(1, original._stopAttempts);
        assertEquals(1, replacement._stopAttempts);

        (replacementFinishesFirst ? replacement : original).finishCleanup(null);
        barrier();
        assertFalse(deletion.get().isDone(), "Deletion must await both the retired and initializing backends");
        (replacementFinishesFirst ? original : replacement).finishCleanup(null);
        deletion.get().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        assertEquals(State.DELETED, _logger.getState());
        assertFalse(original.isResourceOpen());
        assertFalse(replacement.isResourceOpen());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void deletionWaitsForStartupRollbackAndCanRetry(final boolean virtualHost) throws Exception
    {
        final DeferredAppender appender = appender();
        final AtomicReference<CompletableFuture<Void>> deletion = new AtomicReference<>();
        final AtomicBoolean fail = new AtomicBoolean(true);
        final AtomicInteger rollbacks = new AtomicInteger();
        final IllegalStateException failure = new IllegalStateException("Startup rollback failed");
        _logger = logger(virtualHost, appender, StartupPhase.CONFIGURATION, requestDeletion(deletion, null), () ->
        {
            rollbacks.incrementAndGet();
            if (fail.getAndSet(false))
            {
                throw failure;
            }
        });
        _logger.open();
        assertFalse(deletion.get().isDone());
        appender.finishCleanup(null);
        assertSame(failure, assertThrows(ExecutionException.class, () ->
                deletion.get().get(TIMEOUT_SECONDS, TimeUnit.SECONDS)).getCause());
        assertEquals(State.ERRORED, _logger.getState());
        assertFalse(appender.isResourceOpen());

        _logger.deleteAsync().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        assertEquals(State.DELETED, _logger.getState());
        assertEquals(ROLLBACK_ATTEMPTS_WITH_RETRY, rollbacks.get());
        assertEquals(1, appender._stopAttempts, "Successful backend cleanup must not repeat after rollback fails");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void deletionDuringFactoryCompletesWhenNoBackendIsReturned(final boolean throwsFailure) throws Exception
    {
        final AtomicReference<CompletableFuture<Void>> deletion = new AtomicReference<>();
        _logger = new AbstractBrokerLogger(Map.of(ConfiguredObject.NAME, getTestName()), _broker)
        {
            @Override
            protected Appender<ILoggingEvent> createAppenderInstance(final Context context)
            {
                deletion.set(deleteAsync());
                assertFalse(deletion.get().isDone());
                if (throwsFailure)
                {
                    throw new IllegalStateException("Factory failed after cancellation");
                }
                return null;
            }
        };
        _logger.open();
        deletion.get().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        assertEquals(State.DELETED, _logger.getState());
    }

    private AbstractLogger<?> logger(final boolean virtualHost,
                                     final DeferredAppender appender,
                                     final StartupPhase phase,
                                     final Runnable deletion,
                                     final Runnable rollback)
    {
        appender._onStart = phase == StartupPhase.START ? deletion : NO_OP;
        final Map<String, Object> attributes = Map.of(ConfiguredObject.NAME, getTestName());
        if (virtualHost)
        {
            final VirtualHostNode<?> node = mock(VirtualHostNode.class);
            doReturn(_broker).when(node).getParent();
            doReturn(VirtualHostNode.class).when(node).getCategoryClass();
            final VirtualHost<?> host = mock(VirtualHost.class);
            doReturn(node).when(host).getParent();
            when(host.getModel()).thenReturn(BrokerModel.getInstance());
            when(host.getChildExecutor()).thenReturn(_executor);
            doReturn(VirtualHost.class).when(host).getCategoryClass();
            doReturn(VirtualHost.class).when(host).getTypeClass();
            when(host.getPrincipal()).thenReturn(mock(Principal.class));
            return new AbstractVirtualHostLogger(attributes, host)
            {
                @Override
                protected Appender<ILoggingEvent> createAppenderInstance(final Context context)
                {
                    return createDuringStartup(appender, phase, deletion);
                }

                @Override
                protected void configureAppenderInstance(final Context context, final Appender instance)
                {
                    configureDuringStartup(this, appender, phase, deletion, rollback);
                }
            };
        }
        return new AbstractBrokerLogger(attributes, _broker)
        {
            @Override
            protected Appender<ILoggingEvent> createAppenderInstance(final Context context)
            {
                return createDuringStartup(appender, phase, deletion);
            }

            @Override
            protected void configureAppenderInstance(final Context context, final Appender instance)
            {
                configureDuringStartup(this, appender, phase, deletion, rollback);
            }
        };
    }

    private Appender<ILoggingEvent> createDuringStartup(final DeferredAppender appender,
                                                        final StartupPhase phase,
                                                        final Runnable deletion)
    {
        if (phase == StartupPhase.FACTORY)
        {
            appender.start();
            deletion.run();
        }
        return appender;
    }

    private void configureDuringStartup(final AbstractLogger<?> logger,
                                        final DeferredAppender appender,
                                        final StartupPhase phase,
                                        final Runnable deletion,
                                        final Runnable rollback)
    {
        logger.addAppenderRollback(appender, rollback);
        if (phase == StartupPhase.CONFIGURATION)
        {
            appender.start();
            deletion.run();
        }
        if (phase == StartupPhase.POST_COMMIT)
        {
            logger.addAppenderPostCommit(appender, deletion);
        }
    }

    private Runnable requestDeletion(final AtomicReference<CompletableFuture<Void>> deletion, final Subject requester)
    {
        final AtomicBoolean requested = new AtomicBoolean();
        return () ->
        {
            if (requested.compareAndSet(false, true))
            {
                deletion.set(SubjectExecutionContext.withSubjectUnchecked(requester, _logger::deleteAsync));
                assertFalse(deletion.get().isDone(), "Deletion must initially wait for startup to unwind");
            }
        };
    }

    private DeferredAppender appender()
    {
        final DeferredAppender appender = new DeferredAppender(_directory.resolve(_appenders.size() + ".log"));
        _appenders.add(appender);
        return appender;
    }

    private void barrier() throws Exception
    {
        CompletableFuture.runAsync(() ->
        {
        }, _executor).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
    }

    private Subject managementSubject(final String name)
    {
        final ManagementConnectionPrincipal connection = mock(ManagementConnectionPrincipal.class);
        when(connection.getName()).thenReturn(name + "-connection");
        when(connection.getRemoteAddress()).thenReturn(new InetSocketAddress("127.0.0.1", MANAGEMENT_REMOTE_PORT));
        when(connection.getSessionId()).thenReturn(name + "-session");
        return new Subject(false, Set.of(new AuthenticatedPrincipal(new UsernamePrincipal(name, null)), connection),
                Set.of(), Set.of());
    }

    private enum StartupPhase
    {
        FACTORY,
        CONFIGURATION,
        START,
        POST_COMMIT
    }

    private static final class DeferredAppender extends ListAppender<ILoggingEvent> implements AsyncAppenderCleanup
    {
        private final Path _file;
        private final CompletableFuture<Void> _firstCleanup = new CompletableFuture<>();
        private final CompletableFuture<Void> _retryCleanup = new CompletableFuture<>();
        private Runnable _onStart = NO_OP;
        private FileOutputStream _stream;
        private int _stopAttempts;

        private DeferredAppender(final Path file)
        {
            _file = file;
        }

        @Override
        public void start()
        {
            try
            {
                _stream = new FileOutputStream(_file.toFile());
            }
            catch (final IOException e)
            {
                throw new UncheckedIOException(e);
            }
            super.start();
            _onStart.run();
        }

        @Override
        public CompletableFuture<Void> stopAsync()
        {
            return ++_stopAttempts == 1 ? _firstCleanup : _retryCleanup;
        }

        private boolean isResourceOpen()
        {
            return _stream != null && _stream.getChannel().isOpen();
        }

        private void finishCleanup(final Throwable failure)
        {
            final CompletableFuture<Void> completion = _stopAttempts == 1 ? _firstCleanup : _retryCleanup;
            if (failure == null)
            {
                closeResource();
                completion.complete(null);
            }
            else
            {
                completion.completeExceptionally(failure);
            }
        }

        private void forceClosed()
        {
            closeResource();
            _firstCleanup.complete(null);
            _retryCleanup.complete(null);
        }

        private void closeResource()
        {
            try
            {
                if (_stream != null)
                {
                    _stream.close();
                }
            }
            catch (final IOException e)
            {
                throw new UncheckedIOException(e);
            }
            super.stop();
        }
    }
}
