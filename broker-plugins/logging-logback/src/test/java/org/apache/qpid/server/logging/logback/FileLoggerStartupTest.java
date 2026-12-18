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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.nio.file.Path;
import java.security.Principal;
import java.util.Map;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.Appender;
import ch.qos.logback.core.Context;
import ch.qos.logback.core.rolling.RollingFileAppender;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.slf4j.LoggerFactory;

import org.apache.qpid.server.configuration.updater.TaskExecutor;
import org.apache.qpid.server.configuration.updater.TaskExecutorImpl;
import org.apache.qpid.server.model.Broker;
import org.apache.qpid.server.model.BrokerModel;
import org.apache.qpid.server.model.ConfiguredObject;
import org.apache.qpid.server.model.State;
import org.apache.qpid.server.model.VirtualHost;
import org.apache.qpid.server.model.VirtualHostNode;
import org.apache.qpid.test.utils.UnitTestBase;

class FileLoggerStartupTest extends UnitTestBase
{
    private static final int VALID_MAX_FILE_SIZE_MB = 1;
    private static final int INVALID_MAX_FILE_SIZE_MB = 0;

    private static final Logger ROOT_LOGGER = (Logger) LoggerFactory.getLogger(Logger.ROOT_LOGGER_NAME);

    @TempDir
    private Path _directory;
    private TaskExecutor _executor;
    private Broker<?> _broker;
    private AbstractLogger<?> _logger;

    @BeforeEach
    void setUp()
    {
        _executor = new TaskExecutorImpl();
        _executor.start();
        _broker = mock(Broker.class);
        when(_broker.getModel()).thenReturn(BrokerModel.getInstance());
        when(_broker.getChildExecutor()).thenReturn(_executor);
        doReturn(Broker.class).when(_broker).getCategoryClass();
        doReturn(Broker.class).when(_broker).getTypeClass();
    }

    @AfterEach
    void tearDown()
    {
        try
        {
            if (_logger != null)
            {
                _logger.delete();
            }
        }
        finally
        {
            _executor.stopImmediately();
        }
    }

    @ParameterizedTest
    @CsvSource({"false,false,false", "true,false,false", "false,true,false", "true,true,false",
            "false,false,true", "true,false,true", "false,true,true", "true,true,true"})
    void failedFileConfigurationReleasesOwnedResourcesAndCanRetry(final boolean virtualHost,
                                                                  final boolean afterConfiguration,
                                                                  final boolean rollDaily)
    {
        final int listeners = ROOT_LOGGER.getLoggerContext().getStatusManager().getCopyOfStatusListenerList().size();
        final AtomicReference<ScheduledExecutorService> executor = new AtomicReference<>();
        final AtomicReference<RollingFileAppender<ILoggingEvent>> backend = new AtomicReference<>();
        final AtomicBoolean fail = new AtomicBoolean(afterConfiguration);
        final Map<String, Object> attributes = Map.of(ConfiguredObject.NAME, getTestName(),
                BrokerFileLogger.FILE_NAME, _directory.resolve("startup.log").toString(),
                BrokerFileLogger.MAX_FILE_SIZE, afterConfiguration ? VALID_MAX_FILE_SIZE_MB : INVALID_MAX_FILE_SIZE_MB,
                "rollDaily", rollDaily);
        if (virtualHost)
        {
            _logger = new VirtualHostFileLoggerImpl(attributes, virtualHost())
            {
                @Override
                protected ScheduledExecutorService createRolloverExecutor()
                {
                    final ScheduledExecutorService result = super.createRolloverExecutor();
                    executor.set(result);
                    return result;
                }

                @Override
                protected void configureAppenderInstance(final Context context, final Appender<ILoggingEvent> appender)
                {
                    backend.set((RollingFileAppender<ILoggingEvent>) appender);
                    super.configureAppenderInstance(context, appender);
                    if (fail.getAndSet(false))
                    {
                        throw new IllegalStateException("Configuration failed after starting its children");
                    }
                }
            };
        }
        else
        {
            _logger = new BrokerFileLoggerImpl(attributes, _broker)
            {
                @Override
                protected ScheduledExecutorService createRolloverExecutor()
                {
                    final ScheduledExecutorService result = super.createRolloverExecutor();
                    executor.set(result);
                    return result;
                }

                @Override
                protected void configureAppenderInstance(final Context context, final Appender<ILoggingEvent> appender)
                {
                    backend.set((RollingFileAppender<ILoggingEvent>) appender);
                    super.configureAppenderInstance(context, appender);
                    if (fail.getAndSet(false))
                    {
                        throw new IllegalStateException("Configuration failed after starting its children");
                    }
                }
            };
        }

        _logger.open();

        assertEquals(State.ERRORED, _logger.getState());
        assertNull(_logger.getAppender());
        assertNotNull(executor.get());
        assertTrue(executor.get().isShutdown());
        assertEquals(listeners, ROOT_LOGGER.getLoggerContext().getStatusManager().getCopyOfStatusListenerList().size());
        assertFalse(backend.get().isStarted());
        if (afterConfiguration)
        {
            assertFalse(backend.get().getEncoder().isStarted());
            assertFalse(backend.get().getRollingPolicy().isStarted());
            assertFalse(backend.get().getTriggeringPolicy().isStarted());
        }

        _logger.setAttributes(Map.of(BrokerFileLogger.MAX_FILE_SIZE, VALID_MAX_FILE_SIZE_MB));
        _logger.open();

        assertEquals(State.ACTIVE, _logger.getState());
        assertTrue(_logger.getAppender().isStarted());
        _logger.close();
        assertTrue(_logger.getAppender().isStarted(), "Parent shutdown must retain its final logging destination");
        _logger.stopLogging();
        assertNull(_logger.getAppender());
    }

    private VirtualHost<?> virtualHost()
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
        return host;
    }
}
