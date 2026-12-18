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

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.SocketException;

import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.encoder.PatternLayoutEncoder;
import ch.qos.logback.classic.net.SyslogAppender;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.ConsoleAppender;
import ch.qos.logback.core.OutputStreamAppender;
import ch.qos.logback.core.net.SyslogOutputStream;
import ch.qos.logback.core.rolling.RollingFileAppender;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.apache.qpid.test.utils.UnitTestBase;

class AppenderStartupTest extends UnitTestBase
{
    private static final int CLEANUP_ATTEMPTS_WITH_RETRY = 2;

    private LoggerContext _context;

    @BeforeEach
    void setUp()
    {
        _context = new LoggerContext();
    }

    @AfterEach
    void tearDown()
    {
        _context.stop();
    }

    @Test
    void partialFileStartupClosesTheStreamAndEncoder()
    {
        final CountingStream stream = new CountingStream();
        final PatternLayoutEncoder encoder = encoder();
        final RollingFileAppender<ILoggingEvent> appender = new RollingFileAppender<>();
        appender.setContext(_context);
        appender.setEncoder(encoder);
        appender.setOutputStream(stream);
        final AppenderResources resources = new AppenderResources();
        AppenderUtils.addAppenderCleanup(appender, resources);

        resources.run();

        assertTrue(stream._closed);
        assertFalse(encoder.isStarted());
        assertFalse(encoder.getLayout().isStarted());
    }

    @Test
    void partialConsoleStartupFlushesWithoutClosingItsTarget()
    {
        final CountingStream stream = new CountingStream();
        final PatternLayoutEncoder encoder = encoder();
        final ConsoleAppender<ILoggingEvent> appender = new ConsoleAppender<>();
        appender.setContext(_context);
        appender.setEncoder(encoder);
        appender.setOutputStream(stream);
        final AppenderResources resources = new AppenderResources();
        AppenderUtils.addAppenderCleanup(appender, resources);

        resources.run();

        assertFalse(stream._closed);
        assertTrue(stream._flushed);
        assertFalse(encoder.isStarted());
    }

    @Test
    void partialFileStartupClosesTheStreamWhenTheEncoderFooterFails()
    {
        final CountingStream stream = new CountingStream();
        final PatternLayoutEncoder encoder = spy(encoder());
        final OutputStreamAppender<ILoggingEvent> appender = new OutputStreamAppender<>();
        appender.setContext(_context);
        appender.setEncoder(encoder);
        appender.setOutputStream(stream);
        doThrow(new IllegalStateException("Footer failed")).when(encoder).footerBytes();
        final AppenderResources resources = new AppenderResources();
        AppenderUtils.addAppenderCleanup(appender, resources);

        resources.run();

        assertTrue(stream._closed);
        assertFalse(encoder.isStarted());
        assertFalse(encoder.getLayout().isStarted());
    }

    @Test
    void encoderWhoseStartThrowsBeforeSettingStartedIsStillStopped()
    {
        final PatternLayoutEncoder encoder = spy(new PatternLayoutEncoder());
        encoder.setContext(_context);
        encoder.setPattern("%msg%n");
        doThrow(new IllegalStateException("Encoder failed before setting started")).when(encoder).start();
        final OutputStreamAppender<ILoggingEvent> appender = new OutputStreamAppender<>();
        appender.setContext(_context);
        appender.setEncoder(encoder);
        final AppenderResources resources = new AppenderResources();
        AppenderUtils.addAppenderCleanup(appender, resources);

        assertThrows(IllegalStateException.class, encoder::start);
        resources.run();
        resources.run();

        verify(encoder).stop();
        assertFalse(encoder.isStarted());
    }

    @Test
    void failedParentStopDoesNotSkipNestedResources()
    {
        final CountingStream stream = new CountingStream();
        final PatternLayoutEncoder encoder = encoder();
        final OutputStreamAppender<ILoggingEvent> appender = spy(new OutputStreamAppender<ILoggingEvent>());
        appender.setContext(_context);
        appender.setEncoder(encoder);
        appender.setOutputStream(stream);
        appender.start();
        doThrow(new IllegalStateException("Parent stop failed")).doCallRealMethod().when(appender).stop();
        final AppenderResources resources = new AppenderResources();
        AppenderUtils.addAppenderCleanup(appender, resources);

        assertThrows(IllegalStateException.class, resources::run);
        assertTrue(stream._closed);
        assertFalse(encoder.isStarted());
        resources.run();
        resources.run();

        verify(appender, times(CLEANUP_ATTEMPTS_WITH_RETRY)).stop();
        assertFalse(appender.isStarted());
    }

    @Test
    void failedSyslogStartupClosesTheStreamOfAnUnstartedParent() throws Exception
    {
        final SyslogOutputStream stream = mock(SyslogOutputStream.class);
        final SyslogAppender appender = spy(new SyslogAppender());
        appender.setContext(_context);
        appender.setFacility("USER");
        doReturn(stream).when(appender).createOutputStream();
        doThrow(new IllegalStateException("Layout setup failed")).when(appender).buildLayout();
        final AppenderResources resources = new AppenderResources();
        AppenderUtils.addAppenderCleanup(appender, resources);

        assertThrows(IllegalStateException.class, appender::start);
        resources.run();

        assertFalse(appender.isStarted());
        verify(stream).close();
    }

    @Test
    void syslogSocketUnavailabilityRetainsSupportedReconnectBehavior() throws Exception
    {
        final SyslogAppender appender = spy(new SyslogAppender());
        appender.setContext(_context);
        appender.setFacility("USER");
        doThrow(new SocketException("Network is not available")).when(appender).createOutputStream();
        final AppenderResources resources = new AppenderResources();
        AppenderUtils.addAppenderCleanup(appender, resources);

        try
        {
            appender.start();
            AppenderUtils.requireStarted(appender, "syslog appender");
            assertTrue(appender.isStarted());
        }
        finally
        {
            resources.run();
        }
    }

    private PatternLayoutEncoder encoder()
    {
        final PatternLayoutEncoder encoder = new PatternLayoutEncoder();
        encoder.setContext(_context);
        encoder.setPattern("%msg%n");
        encoder.start();
        return encoder;
    }

    private static final class CountingStream extends ByteArrayOutputStream
    {
        private boolean _closed;
        private boolean _flushed;

        @Override
        public void close() throws IOException
        {
            _closed = true;
            super.close();
        }

        @Override
        public void flush() throws IOException
        {
            _flushed = true;
            super.flush();
        }
    }
}
