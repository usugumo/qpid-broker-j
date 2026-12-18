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

import java.io.File;
import java.util.Objects;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;

import ch.qos.logback.classic.encoder.PatternLayoutEncoder;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.Appender;
import ch.qos.logback.core.Context;
import ch.qos.logback.core.OutputStreamAppender;
import ch.qos.logback.core.encoder.Encoder;
import ch.qos.logback.core.encoder.LayoutWrappingEncoder;
import ch.qos.logback.core.rolling.FixedWindowRollingPolicy;
import ch.qos.logback.core.rolling.RollingFileAppender;
import ch.qos.logback.core.rolling.RollingPolicy;
import ch.qos.logback.core.rolling.RollingPolicyBase;
import ch.qos.logback.core.rolling.SizeBasedTriggeringPolicy;
import ch.qos.logback.core.rolling.TimeBasedRollingPolicy;
import ch.qos.logback.core.rolling.TriggeringPolicy;
import ch.qos.logback.core.spi.LifeCycle;
import ch.qos.logback.core.util.FileSize;

import org.apache.qpid.server.configuration.IllegalConfigurationException;

public class AppenderUtils
{
    static void addAppenderCleanup(final Appender<ILoggingEvent> appender,
                                   final AppenderResources resources)
    {
        final AtomicBoolean normalStop = new AtomicBoolean();
        if (appender instanceof AsyncAppenderCleanup)
        {
            resources.addAsync(((AsyncAppenderCleanup) appender)::stopAsync);
        }
        else
        {
            resources.add(() ->
            {
                final boolean started = appender.isStarted();
                appender.stop();
                normalStop.set(started);
            });
        }
        if (appender instanceof OutputStreamAppender)
        {
            final OutputStreamAppender<?> output = (OutputStreamAppender<?>) appender;
            resources.add(() ->
            {
                if (!normalStop.get() && output.getOutputStream() != null)
                {
                    closePartialOutput(output);
                }
            });
            resources.add(() ->
            {
                if (output.getEncoder() != null && (!normalStop.get() || output.getEncoder().isStarted()))
                {
                    output.getEncoder().stop();
                }
            });
            resources.add(() ->
            {
                if (output.getEncoder() instanceof LayoutWrappingEncoder)
                {
                    final LayoutWrappingEncoder<?> encoder = (LayoutWrappingEncoder<?>) output.getEncoder();
                    if (encoder.getLayout() != null && (!normalStop.get() || encoder.getLayout().isStarted()))
                    {
                        encoder.getLayout().stop();
                    }
                }
            });
        }
        if (appender instanceof RollingFileAppender)
        {
            final RollingFileAppender<?> rolling = (RollingFileAppender<?>) appender;
            resources.add(() ->
            {
                final RollingPolicy policy = rolling.getRollingPolicy();
                if (policy != null && (!normalStop.get() || policy.isStarted()))
                {
                    policy.stop();
                }
            });
            resources.add(() ->
            {
                final RollingPolicy policy = rolling.getRollingPolicy();
                final RollingPolicy delegate = policy instanceof RollingPolicyDecorator
                        ? ((RollingPolicyDecorator) policy).getDecorated() : policy;
                if (delegate instanceof TimeBasedRollingPolicy)
                {
                    final LifeCycle naming = ((TimeBasedRollingPolicy<?>) delegate)
                            .getTimeBasedFileNamingAndTriggeringPolicy();
                    if (naming != null && naming.isStarted())
                    {
                        naming.stop();
                    }
                }
            });
            resources.add(() ->
            {
                if (rolling.getTriggeringPolicy() != null && rolling.getTriggeringPolicy().isStarted())
                {
                    rolling.getTriggeringPolicy().stop();
                }
            });
        }
    }

    private static <E> void closePartialOutput(final OutputStreamAppender<E> appender)
    {
        final Encoder<E> encoder = appender.getEncoder();
        appender.setEncoder(null);
        try
        {
            appender.setOutputStream(null);
        }
        finally
        {
            appender.setEncoder(encoder);
        }
    }

    public static void requireStarted(final LifeCycle component, final String description)
    {
        Objects.requireNonNull(component, "Startup component must not be null");
        if (!component.isStarted())
        {
            throw new IllegalConfigurationException("Cannot start " + description);
        }
    }

    public static void configureRollingFileAppender(final FileLoggerSettings settings,
                                                    final Context context,
                                                    final RollingFileAppender<ILoggingEvent> appender)
    {
        configureRollingFileAppender(settings, context, appender, settings.getRolloverListener(),
                settings.getExecutorService());
    }

    static void configureRollingFileAppender(final FileLoggerSettings fileLoggerSettings,
                                             final Context loggerContext,
                                             final RollingFileAppender<ILoggingEvent> appender,
                                             final RollingPolicyDecorator.RolloverListener listener,
                                             final ScheduledExecutorService executor)
    {
        final String fileName = fileLoggerSettings.getFileName();
        final File file = new File(fileName);
        if (file.getParentFile() != null)
        {
            file.getParentFile().mkdirs();
        }
        validateLogFilePermissions(file);
        validateMaxFileSize(fileLoggerSettings.getMaxFileSize());

        appender.setFile(fileName);
        appender.setAppend(true);
        appender.setContext(loggerContext);

        final TriggeringPolicy<ILoggingEvent> triggeringPolicy;
        final RollingPolicyBase rollingPolicy;
        final String maxFileSizeAsString = String.valueOf(fileLoggerSettings.getMaxFileSize()) + "MB";
        if (fileLoggerSettings.isRollDaily())
        {
            final DailyTriggeringPolicy<ILoggingEvent> dailyTriggeringPolicy =
                    new DailyTriggeringPolicy<>(FileSize.valueOf(maxFileSizeAsString),
                            fileLoggerSettings.isRollOnRestart());
            dailyTriggeringPolicy.setContext(loggerContext);
            final TimeBasedRollingPolicy<ILoggingEvent> timeBasedRollingPolicy = new TimeBasedRollingPolicy<>();
            timeBasedRollingPolicy.setMaxHistory(fileLoggerSettings.getMaxHistory());
            timeBasedRollingPolicy.setTimeBasedFileNamingAndTriggeringPolicy(dailyTriggeringPolicy);
            timeBasedRollingPolicy.setFileNamePattern(fileName + ".%d{yyyy-MM-dd}.%i" +
                    (fileLoggerSettings.isCompressOldFiles() ? ".gz" : ""));
            rollingPolicy = timeBasedRollingPolicy;
            triggeringPolicy = dailyTriggeringPolicy;
        }
        else
        {
            final SizeTriggeringPolicy sizeTriggeringPolicy =
                    new SizeTriggeringPolicy(fileLoggerSettings.isRollOnRestart(), maxFileSizeAsString);
            sizeTriggeringPolicy.setContext(loggerContext);
            final SimpleRollingPolicy simpleRollingPolicy = new SimpleRollingPolicy(fileLoggerSettings.getMaxHistory());
            simpleRollingPolicy.setFileNamePattern(fileName + ".%i" +
                    (fileLoggerSettings.isCompressOldFiles() ? ".gz" : ""));
            rollingPolicy = simpleRollingPolicy;
            triggeringPolicy = sizeTriggeringPolicy;
        }

        rollingPolicy.setContext(loggerContext);
        final RollingPolicyDecorator decorator = new RollingPolicyDecorator(rollingPolicy, listener, executor);
        decorator.setParent(appender);
        appender.setRollingPolicy(decorator);
        appender.setTriggeringPolicy(triggeringPolicy);
        decorator.start();
        requireStarted(decorator, "rolling policy");
        triggeringPolicy.start();
        requireStarted(triggeringPolicy, "triggering policy");

        final PatternLayoutEncoder encoder = new PatternLayoutEncoder();
        encoder.setPattern(fileLoggerSettings.getLayout());
        encoder.setContext(loggerContext);
        appender.setEncoder(encoder);
        encoder.start();
        requireStarted(encoder, "file encoder");
    }

    static void validateLogFilePermissions(final File file)
    {
        if ((file.exists() && (!file.isFile() || !file.canWrite())) || !file.getAbsoluteFile().getParentFile().canWrite())
        {
            throw new IllegalConfigurationException(String.format("Do not have the permissions to log to file '%s'.", file.getAbsolutePath()));
        }
    }

    static void validateMaxFileSize(final int maxFileSize)
    {
        if (maxFileSize < 1)
        {
            throw new IllegalConfigurationException(String.format("Maximum file size must be at least 1. Cannot set to %d.", maxFileSize));
        }
    }

    static class SizeTriggeringPolicy extends SizeBasedTriggeringPolicy<ILoggingEvent>
    {
        private final boolean _rollOnRestart;
        private final FileSize _maxFileSize;
        private volatile boolean _isFirst = true;

        public SizeTriggeringPolicy(boolean isRollOnRestart, String maxFileSize)
        {
            _rollOnRestart = isRollOnRestart;
            _maxFileSize = FileSize.valueOf(maxFileSize);
            setMaxFileSize(_maxFileSize);

        }

        @Override
        public boolean isTriggeringEvent(final File activeFile, final ILoggingEvent event)
        {
            if (_rollOnRestart && _isFirst)
            {
                _isFirst = false;
                return activeFile != null && activeFile.exists() && activeFile.length() != 0;
            }
            else
            {
                return super.isTriggeringEvent(activeFile, event);
            }
        }

        public FileSize getMaxFileSize()
        {
            return _maxFileSize;
        }
    }

    static class SimpleRollingPolicy extends FixedWindowRollingPolicy
    {
        private final int _maxFiles;

        public SimpleRollingPolicy(int maxHistory)
        {
            _maxFiles = maxHistory;
            setMaxIndex(maxHistory);
            setMinIndex(1);
        }

        @Override
        protected int getMaxWindowSize()
        {
            return _maxFiles;
        }
    }

}
