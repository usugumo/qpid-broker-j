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
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;

import ch.qos.logback.classic.net.SocketAppender;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.Appender;
import ch.qos.logback.core.Context;
import ch.qos.logback.core.util.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.qpid.server.model.Broker;
import org.apache.qpid.server.model.ManagedAttributeField;
import org.apache.qpid.server.model.ManagedObjectFactoryConstructor;
import org.apache.qpid.server.util.Action;

public class BrokerLogbackSocketLoggerImpl
        extends AbstractBrokerLogger<BrokerLogbackSocketLoggerImpl> implements BrokerLogbackSocketLogger<BrokerLogbackSocketLoggerImpl>
{
    private static final Logger LOGGER = LoggerFactory.getLogger(BrokerLogbackSocketLoggerImpl.class);

    private final List<Action<Void>> _stopLoggingActions = new CopyOnWriteArrayList<>();
    private final Map<String, String> _originalContextProperties = Collections.synchronizedMap(new HashMap<>());
    private final AtomicLong _stopGeneration = new AtomicLong();

    @ManagedAttributeField
    private String _remoteHost;

    @ManagedAttributeField
    private long _reconnectionDelay;

    @ManagedAttributeField
    private int _port;

    @ManagedAttributeField
    private boolean _includeCallerData;

    @ManagedAttributeField
    private volatile Map<String, String> _mappedDiagnosticContext;

    @ManagedAttributeField
    private Map<String, String> _contextProperties;

    @ManagedObjectFactoryConstructor
    protected BrokerLogbackSocketLoggerImpl(final Map<String, Object> attributes, Broker<?> broker)
    {
        super(attributes, broker);
    }

    @Override
    public String getRemoteHost()
    {
        return _remoteHost;
    }

    @Override
    public int getPort()
    {
        return _port;
    }

    @Override
    public long getReconnectionDelay()
    {
        return _reconnectionDelay;
    }

    @Override
    public boolean getIncludeCallerData()
    {
        return _includeCallerData;
    }

    @Override
    public Map<String, String> getMappedDiagnosticContext()
    {
        return _mappedDiagnosticContext;
    }

    @Override
    public Map<String, String> getContextProperties()
    {
        return _contextProperties;
    }

    @Override
    protected Appender<ILoggingEvent> createAppenderInstance(final Context context)
    {
        final SocketAppender appender = new MdcEnrichingSocketAppender(this::getMappedDiagnosticContext);
        appender.setPort(_port);
        appender.setRemoteHost(_remoteHost);
        appender.setIncludeCallerData(_includeCallerData);
        appender.setReconnectionDelay(Duration.buildByMilliseconds(_reconnectionDelay));
        return appender;
    }

    @Override
    protected void configureAppenderInstance(final Context context, final Appender<ILoggingEvent> appender)
    {
        final List<Action<Void>> actions = new ArrayList<>();
        final Map<String, String> originals = new HashMap<>();
        final long generation = _stopGeneration.get();
        final AppenderResources rollback = new AppenderResources();
        addAppenderRollback(appender, rollback);
        addAppenderCommit(appender, () ->
        {
            _stopLoggingActions.addAll(actions);
            originals.forEach(_originalContextProperties::putIfAbsent);
        });
        if (_contextProperties != null)
        {
            for (final Map.Entry<String, String> property : _contextProperties.entrySet())
            {
                final String key = property.getKey();
                final String value = property.getValue();
                final String previous = context.getProperty(key);
                final String original;
                synchronized (_originalContextProperties)
                {
                    original = _originalContextProperties.containsKey(key) ?
                            _originalContextProperties.get(key) : previous;
                }
                originals.put(key, original);
                final ContextPropertyRestore restore = new ContextPropertyRestore(context, key, previous);
                actions.add(restore);
                rollback.add(() ->
                {
                    restore.rollback(_stopGeneration.get() == generation ? previous : original);
                    _stopLoggingActions.remove(restore);
                });
                if (previous != null && !Objects.equals(previous, value))
                {
                    LOGGER.warn("Logback context property key '{}' value '{}' overwritten with value '{}'",
                            key, previous, value);
                }
                context.putProperty(key, value);
            }
        }
    }

    @Override
    public void stopLogging()
    {
        _stopGeneration.incrementAndGet();
        Throwable failure = null;
        try
        {
            super.stopLogging();
        }
        catch (final RuntimeException | Error e)
        {
            failure = e;
        }
        for (final Action<Void> action : _stopLoggingActions)
        {
            try
            {
                action.performAction(null);
                _stopLoggingActions.remove(action);
            }
            catch (final RuntimeException | Error e)
            {
                failure = AppenderResources.combine(failure, e);
            }
        }
        if (_stopLoggingActions.isEmpty())
        {
            _originalContextProperties.clear();
        }
        AppenderResources.rethrow(failure);
    }

    private static final class ContextPropertyRestore implements Action<Void>
    {
        private final Context _context;
        private final String _key;
        private final String _value;
        private boolean _done;

        private ContextPropertyRestore(final Context context, final String key, final String value)
        {
            _context = context;
            _key = key;
            _value = value;
        }

        @Override
        public synchronized void performAction(final Void ignored)
        {
            if (!_done)
            {
                _context.putProperty(_key, _value);
                _done = true;
            }
        }

        private synchronized void rollback(final String value)
        {
            _context.putProperty(_key, value);
            _done = true;
        }
    }

}
