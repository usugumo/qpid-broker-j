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
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

import javax.security.auth.Subject;

import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.Appender;
import ch.qos.logback.core.Context;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.qpid.server.configuration.IllegalConfigurationException;
import org.apache.qpid.server.logging.LogInclusionRule;
import org.apache.qpid.server.model.AbstractConfigurationChangeListener;
import org.apache.qpid.server.model.AbstractConfiguredObject;
import org.apache.qpid.server.model.BrokerLogInclusionRule;
import org.apache.qpid.server.model.ConfiguredObject;
import org.apache.qpid.server.model.ConfiguredObjectTypeRegistry;
import org.apache.qpid.server.model.ManagedObject;
import org.apache.qpid.server.model.State;
import org.apache.qpid.server.model.StateTransition;
import org.apache.qpid.server.model.VirtualHostLogInclusionRule;
import org.apache.qpid.server.plugin.ConfiguredObjectRegistration;
import org.apache.qpid.server.plugin.QpidServiceLoader;
import org.apache.qpid.server.security.SubjectExecutionContext;

public abstract class AbstractLogger<X extends AbstractLogger<X>> extends AbstractConfiguredObject<X>
{
    private final static ch.qos.logback.classic.Logger ROOT_LOGGER = ((ch.qos.logback.classic.Logger) LoggerFactory.getLogger(Logger.ROOT_LOGGER_NAME));

    private final CompositeFilter _compositeFilter = new CompositeFilter();
    private final Object _appenderLock = new Object();
    private final Map<Appender<ILoggingEvent>, AppenderCleanup> _appenderLifecycles = new IdentityHashMap<>();
    private volatile Appender<ILoggingEvent> _appender;
    private AppenderInitialization _initialization;

    protected AbstractLogger(Map<String, Object> attributes, ConfiguredObject<?> parent)
    {
        super(parent, attributes);
        addChangeListener(new LogInclusionRuleListener());
    }

    protected final void addLogInclusionRule(LogBackLogInclusionRule logInclusionRule)
    {
        _compositeFilter.addLogInclusionRule(logInclusionRule);
    }

    protected final void removeLogInclusionRule(LogBackLogInclusionRule logInclusionRule)
    {
        _compositeFilter.removeLogInclusionRule(logInclusionRule);
    }

    @Override
    protected void postResolveChildren()
    {
        super.postResolveChildren();

        final Appender<ILoggingEvent> previousAppender = _appender;
        final boolean previousStarted = previousAppender != null && ROOT_LOGGER.isAttached(previousAppender) &&
                previousAppender.isStarted();
        if (!previousStarted)
        {
            stopAppender();
        }
        final AppenderInitialization initialization = new AppenderInitialization();
        synchronized (_appenderLock)
        {
            if (_initialization != null)
            {
                throw new IllegalStateException("Appender initialization is already in progress");
            }
            _initialization = initialization;
        }

        boolean attached = false;
        boolean replacingStartedAppender = false;
        Throwable failure = null;
        Throwable cleanupFailure = null;
        try
        {
            final LoggerContext context = ROOT_LOGGER.getLoggerContext();
            final Appender<ILoggingEvent> appender = createAppenderInstance(context);
            if (appender == null)
            {
                throw new IllegalConfigurationException("No appender created for logger '" + getName() + "'");
            }
            replacingStartedAppender = previousStarted && appender != previousAppender;
            if (previousStarted && !replacingStartedAppender)
            {
                detachOwnedAppender();
                stopPendingAppenders(null);
            }
            final AppenderCleanup cleanup = new AppenderCleanup(StopState.STARTING);
            AppenderUtils.addAppenderCleanup(appender, cleanup._resources);
            synchronized (_appenderLock)
            {
                initialization._appender = appender;
                initialization._appenderCleanup = cleanup._completion;
                _appenderLifecycles.put(appender, cleanup);
            }
            appender.setName(getName());
            appender.setContext(context);
            for (final LogInclusionRule rule : getLogInclusionRules())
            {
                _compositeFilter.addLogInclusionRule((LogBackLogInclusionRule) rule);
            }
            appender.addFilter(_compositeFilter);
            synchronized (_appenderLock)
            {
                if (initialization._cancelled)
                {
                    throw new IllegalConfigurationException("Appender initialization was cancelled");
                }
            }
            configureAppenderInstance(context, appender);
            if (!appender.isStarted())
            {
                appender.start();
            }
            if (appender.isStarted())
            {
                synchronized (_appenderLock)
                {
                    if (!initialization._cancelled &&
                            _appender == (replacingStartedAppender ? previousAppender : null))
                    {
                        cleanup._commitActions.run();
                        ROOT_LOGGER.addAppender(appender);
                        if (replacingStartedAppender)
                        {
                            queueAppenderCleanup(previousAppender);
                            ROOT_LOGGER.detachAppender(previousAppender);
                        }
                        cleanup._committed = true;
                        _appender = appender;
                        attached = true;
                    }
                }
            }
            if (attached)
            {
                cleanup._postCommitActions.run();
            }
            if (!attached && !replacingStartedAppender)
            {
                throw new IllegalConfigurationException("Cannot start appender for logger '" + getName() + "'");
            }
        }
        catch (final RuntimeException | Error e)
        {
            failure = e;
        }
        finally
        {
            synchronized (_appenderLock)
            {
                if (initialization._appender != null)
                {
                    final AppenderCleanup cleanup = _appenderLifecycles.get(initialization._appender);
                    if (!attached || initialization._cancelled)
                    {
                        ROOT_LOGGER.detachAppender(initialization._appender);
                        if (_appender == initialization._appender)
                        {
                            _appender = null;
                        }
                        if (cleanup != null && cleanup._state == StopState.STARTING)
                        {
                            cleanup._state = StopState.PENDING;
                        }
                    }
                    else if (cleanup != null && cleanup._state == StopState.STARTING)
                    {
                        cleanup._state = StopState.ACTIVE;
                    }
                }
            }
            try
            {
                stopPendingAppenders(null);
            }
            catch (final RuntimeException | Error e)
            {
                cleanupFailure = e;
                failure = AppenderResources.combine(failure, e);
            }
            synchronized (_appenderLock)
            {
                _initialization = null;
            }
            initialization.complete(cleanupFailure);
        }

        if (initialization._cancelled && getState() == State.DELETED && !(failure instanceof Error))
        {
            return;
        }
        AppenderResources.rethrow(failure);
        if (attached && getAppender() == initialization._appender)
        {
            // TODO generalise for virtualhost too
            final StartupAppender startupAppender =
                    (StartupAppender) ROOT_LOGGER.getAppender(StartupAppender.class.getName());
            if (startupAppender != null)
            {
                startupAppender.replayAccumulatedEvents(initialization._appender);
            }
        }
    }

    /** Configure resources after the backend has been captured for cleanup, before it is started or attached. */
    protected void configureAppenderInstance(final Context context, final Appender<ILoggingEvent> appender)
    {
    }

    protected final void addAppenderCleanup(final Appender<ILoggingEvent> appender, final Runnable action)
    {
        getAppenderLifecycle(appender)._resources.add(action);
    }

    protected final void addAppenderRollback(final Appender<ILoggingEvent> appender, final Runnable action)
    {
        getAppenderLifecycle(appender)._rollbackActions.add(action);
    }

    /** Commit actions publish resource references only and must not block or stop resources. */
    protected final void addAppenderCommit(final Appender<ILoggingEvent> appender, final Runnable action)
    {
        getAppenderLifecycle(appender)._commitActions.add(action);
    }

    /** Actions requiring other locks run after publication, outside the appender lifecycle lock. */
    protected final void addAppenderPostCommit(final Appender<ILoggingEvent> appender, final Runnable action)
    {
        final AppenderCleanup cleanup = getAppenderLifecycle(appender);
        cleanup._postCommitActions.add(action);
        cleanup._resources.add(() ->
        {
            if (cleanup._committed)
            {
                cleanup._postCommitActions.run();
            }
        });
    }

    private AppenderCleanup getAppenderLifecycle(final Appender<ILoggingEvent> appender)
    {
        synchronized (_appenderLock)
        {
            final AppenderCleanup cleanup = _appenderLifecycles.get(appender);
            if (cleanup == null || cleanup._state != StopState.STARTING)
            {
                throw new IllegalStateException("Appender is not being initialized");
            }
            return cleanup;
        }
    }

    protected abstract Appender<ILoggingEvent> createAppenderInstance(Context context);

    protected abstract Collection<? extends LogInclusionRule> getLogInclusionRules();

    @StateTransition( currentState = { State.ERRORED, State.UNINITIALIZED, State.STOPPED }, desiredState = State.ACTIVE )
    private CompletableFuture<Void> doActivate()
    {
        final Appender<ILoggingEvent> appender = getAppender();
        if (appender == null || !appender.isStarted())
        {
            throw new IllegalConfigurationException("No started appender for logger '" + getName() + "'");
        }
        setState(State.ACTIVE);
        return CompletableFuture.completedFuture(null);
    }

    @Override
    protected CompletableFuture<Void> onDelete()
    {
        final Subject deletionSubject = SubjectExecutionContext.currentSubject();
        final List<CompletableFuture<Void>> cleanupFutures = new ArrayList<>();
        try
        {
            stopLogging();
        }
        catch (final RuntimeException | Error e)
        {
            cleanupFutures.add(CompletableFuture.failedFuture(e));
        }
        synchronized (_appenderLock)
        {
            if (_initialization != null)
            {
                cleanupFutures.add(_initialization._completion);
            }
            for (final AppenderCleanup cleanup : _appenderLifecycles.values())
            {
                if (cleanup._state != StopState.STARTING && cleanup._state != StopState.ACTIVE)
                {
                    cleanupFutures.add(cleanup._completion);
                }
            }
        }
        final CompletableFuture<Void> cleanupCompletion = new CompletableFuture<>();
        CompletableFuture.allOf(cleanupFutures.toArray(CompletableFuture[]::new)).whenComplete((result, failure) ->
                SubjectExecutionContext.withSubject(deletionSubject, () ->
                {
                    if (failure == null)
                    {
                        cleanupCompletion.complete(null);
                    }
                    else
                    {
                        cleanupCompletion.completeExceptionally(failure);
                    }
                }));
        return cleanupCompletion.thenComposeAsync(result -> super.onDelete(), getTaskExecutor());
    }

    public final long getErrorCount()
    {
        return _compositeFilter.getErrorCount();
    }

    public final long getWarnCount()
    {
        return _compositeFilter.getWarnCount();
    }

    public void stopLogging()
    {
        stopAppender();
    }

    private void stopAppender()
    {
        synchronized (_appenderLock)
        {
            if (_initialization != null)
            {
                _initialization._cancelled = true;
            }
            detachOwnedAppender();
        }
        stopPendingAppenders(null);
    }

    private void detachOwnedAppender()
    {
        synchronized (_appenderLock)
        {
            final Appender<ILoggingEvent> appender = _appender;
            if (appender != null)
            {
                queueAppenderCleanup(appender);
                ROOT_LOGGER.detachAppender(appender);
                _appender = null;
            }
        }
    }

    private void queueAppenderCleanup(final Appender<ILoggingEvent> appender)
    {
        final AppenderCleanup cleanup = _appenderLifecycles.get(appender);
        if (cleanup != null && cleanup._state == StopState.STARTING && _initialization != null &&
                _initialization._appender == appender)
        {
            _initialization._cancelled = true;
        }
        else if (cleanup != null && cleanup._state == StopState.ACTIVE)
        {
            cleanup._state = StopState.PENDING;
        }
    }

    private void stopPendingAppenders(final Throwable failure)
    {
        final Map<Appender<ILoggingEvent>, AppenderCleanup> appenders = new IdentityHashMap<>();
        synchronized (_appenderLock)
        {
            for (final Map.Entry<Appender<ILoggingEvent>, AppenderCleanup> entry : _appenderLifecycles.entrySet())
            {
                final AppenderCleanup previousCleanup = entry.getValue();
                if (previousCleanup._state == StopState.PENDING || previousCleanup._state == StopState.FAILED)
                {
                    final AppenderCleanup cleanup = previousCleanup._state == StopState.FAILED
                            ? new AppenderCleanup(previousCleanup)
                            : previousCleanup;
                    cleanup._state = StopState.STOPPING;
                    entry.setValue(cleanup);
                    appenders.put(entry.getKey(), cleanup);
                }
            }
        }

        Throwable firstFailure = failure;
        for (final Map.Entry<Appender<ILoggingEvent>, AppenderCleanup> entry : appenders.entrySet())
        {
            final Appender<ILoggingEvent> appender = entry.getKey();
            final AppenderCleanup cleanup = entry.getValue();
            final Subject cleanupSubject = SubjectExecutionContext.currentSubject();
            final CompletableFuture<Throwable> resources = cleanup._resources.runAsync();
            final CompletableFuture<Throwable> rollback = resources.isDone()
                    ? resources.thenApply(resourceFailure -> rollbackAppender(cleanup, resourceFailure))
                    : resources.thenCompose(resourceFailure -> rollbackAfterDeferredCleanup(
                            cleanup, cleanupSubject, resourceFailure));
            final CompletableFuture<Throwable> completion = rollback.thenApply(stopFailure ->
            {
                synchronized (_appenderLock)
                {
                    if (stopFailure == null)
                    {
                        _appenderLifecycles.remove(appender, cleanup);
                    }
                    else
                    {
                        cleanup._state = StopState.FAILED;
                    }
                }
                if (stopFailure == null)
                {
                    cleanup._completion.complete(null);
                }
                else
                {
                    cleanup._completion.completeExceptionally(stopFailure);
                }
                return stopFailure;
            });
            firstFailure = AppenderResources.combine(firstFailure, completion.getNow(null));
        }

        if (firstFailure instanceof RuntimeException)
        {
            throw (RuntimeException) firstFailure;
        }
        if (firstFailure instanceof Error)
        {
            throw (Error) firstFailure;
        }
    }

    private Throwable rollbackAppender(final AppenderCleanup cleanup, final Throwable failure)
    {
        if (!cleanup._committed)
        {
            try
            {
                cleanup._rollbackActions.run();
            }
            catch (final RuntimeException | Error e)
            {
                return AppenderResources.combine(failure, e);
            }
        }
        return failure;
    }

    private CompletableFuture<Throwable> rollbackAfterDeferredCleanup(final AppenderCleanup cleanup,
                                                                      final Subject subject,
                                                                      final Throwable failure)
    {
        if (cleanup._committed)
        {
            return CompletableFuture.completedFuture(failure);
        }
        final CompletableFuture<Throwable> completion = new CompletableFuture<>();
        try
        {
            getTaskExecutor().execute(() -> SubjectExecutionContext.withSubject(subject, () ->
            {
                completion.complete(rollbackAppender(cleanup, failure));
            }));
        }
        catch (final RuntimeException | Error e)
        {
            completion.complete(AppenderResources.combine(failure, e));
        }
        return completion;
    }

    public void resetStatistics()
    {
        _compositeFilter.resetStatistics();
    }

    protected Appender<ILoggingEvent> getAppender()
    {
        final Appender<ILoggingEvent> appender = _appender;
        return appender != null && ROOT_LOGGER.isAttached(appender) ? appender : null;
    }

    private enum StopState
    {
        STARTING,
        ACTIVE,
        PENDING,
        STOPPING,
        FAILED
    }

    private static final class AppenderInitialization
    {
        private final CompletableFuture<Void> _completion = new CompletableFuture<>();
        private CompletableFuture<Void> _appenderCleanup = CompletableFuture.completedFuture(null);
        private Appender<ILoggingEvent> _appender;
        private boolean _cancelled;

        private void complete(final Throwable failure)
        {
            final CompletableFuture<Void> cleanup = _cancelled ? _appenderCleanup :
                    CompletableFuture.completedFuture(null);
            cleanup.whenComplete((result, cleanupFailure) ->
            {
                final Throwable completionFailure = AppenderResources.combine(failure, cleanupFailure);
                if (completionFailure == null)
                {
                    _completion.complete(null);
                }
                else
                {
                    _completion.completeExceptionally(completionFailure);
                }
            });
        }
    }

    private static final class AppenderCleanup
    {
        private final CompletableFuture<Void> _completion = new CompletableFuture<>();
        private final AppenderResources _resources;
        private final AppenderResources _rollbackActions;
        private final AppenderResources _commitActions;
        private final AppenderResources _postCommitActions;
        private StopState _state;
        private boolean _committed;

        private AppenderCleanup(final StopState state)
        {
            _resources = new AppenderResources();
            _rollbackActions = new AppenderResources();
            _commitActions = new AppenderResources();
            _postCommitActions = new AppenderResources();
            _state = state;
        }

        private AppenderCleanup(final AppenderCleanup previous)
        {
            _resources = previous._resources;
            _rollbackActions = previous._rollbackActions;
            _commitActions = previous._commitActions;
            _postCommitActions = previous._postCommitActions;
            _state = StopState.PENDING;
            _committed = previous._committed;
        }
    }

    private class LogInclusionRuleListener extends AbstractConfigurationChangeListener
    {

        @Override
        public void childAdded(final ConfiguredObject<?> object, final ConfiguredObject<?> child)
        {
            if (child instanceof LogBackLogInclusionRule)
            {
                addLogInclusionRule((LogBackLogInclusionRule) child);
            }
        }

        @Override
        public void childRemoved(final ConfiguredObject<?> object, final ConfiguredObject<?> child)
        {
            if (child instanceof LogBackLogInclusionRule)
            {
                removeLogInclusionRule((LogBackLogInclusionRule) child);
            }
        }
    }

    public static Map<String, Collection<String>> getSupportedVirtualHostLoggerChildTypes()
    {
        return getSupportedLoggerChildTypes(VirtualHostLogInclusionRule.class);
    }

    public static Map<String, Collection<String>> getSupportedBrokerLoggerChildTypes()
    {
        return getSupportedLoggerChildTypes(BrokerLogInclusionRule.class);
    }

    private static Map<String, Collection<String>> getSupportedLoggerChildTypes(Class<? extends ConfiguredObject> clazz)
    {
        return Collections.singletonMap(clazz.getSimpleName(), getSupportedLogInclusionRules(clazz));
    }


    private static Collection<String> getSupportedLogInclusionRules(Class<? extends ConfiguredObject> clazz)
    {

        final Iterable<ConfiguredObjectRegistration> registrations =
                (new QpidServiceLoader()).instancesOf(ConfiguredObjectRegistration.class);

        Set<String> supportedTypes = new HashSet<>();

        for(ConfiguredObjectRegistration registration : registrations)
        {
            for(Class<? extends ConfiguredObject> typeClass : registration.getConfiguredObjectClasses())
            {
                if(clazz.isAssignableFrom(typeClass))
                {
                    ManagedObject annotation = typeClass.getAnnotation(ManagedObject.class);

                    if (annotation.creatable() && annotation.defaultType().equals("") && LogBackLogInclusionRule.class.isAssignableFrom(typeClass))
                    {
                        supportedTypes.add(ConfiguredObjectTypeRegistry.getType(typeClass));
                    }
                }
            }
        }
        return Collections.unmodifiableCollection(supportedTypes);
    }

}
